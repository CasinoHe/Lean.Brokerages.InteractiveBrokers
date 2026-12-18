/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using IBApi;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Securities;
using IB = QuantConnect.Brokerages.InteractiveBrokers.Client;
using Order = QuantConnect.Orders.Order;

namespace QuantConnect.Brokerages.InteractiveBrokers
{
    public sealed partial class InteractiveBrokersBrokerage
    {
        private volatile bool _equityRecovery;
        private sealed record ExecutionRequest(int Id, Dictionary<int, int> Tickets, CancellationToken Token);
        private ExecutionRequest _executionRequest;

        // Only the IB reader handles executions and commissions. The recovery
        // worker requests reports, never books a fill on a second thread.
        private sealed class ExecutionProgress
        {
            public decimal Booked;
            public bool WarningSent;
            public readonly Dictionary<decimal, PendingFillEvent> Ready = new();
            public readonly HashSet<decimal> Cumulative = new();
        }

        private readonly Dictionary<int, ExecutionProgress> _equityProgress = new();
        private readonly HashSet<string> _processedEquityReports = new(StringComparer.Ordinal);
        private readonly ConcurrentDictionary<int, decimal> _expectedEquityFills = new();
        private readonly Dictionary<int, (long PermanentId, int ContractId)> _importedIdentities = new();
        private volatile bool _orderHandlerReady;
        private int _startupExecutions;

        /// <inheritdoc/>
        public bool HasPendingEquityExecutions => Volatile.Read(ref _startupExecutions) != 0 || !_expectedEquityFills.IsEmpty;

        /// <inheritdoc/>
        public bool IsEquityExecutionPending(int orderId) => _expectedEquityFills.ContainsKey(orderId);

        /// <inheritdoc/>
        public bool StartupCashVerified { get; private set; } = true;

        /// <inheritdoc/>
        public BrokerageAccountSnapshot GetStartupAccount()
        {
            _equityRecovery = true;
            // IB can report changed order progress before the execution itself.
            // Bracket both balance reads when there are working equity orders.
            for (var attempt = 0; ; attempt++)
            {
                var before = Volatile.Read(ref _startupExecutions);
                var orders = GetOpenOrders();
                var positions = GetAccountHoldings();
                var working = orders.Any(o => o.SecurityType == SecurityType.Equity);
                if (before == Volatile.Read(ref _startupExecutions))
                {
                    var cash = working || attempt > 0 || before > 0 || positions.Any(h => h.Type == SecurityType.Equity)
                        ? ReadStartupCash() : GetCashBalance();
                    if ((!working || SameWorkingOrders(orders, GetOpenOrders()))
                        && Interlocked.CompareExchange(ref _startupExecutions, 0, before) == before)
                        return new BrokerageAccountSnapshot(orders, positions, cash);
                }
                if (attempt == 0) continue;

                // Ongoing activity makes a prior-fill baseline ambiguous. Keep
                // the tickets available for cancellation and report the gap.
                foreach (var order in orders)
                    if (order.BrokerProgress is { } progress)
                        order.BrokerProgress = new BrokerageOrderProgress(0, 0, progress.CanCancel, QuantityKnown: false);
                StartupCashVerified = false;
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "StartupActivity",
                    "Executions crossed both startup reads. Verify working equity orders and cash at IB."));
                return new BrokerageAccountSnapshot(orders, positions, GetCashBalance());
            }
        }

        private static bool SameWorkingOrders(List<Order> first, List<Order> last)
        {
            static IEnumerable<(Symbol, decimal, string, string, BrokerageOrderProgress)> Equities(List<Order> orders) =>
                orders.Where(o => o.Symbol.SecurityType == SecurityType.Equity)
                    .Select(o => (o.Symbol, o.Quantity, o.BrokerId.FirstOrDefault(), o.Tag, o.BrokerProgress));
            return Equities(first).ToHashSet().SetEquals(Equities(last));
        }

        private List<CashAmount> ReadStartupCash()
        {
            var id = GetNextId();
            var balances = new Dictionary<string, decimal>();
            var done = new TaskCompletionSource<List<CashAmount>>(TaskCreationOptions.RunContinuationsAsynchronously);
            void Update(object sender, IB.UpdateAccountValueEventArgs e)
            {
                if (e.RequestId != id || e.Key != AccountValueKeys.CashBalance || e.Currency == "BASE") return;
                if (e.AccountName != _account || string.IsNullOrEmpty(e.Currency)
                    || !decimal.TryParse(e.Value, NumberStyles.Float, CultureInfo.InvariantCulture, out var amount))
                {
                    done.TrySetResult(null);
                    return;
                }
                balances[e.Currency] = amount;
            }
            void End(object sender, IB.AccountUpdateMultiEndEventArgs e)
            {
                if (e.RequestId == id)
                    done.TrySetResult(balances.Select(row => new CashAmount(row.Value, row.Key)).ToList());
            }
            _client.AccountUpdateMulti += Update;
            _client.AccountUpdateMultiEnd += End;
            try
            {
                CheckRateLimiting();
                _client.RequestAccountUpdatesMulti(id, _account);
                if (done.Task.Wait(TimeSpan.FromSeconds(5)) && done.Task.Result is { Count: > 0 } result)
                    return result;
            }
            finally
            {
                _client.AccountUpdateMulti -= Update;
                _client.AccountUpdateMultiEnd -= End;
                _client.CancelAccountUpdatesMulti(id);
            }
            StartupCashVerified = false;
            OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "StartupCash",
                "Could not verify startup cash. New exposure disabled. Check IB balances and restart."));
            return GetCashBalance();
        }

        /// <inheritdoc/>
        public void OnOrderHandlerReady()
        {
            if (_algorithm?.BrokerageModel is not IEquityExecutionRecoveryClient client) return;
            _equityRecovery = true;
            _orderHandlerReady = true;
            client.AttachExecutionRecovery(this);
            Interlocked.Exchange(ref _startupExecutions, 0);
        }

        // IB can report a SMART stock with no primary exchange. The symbol alone
        // is ambiguous. Contract lookups must stay off the reader thread.
        private void ResolveEquityListing(Contract contract)
        {
            if (contract.SecType != IB.SecurityType.Stock || contract.Currency != "EUR"
                || GetMarketForPrimaryExchange(contract.PrimaryExch) != null) return;
            if (GetMarketForPrimaryExchange(contract.Exchange) != null)
            {
                contract.PrimaryExch = contract.Exchange;
                return;
            }
            if (contract.ConId <= 0) throw new InvalidOperationException("Missing European equity contract ID.");
            var listing = _contractDetails.Values.Select(d => d.Contract).FirstOrDefault(c =>
                c.ConId == contract.ConId && GetMarketForPrimaryExchange(c.PrimaryExch) != null);
            listing ??= GetContractDetails(new Contract
            {
                ConId = contract.ConId, Exchange = "SMART", SecType = IB.SecurityType.Stock, Currency = "EUR"
            }, contract.Symbol)?.Contract;
            if (listing?.ConId != contract.ConId || GetMarketForPrimaryExchange(listing.PrimaryExch) == null)
                throw new InvalidOperationException("IB did not identify the European equity listing.");
            contract.PrimaryExch = listing.PrimaryExch;
        }

        private void CaptureOrderProgress(Order order, IBApi.Order source, IB.OrderStatusEventArgs status, Contract contract)
        {
            var canCancel = source.ClientId == _clientId;
            if (canCancel && !_orderHandlerReady)
                _importedIdentities[source.OrderId] = (source.PermId != 0 ? source.PermId : status?.PermId ?? 0, contract.ConId);
            if (status != null && status.Filled >= 0 && status.Remaining >= 0
                && status.Filled + status.Remaining == order.AbsoluteQuantity
                && (source.PermId == 0 || status.PermId == source.PermId))
            {
                order.BrokerProgress = new BrokerageOrderProgress(Math.Sign(order.Quantity) * status.Filled,
                    status.Filled == 0 ? 0m : NormalizePriceToLean(status.AverageFillPrice, order.Symbol), canCancel);
            }
            else
            {
                // Never infer zero prior fills. Neither side can seed a ticket
                // without a trustworthy baseline from the same account read.
                order.BrokerProgress = new BrokerageOrderProgress(0, 0, canCancel, QuantityKnown: false);
            }
        }

        private ExecutionProgress Progress(Order order)
        {
            if (!_equityProgress.TryGetValue(order.Id, out var progress))
            {
                _equityProgress[order.Id] = progress = new ExecutionProgress
                {
                    Booked = Math.Abs(order.BrokerProgress?.QuantityFilled ?? 0m)
                };
            }
            return progress;
        }

        // A status can precede execDetails and its fee. Treat it as evidence of
        // an unsettled transaction, never as an instruction to book a fill.
        private void ExpectExecution(Order order, decimal cumulative)
        {
            if (!_orderHandlerReady || order.Symbol.SecurityType != SecurityType.Equity
                || order.BrokerProgress?.CanCancel == false || cumulative <= Progress(order).Booked) return;
            if (!_expectedEquityFills.TryGetValue(order.Id, out var previous) || cumulative > previous)
                _expectedEquityFills[order.Id] = cumulative;
        }

        /// <inheritdoc/>
        public void RecoverEquityExecutions(IReadOnlyList<Order> orders, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_orderHandlerReady || !IsConnected)
                throw new InvalidOperationException("The active account is unavailable for execution recovery.");

            var tickets = orders.Where(o => o.Symbol.SecurityType == SecurityType.Equity
                    && o.BrokerId.Count == 1 && o.BrokerProgress?.CanCancel != false)
                .ToDictionary(o => int.Parse(o.BrokerId[0]), o => o.Id);
            if (tickets.Count == 0) return;

            var id = GetNextId();
            var request = new ExecutionRequest(id, tickets, cancellationToken);
            if (Interlocked.CompareExchange(ref _executionRequest, request, null) != null)
                throw new InvalidOperationException("Execution recovery is already in progress.");

            var done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
            void End(object sender, IB.RequestEndEventArgs e)
            {
                if (e.RequestId == id) done.TrySetResult(true);
            }
            void Error(object sender, IB.ErrorEventArgs e)
            {
                if (e.Id == id) done.TrySetResult(false);
            }
            _client.ExecutionDetailsEnd += End;
            _client.Error += Error;
            try
            {
                CheckRateLimiting();
                cancellationToken.ThrowIfCancellationRequested();
                _client.RequestExecutions(id, new ExecutionFilter
                {
                    AcctCode = _account, ClientId = _clientId, SecType = IB.SecurityType.Stock
                });
                if (!done.Task.Wait(TimeSpan.FromSeconds(5), cancellationToken))
                    throw new TimeoutException("No IB execution response.");
                if (!done.Task.Result) throw new InvalidOperationException("IB execution request failed.");
            }
            finally
            {
                Volatile.Write(ref _executionRequest, null);
                _client.ExecutionDetailsEnd -= End;
                _client.Error -= Error;
            }
        }

        private bool AcceptEquityExecution(IB.ExecutionDetailsEventArgs details)
        {
            if (!_orderHandlerReady)
            {
                // LEAN has not subscribed to order events yet. Request history
                // after setup instead of marking an undelivered fill as booked.
                Interlocked.Increment(ref _startupExecutions);
                return false;
            }
            var execution = details.Execution;
            var request = Volatile.Read(ref _executionRequest);
            return execution.ClientId == _clientId
                && string.Equals(execution.AcctNumber, _account, StringComparison.OrdinalIgnoreCase)
                && (details.RequestId < 0 || request != null && request.Id == details.RequestId
                    && !request.Token.IsCancellationRequested && request.Tickets.ContainsKey(execution.OrderId));
        }

        private bool RegisterExecution(Order order, IB.ExecutionDetailsEventArgs details)
        {
            var execution = details.Execution;
            var request = Volatile.Read(ref _executionRequest);
            if (details.RequestId >= 0 && (request == null || request.Id != details.RequestId
                || request.Token.IsCancellationRequested || !request.Tickets.TryGetValue(execution.OrderId, out var ticket)
                || ticket != order.Id)) return false;

            if (string.IsNullOrEmpty(execution.ExecId) || execution.Shares <= 0
                || execution.CumQty < execution.Shares || execution.CumQty > order.AbsoluteQuantity
                || execution.Side != (order.Quantity > 0 ? "BOT" : "SLD")
                || order.BrokerProgress?.CanCancel == false
                || TryGetOrderReference(order, out var reference)
                    && !string.Equals(reference, execution.OrderRef, StringComparison.OrdinalIgnoreCase))
                return false;

            if (_importedIdentities.TryGetValue(execution.OrderId, out var identity)
                && (identity.PermanentId != 0 && identity.PermanentId != execution.PermId
                    || identity.ContractId != 0 && identity.ContractId != details.Contract.ConId))
                return false;

            ExpectExecution(order, execution.CumQty);
            var progress = Progress(order);
            if (order.BrokerProgress?.QuantityKnown == false)
            {
                if (!progress.WarningSent)
                {
                    progress.WarningSent = true;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "MissingOrderProgress",
                        $"Cannot reconcile {order.Symbol} execution without the imported order progress. Check IB fills."));
                }
                return false;
            }
            if (_orderExecutions.ContainsKey(execution.ExecId)) return false;
            if (order.Status == OrderStatus.Filled || _processedEquityReports.Contains(execution.ExecId)
                || execution.CumQty <= progress.Booked || !progress.Cumulative.Add(execution.CumQty))
            {
                _processedEquityReports.Add(execution.ExecId);
                _commissionReports.TryRemove(execution.ExecId, out _);
                return false;
            }
            return true;
        }

        private void EmitMatchedFill(Order order, IB.ExecutionDetailsEventArgs details, CommissionAndFeesReport fee)
        {
            if (!_equityRecovery || order.Symbol.SecurityType != SecurityType.Equity)
            {
                EmitOrderFill(order, details, fee);
                return;
            }

            // A final fill must never close the ticket ahead of a partial
            // whose commission or execution is still in flight.
            var progress = _equityProgress[order.Id];
            var execution = details.Execution;
            _processedEquityReports.Add(execution.ExecId);
            progress.Ready.Add(execution.CumQty - execution.Shares,
                new PendingFillEvent { Order = order, ExecutionDetails = details, CommissionReport = fee });
            while (progress.Ready.Remove(progress.Booked, out var next))
            {
                EmitOrderFill(next.Order, next.ExecutionDetails, next.CommissionReport);
                progress.Booked = next.ExecutionDetails.Execution.CumQty;
                if (_expectedEquityFills.TryGetValue(order.Id, out var expected) && progress.Booked >= expected)
                    _expectedEquityFills.TryRemove(order.Id, out _);
            }
        }
    }
}
