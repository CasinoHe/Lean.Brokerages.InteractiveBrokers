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
        // OGM requires one LEAN process per dedicated IBKR account and a stable client ID.
        // Multiple LEAN processes controlling the same account are unsupported.
        private volatile bool _equityRecovery;

        // After startup only the IB reader handles executions and commissions.
        private sealed class ExecutionProgress
        {
            public decimal Booked;
            public bool WarningSent;
            public readonly Dictionary<string, (string Id, decimal Shares)> LiveReports = new(StringComparer.Ordinal);
        }

        private readonly Dictionary<int, ExecutionProgress> _equityProgress = new();
        private readonly ConcurrentDictionary<int, decimal> _expectedEquityFills = new();
        private readonly ConcurrentDictionary<Symbol, byte> _disputedPositions = new();
        private readonly Dictionary<int, (long PermanentId, int ContractId)> _importedIdentities = new();
        private volatile bool _orderHandlerReady;
        private readonly List<EventArgs> _startupReports = new();
        private readonly Dictionary<(int OrderId, long PermanentId), decimal> _startupFilled = new();

        private int StartupReportCount
        {
            get { lock (_startupReports) return _startupReports.Count; }
        }

        /// <inheritdoc/>
        public bool HasPendingEquityExecutions => StartupReportCount != 0 || !_expectedEquityFills.IsEmpty;

        /// <inheritdoc/>
        public bool IsEquityExecutionPending(int orderId) => _expectedEquityFills.ContainsKey(orderId);

        /// <inheritdoc/>
        public bool IsEquityPositionDisputed(Symbol symbol) => _disputedPositions.ContainsKey(symbol);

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
                var before = StartupReportCount;
                var orders = GetOpenOrders();
                var positions = GetAccountHoldings();
                var working = orders.Any(o => o.SecurityType == SecurityType.Equity);
                if (before == StartupReportCount)
                {
                    var cash = ReadStartupCash();
                    if ((!working || SameWorkingOrders(orders, GetOpenOrders())) && ConfirmStartupSnapshot(before))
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

        // Clear only reports already covered by the imported balances. A report
        // crossing the snapshot requires a fresh read before choosing a baseline.
        private bool ConfirmStartupSnapshot(int before)
        {
            lock (_startupReports)
            {
                if (_startupReports.Count != before) return false;
                _startupReports.Clear();
                return true;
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
            // LEAN imports tickets and balances before subscribing to order events.
            // Deliver only live reports received since that snapshot, exactly once.
            lock (_startupReports)
            {
                // Compare cumulative status with the imported ticket before delivering
                // queued fills. Only the execution and its fee can book shares.
                foreach (var ((orderId, permanentId), filled) in _startupFilled)
                {
                    if (!_importedIdentities.TryGetValue(orderId, out var identity)
                        || identity.PermanentId != 0 && identity.PermanentId != permanentId) continue;

                    foreach (var order in _orderProvider.GetOrdersByBrokerageId(orderId))
                        ExpectExecution(order, filled);
                }
                _startupFilled.Clear();

                foreach (var report in _startupReports)
                {
                    // A later disconnect cannot invalidate an accepted fill or cancellation.
                    if (report is IB.ExecutionDetailsEventArgs fill) DeliverExecutionDetails(fill, receivedAtStartup: true);
                    else if (report is IB.OrderStatusEventArgs status) DeliverOrderStatus(status, receivedAtStartup: true);
                }
                _orderHandlerReady = true;
            }
            client.AttachExecutionRecovery(this);
            lock (_startupReports) _startupReports.Clear();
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
                // An orderStatus received during the read can supersede openOrder's
                // earlier Submitted state. A pending cancellation must not be resent.
                if (status.Status == IB.OrderStatus.PendingCancel && !order.Status.IsClosed())
                    order.Status = OrderStatus.CancelPending;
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
            if (order.Symbol.SecurityType != SecurityType.Equity || IsEquityPositionDisputed(order.Symbol)
                || order.BrokerProgress?.CanCancel == false || cumulative <= Progress(order).Booked) return;
            if (!_expectedEquityFills.TryGetValue(order.Id, out var previous) || cumulative > previous)
                _expectedEquityFills[order.Id] = cumulative;
        }

        private bool AcceptEquityExecution(IB.ExecutionDetailsEventArgs details)
        {
            // Only unsolicited reports are live fills. A separate history query
            // must never acknowledge an order or feed the transaction handler.
            var execution = details.Execution;
            return details.RequestId < 0 && execution.ClientId == _clientId
                && string.Equals(execution.AcctNumber, _account, StringComparison.OrdinalIgnoreCase)
                && !DeferUntilHandlerReady(details);
        }

        private bool DeferUntilHandlerReady(EventArgs report)
        {
            if (_orderHandlerReady) return false;
            lock (_startupReports)
            {
                if (_orderHandlerReady) return false;
                if (report is not IB.OrderStatusEventArgs status
                    || status.Status is IB.OrderStatus.Cancelled or IB.OrderStatus.ApiCancelled or IB.OrderStatus.Filled)
                {
                    _startupReports.Add(report);
                }
                else if (status.Filled > 0)
                {
                    // Snapshot requests also emit these statuses. Counting them as
                    // new activity would invalidate an unchanged startup snapshot.
                    var key = (status.OrderId, status.PermId);
                    _startupFilled[key] = Math.Max(_startupFilled.GetValueOrDefault(key), status.Filled);
                }
                return true;
            }
        }

        private bool RegisterExecution(Order order, IB.ExecutionDetailsEventArgs details)
        {
            var execution = details.Execution;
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

            var progress = Progress(order);
            if (order.BrokerProgress?.QuantityKnown == false)
            {
                ExpectExecution(order, execution.CumQty);
                if (!progress.WarningSent)
                {
                    progress.WarningSent = true;
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "MissingOrderProgress",
                        $"Cannot reconcile {order.Symbol} execution without the imported order progress. Check IB fills."));
                }
                return false;
            }
            if (_orderExecutions.ContainsKey(execution.ExecId)) return false;
            // IB identifies a correction by changing the digits after the final
            // period. It replaces a report, so never add its shares a second time.
            var separator = execution.ExecId.LastIndexOf('.');
            var key = separator > 0 ? execution.ExecId[..separator] : execution.ExecId;
            if (progress.LiveReports.TryGetValue(key, out var previous))
            {
                if (previous.Id != execution.ExecId)
                {
                    var changed = previous.Shares != execution.Shares;
                    if (changed)
                    {
                        _disputedPositions.TryAdd(order.Symbol, 0);
                        // The revised status replaces the old fill. There is no
                        // additional execution to wait for on this ticket.
                        _expectedEquityFills.TryRemove(order.Id, out _);
                    }
                    OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "ExecutionCorrection", changed
                        ? $"IB corrected the filled quantity for {order.Symbol}. Verify the position and restart before sizing."
                        : $"IB corrected a {order.Symbol} execution. Verify the price and fees."));
                }
                _commissionReports.TryRemove(execution.ExecId, out _);
                return false;
            }
            if (order.Status == OrderStatus.Filled
                || execution.CumQty - execution.Shares < Math.Abs(order.BrokerProgress?.QuantityFilled ?? 0m))
            {
                _commissionReports.TryRemove(execution.ExecId, out _);
                return false;
            }
            ExpectExecution(order, execution.CumQty);
            progress.LiveReports.Add(key, (execution.ExecId, execution.Shares));
            return true;
        }

        private void EmitMatchedFill(Order order, IB.ExecutionDetailsEventArgs details, CommissionAndFeesReport fee)
        {
            if (!_equityRecovery || order.Symbol.SecurityType != SecurityType.Equity)
            {
                EmitOrderFill(order, details, fee);
                return;
            }

            // Fees can arrive out of order. Deliver each matched fill immediately,
            // closing the ticket only when all its shares have actually been booked.
            var progress = _equityProgress[order.Id];
            var booked = progress.Booked + details.Execution.Shares;
            if (booked > order.AbsoluteQuantity)
            {
                OnMessage(new BrokerageMessageEvent(BrokerageMessageType.Warning, "ExcessFill",
                    $"Execution exceeds the remaining quantity of {order.Symbol}. Check IB fills."));
                return;
            }
            EmitOrderFill(order, details, fee, bookedQuantity: booked);
            progress.Booked = booked;
            if (_expectedEquityFills.TryGetValue(order.Id, out var expected) && booked >= expected)
                _expectedEquityFills.TryRemove(order.Id, out _);
        }
    }
}
