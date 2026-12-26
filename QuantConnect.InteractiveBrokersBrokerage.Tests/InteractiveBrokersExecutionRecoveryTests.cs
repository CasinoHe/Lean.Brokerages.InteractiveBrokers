using System;
using System.Collections.Generic;
using System.Collections.Concurrent;
using QuantConnect.Lean.Engine.TransactionHandlers;
using QuantConnect.Tests.Engine;
using System.Linq;
using System.Reflection;
using System.Threading;
using IBApi;
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.InteractiveBrokers;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Tests.Engine.DataFeeds;
using QuantConnect.Util;
using IB = QuantConnect.Brokerages.InteractiveBrokers.Client;
using LeanOrder = QuantConnect.Orders.Order;

namespace QuantConnect.Tests.Brokerages.InteractiveBrokers
{
    [TestFixture]
    public class InteractiveBrokersExecutionRecoveryTests
    {
        private const string Reference = "d107e5ba00174dca97dcd4455405ada9";
        private const int Id = 123;
        private static Contract Stock() => new()
        {
            Symbol = "SPY", ConId = 777, SecType = "STK", Exchange = "SMART", Currency = "USD"
        };

        private sealed class OfflineClient : IB.InteractiveBrokersClient
        {
            public OfflineClient() : base(new EReaderMonitorSignal()) { }
            public override bool Connected => true;
            public bool WorkingOrder { get; set; } = true;
            public int Client { get; set; } = 13;
            public int Filled { get; set; }
            public int PositionReads { get; private set; }
            public bool CashAvailable { get; set; } = true;
            public Action<int> DuringCashRead { get; set; }
            public int CashReads { get; private set; }
            public int CashCancels { get; private set; }
            public override void RequestAccountUpdatesMulti(int id, string account)
            {
                CashReads++;
                DuringCashRead?.Invoke(CashReads);
                accountUpdateMulti(id + 1, account, "", "CashBalance", "120", "GBP");
                accountUpdateMulti(id, account, "", "CashBalance", "500000", "BASE");
                if (CashAvailable)
                    accountUpdateMulti(id, account, "", "CashBalance", Filled == 70 ? "91248.75" : "95000", "USD");
                accountUpdateMultiEnd(id);
            }
            public override void CancelAccountUpdatesMulti(int id) => CashCancels++;
            public Action<int> DuringPositionRead { get; set; }
            public override void RequestPositionsMulti(int requestId, string account)
            {
                PositionReads++;
                DuringPositionRead?.Invoke(PositionReads);
                positionMulti(requestId, account, "", Listing, Filled, 125);
                positionMultiEnd(requestId);
            }
            public override void CancelPositionsMulti(int requestId) { }
            public Contract Listing { get; set; } = Stock();
            public bool SendStatus { get; set; } = true;
            public string ReportedStatus { get; set; } = "Submitted";
            public override void RequestOpenOrders(bool all)
            {
                if (all && WorkingOrder)
                {
                    openOrder(Id, Listing, new IBApi.Order
                    {
                        Action = "BUY", OrderType = "MKT", TotalQuantity = 100, Tif = "DAY",
                        Account = "test", ClientId = Client, OrderRef = Reference, OrderId = Id
                    }, new OrderState { Status = "Submitted" });
                    if (SendStatus)
                        orderStatus(Id, ReportedStatus, Filled, 100 - Filled, 125, 301, 0, 125, Client, "", 0);
                }
                openOrderEnd();
            }

            public void Report(string execution, int quantity, int cumulative, int request = -1,
                string reference = Reference, int client = 13, string account = "test")
            {
                execDetails(request, Stock(), new Execution
                {
                    OrderId = Id, ClientId = client, AcctNumber = account, Side = "BOT", OrderRef = reference,
                    ExecId = execution, Price = 125, Shares = quantity, CumQty = cumulative, PermId = 301
                });
            }

            public void Fee(string execution)
            {
                commissionAndFeesReport(new CommissionAndFeesReport
                {
                    ExecId = execution, CommissionAndFees = 1.25, Currency = "USD"
                });
            }
        }

        private sealed class Model : InteractiveBrokersBrokerageModel, IEquityExecutionRecoveryClient
        {
            public IEquityExecutionRecovery Recovery { get; private set; }
            public void AttachExecutionRecovery(IEquityExecutionRecovery brokerage) => Recovery = brokerage;
        }

        private const BindingFlags Fields = BindingFlags.Instance | BindingFlags.NonPublic;
        private AlgorithmStub _algorithm;
        private OfflineClient _client;
        private InteractiveBrokersBrokerage _broker;
        private Model _model;
        private OrderProvider _orders;
        private readonly List<OrderEvent> _events = new();

        [SetUp]
        public void Setup()
        {
            _events.Clear();
            var algorithm = _algorithm = new AlgorithmStub();
            _model = new Model();
            algorithm.SetBrokerageModel(_model);
            algorithm.AddEquity("SPY");
            _client = new OfflineClient();
            _broker = new InteractiveBrokersBrokerage();
            _orders = new OrderProvider();
            const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
            void Set(string name, object value) =>
                typeof(InteractiveBrokersBrokerage).GetField(name, flags).SetValue(_broker, value);
            Set("_client", _client);
            Set("_subscriptionManager", new QuantConnect.Data.EventBasedDataQueueHandlerSubscriptionManager());
            Set("_orderProvider", _orders);
            Set("_algorithm", algorithm);
            Set("_clientId", 13);
            Set("_account", "test");
            Set("_symbolMapper", new InteractiveBrokersSymbolMapper(Composer.Instance.GetPart<IMapFileProvider>()));
            _client.UpdateAccountValue += typeof(InteractiveBrokersBrokerage).GetMethod("HandleUpdateAccountValue", flags)
                .CreateDelegate<EventHandler<IB.UpdateAccountValueEventArgs>>(_broker);
            _client.OrderStatus += typeof(InteractiveBrokersBrokerage).GetMethod("HandleOrderStatusUpdates", flags)
                .CreateDelegate<EventHandler<IB.OrderStatusEventArgs>>(_broker);
            _client.ExecutionDetails += typeof(InteractiveBrokersBrokerage).GetMethod("HandleExecutionDetails", flags)
                .CreateDelegate<EventHandler<IB.ExecutionDetailsEventArgs>>(_broker);
            _client.CommissionReport += typeof(InteractiveBrokersBrokerage).GetMethod("HandleCommissionReport", flags)
                .CreateDelegate<EventHandler<IB.CommissionReportEventArgs>>(_broker);
            _broker.OrdersStatusChanged += (_, events) => _events.AddRange(events);
        }

        [TearDown]
        public void Close() => _broker.Dispose();

        private LeanOrder Start(int filled = 0)
        {
            _client.Filled = filled;
            var order = _broker.GetOpenOrders().Single();
            _orders.Add(order);
            _broker.OnOrderHandlerReady();
            return order;
        }

        [TestCase(13, true)]
        [TestCase(14, false)]
        public void SnapshotPreservesBrokerProgressAndCancellationScope(int client, bool canCancel)
        {
            _client.Client = client;
            var order = Start(40);
            Assert.AreEqual(new BrokerageOrderProgress(40, 125, canCancel), order.BrokerProgress);
            Assert.AreEqual(60m, order.ToOrderTicket(null).QuantityRemaining);
            Assert.IsEmpty(_events);
        }

        [TestCase(0, 40)]
        [TestCase(40, 70)]
        [TestCase(40, 40)]
        public void StartupPartialStatusOnlyMarksProgressBeyondTheImportedFill(int imported, int reported)
        {
            _client.Filled = imported;
            var order = _broker.GetStartupAccount().Orders.Single();
            _client.orderStatus(Id, "Submitted", reported, 100 - reported, 125, 301, 0, 125, 13, "", 0);
            _orders.Add(order);
            _broker.OnOrderHandlerReady();

            Assert.IsTrue(_broker.StartupCashVerified);
            Assert.AreEqual(1, _client.PositionReads);
            Assert.AreEqual(1, _client.CashReads);
            Assert.AreEqual(reported > imported, _model.Recovery.IsEquityExecutionPending(order.Id));
            Assert.AreEqual(reported > imported, _model.Recovery.HasPendingEquityExecutions);
            Assert.AreEqual(imported, order.BrokerProgress.QuantityFilled);
            Assert.IsEmpty(_events);
            if (reported == imported) return;

            _client.Report("A.B.20.01", reported - imported, reported);
            Assert.IsTrue(_broker.IsEquityExecutionPending(order.Id));
            _client.Fee("A.B.20.01");
            Assert.AreEqual(reported - imported, _events.Single().FillQuantity);
            Assert.IsFalse(_broker.HasPendingEquityExecutions);
        }

        [Test]
        public void StartupPartialStatusRetainsTheHighestCumulativeFillUntilBooked()
        {
            var order = _broker.GetStartupAccount().Orders.Single();
            _orders.Add(order);
            foreach (var filled in new[] { 40, 70, 70, 40 })
                _client.orderStatus(Id, "Submitted", filled, 100 - filled, 125, 301, 0, 125, 13, "", 0);
            _client.Report("A.B.10.01", 40, 40);
            _client.Fee("A.B.10.01");
            _broker.OnOrderHandlerReady();

            Assert.AreEqual(40, _events.Single().FillQuantity);
            Assert.IsTrue(_broker.IsEquityExecutionPending(order.Id));
            _client.Report("A.B.20.01", 30, 70);
            _client.Fee("A.B.20.01");
            CollectionAssert.AreEqual(new[] { 40m, 30m }, _events.Select(e => e.FillQuantity));
            Assert.IsFalse(_broker.HasPendingEquityExecutions);
        }

        [Test]
        public void StartupPartialStatusIgnoresUnrelatedOrders()
        {
            var order = _broker.GetStartupAccount().Orders.Single();
            _orders.Add(order);
            _client.orderStatus(Id + 1, "Submitted", 40, 60, 125, 301, 0, 125, 13, "", 0);
            _client.orderStatus(Id, "Submitted", 40, 60, 125, 301, 0, 125, 14, "", 0);
            _client.orderStatus(Id, "Submitted", 40, 60, 125, 302, 0, 125, 13, "", 0);
            _broker.OnOrderHandlerReady();

            Assert.IsFalse(_broker.HasPendingEquityExecutions);
            Assert.IsEmpty(_events);
        }

        [Test, NonParallelizable]
        public void OpenOrderConversionDoesNotHoldTheOrderSubmissionLock()
        {
            var gate = typeof(InteractiveBrokersBrokerage).GetField("_nextValidIdLocker", Fields).GetValue(_broker);
            bool? locked = null;
            _broker.Message += (_, message) =>
            {
                if (message.Code == "OpenOrderTimeWarning") locked = System.Threading.Monitor.IsEntered(gate);
            };
            var warned = typeof(InteractiveBrokersBrokerage).GetField("_openOrderTimeWarningSent",
                BindingFlags.Static | BindingFlags.NonPublic);
            var previous = warned.GetValue(null);
            try
            {
                warned.SetValue(null, false);
                Start();
                Assert.AreEqual(false, locked);
            }
            finally
            {
                warned.SetValue(null, previous);
            }
        }

        [TestCase(35, false)]
        [TestCase(50, false)]
        [TestCase(50, true)]
        public void AQuantityCorrectionIsReportedInsteadOfAddingANewFill(int corrected, bool statusFirst)
        {
            var order = Start();
            void Canceled() => _client.orderStatus(Id, "Cancelled", corrected, 0, 125, 301, 0, 125, 13, "", 0);
            var reports = new List<BrokerageMessageEvent>();
            _broker.Message += (_, message) => reports.Add(message);
            _client.Report("A.B.10.01", 40, 40);
            _client.Fee("A.B.10.01");
            if (statusFirst) Canceled();
            _client.Report("A.B.10.02", corrected, corrected);
            _client.Fee("A.B.10.02");
            if (!statusFirst) Canceled();
            CollectionAssert.AreEqual(new[] { 40m }, _events.Where(e => e.FillQuantity != 0).Select(e => e.FillQuantity));
            Assert.IsTrue(reports.Any(e => e.Code == "ExecutionCorrection"));
            Assert.IsTrue(_broker.IsEquityPositionDisputed(order.Symbol));
            Assert.IsFalse(_broker.HasPendingEquityExecutions);
        }

        [Test]
        public void DistinctLiveExecutionsCanArriveInReverseOrder()
        {
            Start();
            _client.Report("A.B.20.01", 60, 100);
            _client.Fee("A.B.20.01");
            Assert.IsTrue(_model.Recovery.HasPendingEquityExecutions);
            _client.Report("A.B.10.01", 40, 40);
            _client.Fee("A.B.10.01");
            CollectionAssert.AreEqual(new[] { 60m, 40m }, _events.Select(e => e.FillQuantity));
            Assert.AreEqual(OrderStatus.Filled, _events.Last().Status);
            Assert.IsFalse(_model.Recovery.HasPendingEquityExecutions);
        }

        [Test]
        public void RepeatedOrCorrectedExecutionDoesNotBookAnotherPartialFill()
        {
            Start();
            _client.Report("A.B.10.01", 40, 40);
            _client.Fee("A.B.10.01");
            _client.Fee("A.B.10.01");
            _client.Report("A.B.10.01", 40, 40);
            _client.Report("A.B.10.02", 40, 40);
            _client.Fee("A.B.10.02");
            CollectionAssert.AreEqual(new[] { 40m }, _events.Select(e => e.FillQuantity));
            Assert.IsFalse(_broker.IsEquityPositionDisputed(_events.Single().Symbol));
        }

        [TestCase(0)]
        [TestCase(40)]
        public void OnlyNewLiveFillsIncreaseTheImportedTicket(int restored)
        {
            Start(restored);
            _client.Report("A.B.10.01", 40, 40);
            _client.Fee("A.B.10.01");
            Assert.AreEqual(restored == 0 ? 1 : 0, _events.Count);
            _events.Clear();
            _client.Report("A.B.20.01", 30, 70, request: 77);
            _client.Fee("A.B.20.01");
            Assert.IsEmpty(_events, "History is never delivered as a new fill");
            _client.Report("A.B.20.01", 30, 70);
            _client.Fee("A.B.20.01");
            _client.Fee("A.B.30.01");
            _client.Report("A.B.30.01", 30, 100);
            CollectionAssert.AreEqual(new[] { 30m, 30m }, _events.Select(e => e.FillQuantity));
            CollectionAssert.AreEqual(new[] { OrderStatus.PartiallyFilled, OrderStatus.Filled }, _events.Select(e => e.Status));
            Assert.AreEqual(2.50m, _events.Sum(e => e.OrderFee.Value.Amount));
            Assert.IsFalse(_model.Recovery.HasPendingEquityExecutions);
        }

        [Test]
        public void LateFirstCommissionDoesNotPreventBookingTheOtherLiveFill()
        {
            Start();
            _client.Report("A.B.10.01", 40, 40);
            _client.Report("A.B.20.01", 60, 100);
            _client.Fee("A.B.20.01");
            Assert.IsTrue(_model.Recovery.HasPendingEquityExecutions);
            Assert.AreEqual(60m, _events.Single().FillQuantity);
            Assert.AreEqual(OrderStatus.PartiallyFilled, _events.Single().Status);
            _client.Fee("A.B.10.01");
            CollectionAssert.AreEqual(new[] { 60m, 40m }, _events.Select(e => e.FillQuantity));
            Assert.AreEqual(OrderStatus.Filled, _events.Last().Status);
            Assert.IsFalse(_model.Recovery.HasPendingEquityExecutions);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void LiveExecutionMustMatchTheClientAccountReferenceAndTicket(bool reconnecting)
        {
            Start();
            if (reconnecting) _broker.HandleError(_client, new IB.ErrorEventArgs(-1, 0, 1100, "Connectivity lost"));
            _client.Report("A.B.10.01", 40, 40, client: 33);
            _client.Fee("A.B.10.01");
            _client.Report("A.B.20.01", 40, 40, account: "different");
            _client.Fee("A.B.20.01");
            _client.Report("A.B.30.01", 40, 40, reference: Guid.NewGuid().ToString("N"));
            _client.Fee("A.B.30.01");
            _client.Report("A.B.40.01", 40, 40, request: 77);
            _client.Fee("A.B.40.01");
            Assert.IsEmpty(_events);
        }

        [TestCase(true, false, false)]
        [TestCase(false, false, false)]
        [TestCase(true, true, false)]
        [TestCase(false, true, false)]
        [TestCase(true, false, true)]
        [TestCase(true, true, true)]
        public void AFillDeliveredOnceBetweenSnapshotAndHandlerUpdatesTheImportedTicket(
            bool feeBeforeHandler, bool cancelRemainder, bool disconnectAfterReceipt)
        {
            var handler = new BrokerageTransactionHandler();
            _algorithm.Transactions.SetOrderProcessor(handler);
            typeof(InteractiveBrokersBrokerage).GetField("_orderProvider", Fields).SetValue(_broker, _algorithm.Transactions);
            _client.Filled = 40;
            var snapshot = _broker.GetStartupAccount();
            var order = snapshot.Orders.Single();
            var fill = cancelRemainder ? 20 : 60;
            _client.Report("A.B.20.01", fill, 40 + fill);
            if (cancelRemainder)
                _client.orderStatus(Id, disconnectAfterReceipt ? "ApiCancelled" : "Cancelled", 60, 0, 125, 301, 0, 125, 13, "", 0);
            if (feeBeforeHandler) _client.Fee("A.B.20.01");
            if (disconnectAfterReceipt)
            {
                _broker.HandleError(_client, new IB.ErrorEventArgs(-1, 0, 1100, "Connectivity lost"));
                Assert.IsFalse(_broker.IsConnected);
            }
            handler.AddOpenOrder(order, _algorithm);
            var stock = _algorithm.Securities[order.Symbol];
            stock.Holdings.SetHoldings(125, snapshot.Holdings.Single().Quantity);
            var cash = snapshot.Cash.Single().Amount;
            _algorithm.SetCash(cash);
            Assert.AreEqual(40, stock.Holdings.Quantity);

            handler.Initialize(_algorithm, _broker, new TestResultHandler());
            try
            {
                if (!feeBeforeHandler)
                {
                    Assert.AreEqual(40, stock.Holdings.Quantity);
                    Assert.AreEqual(cash, _algorithm.Portfolio.CashBook["USD"].Amount);
                    Assert.IsTrue(_broker.HasPendingEquityExecutions);
                    _client.Fee("A.B.20.01");
                }
                _client.Report("A.B.10.01", 40, 40);
                _client.Fee("A.B.10.01");
                Assert.IsFalse(_broker.HasPendingEquityExecutions);
                Assert.AreEqual(40 + fill, stock.Holdings.Quantity);
                Assert.AreEqual(cash - fill * 125 - 1.25m, _algorithm.Portfolio.CashBook["USD"].Amount);
                Assert.AreEqual(40 + fill, handler.GetOrderTicket(order.Id).QuantityFilled);
                Assert.AreEqual(1, handler.OrderEvents.Count(e => e.FillQuantity != 0));
                Assert.AreEqual(cancelRemainder ? OrderStatus.Canceled : OrderStatus.Filled,
                    handler.GetOrderTicket(order.Id).Status);
                Assert.IsEmpty(handler.GetOpenOrders());
            }
            finally
            {
                handler.Exit();
            }
        }

        [TestCase(false, false, false)]
        [TestCase(false, true, true)]
        [TestCase(true, false, true)]
        [TestCase(true, true, false)]
        public void ReconnectingBooksLiveFillsOnceAndKeepsCancellation(
            bool gatewayInterrupted, bool feeFirst, bool cancelRemainder)
        {
            var handler = new BrokerageTransactionHandler();
            _algorithm.Transactions.SetOrderProcessor(handler);
            typeof(InteractiveBrokersBrokerage).GetField("_orderProvider", Fields).SetValue(_broker, _algorithm.Transactions);
            var order = _broker.GetStartupAccount().Orders.Single();
            handler.AddOpenOrder(order, _algorithm);
            _algorithm.SetCash(100000);
            handler.Initialize(_algorithm, _broker, new TestResultHandler());
            try
            {
                var state = (InteractiveBrokersStateManager)typeof(InteractiveBrokersBrokerage)
                    .GetField("_stateManager", Fields).GetValue(_broker);
                state.IsConnecting = !gatewayInterrupted;
                state.Disconnected1100Fired = gatewayInterrupted;
                Assert.IsFalse(_broker.IsConnected);

                if (feeFirst) _client.Fee("A.B.20.01");
                _client.Report("A.B.20.01", 40, 40);
                if (cancelRemainder)
                    _client.orderStatus(Id, "Cancelled", 40, 0, 125, 301, 0, 125, 13, "", 0);
                state.Reset();
                if (!feeFirst)
                {
                    Assert.IsTrue(_broker.IsEquityExecutionPending(order.Id));
                    Assert.AreEqual(0, _algorithm.Securities[order.Symbol].Holdings.Quantity);
                    _client.Fee("A.B.20.01");
                }

                var ticket = handler.GetOrderTicket(order.Id);
                Assert.AreEqual(40, _algorithm.Securities[order.Symbol].Holdings.Quantity);
                Assert.AreEqual(cancelRemainder ? OrderStatus.Canceled : OrderStatus.PartiallyFilled, ticket.Status);
                _client.Report("A.B.20.01", 40, 40);
                _client.Fee("A.B.20.01");
                Assert.AreEqual(40, ticket.QuantityFilled);
                Assert.AreEqual(94998.75m, _algorithm.Portfolio.CashBook["USD"].Amount);
                Assert.AreEqual(1, handler.OrderEvents.Count(e => e.FillQuantity != 0));
                Assert.AreEqual(cancelRemainder ? 0 : 1, handler.GetOpenOrders().Count);
                Assert.IsFalse(_broker.HasPendingEquityExecutions);
            }
            finally
            {
                handler.Exit();
            }
        }

        [Test]
        public void PendingCancellationSupersedesTheEarlierWorkingOrderInARecoveryRead()
        {
            Start(40);
            _client.ReportedStatus = "PendingCancel";
            var working = _broker.GetOpenOrders().Single();
            Assert.AreEqual(OrderStatus.CancelPending, working.Status);
            Assert.AreEqual(40, working.BrokerProgress.QuantityFilled);
        }

        [Test]
        public void ReconnectingRetainsExecutionEvidenceWithoutTreatingAStatusAsAFill()
        {
            var order = Start();
            _broker.HandleError(_client, new IB.ErrorEventArgs(-1, 0, 1100, "Connectivity lost"));
            _client.orderStatus(Id, "Filled", 100, 0, 125, 301, 0, 125, 13, "", 0);
            Assert.IsTrue(_broker.IsEquityExecutionPending(order.Id));
            Assert.IsEmpty(_events);
            _client.Report("A.B.30.01", 100, 100);
            _client.Fee("A.B.30.01");
            Assert.AreEqual(100, _events.Single().FillQuantity);
            Assert.IsFalse(_broker.HasPendingEquityExecutions);
            Assert.IsFalse(_broker.IsConnected);
        }

        [Test]
        public void LatePartialFillUpdatesThePositionWithoutReopeningTheCanceledTicket()
        {
            var handler = new BrokerageTransactionHandler();
            _algorithm.Transactions.SetOrderProcessor(handler);
            typeof(InteractiveBrokersBrokerage).GetField("_orderProvider", Fields).SetValue(_broker, _algorithm.Transactions);
            var order = _broker.GetOpenOrders().Single();
            handler.AddOpenOrder(order, _algorithm);
            handler.Initialize(_algorithm, _broker, new TestResultHandler());
            try
            {
                _client.orderStatus(Id, "Cancelled", 40, 0, 125, 301, 0, 125, 13, "", 0);
                Assert.AreEqual(OrderStatus.Canceled, handler.GetOrderTicket(order.Id).Status);
                _client.Report("A.B.10.01", 40, 40);
                _client.Fee("A.B.10.01");
                Assert.AreEqual(40, _algorithm.Securities[order.Symbol].Holdings.Quantity);
                Assert.AreEqual(40, handler.GetOrderTicket(order.Id).QuantityFilled);
                Assert.IsEmpty(handler.GetOpenOrders());
                Assert.AreEqual(OrderStatus.Canceled, handler.GetOrderTicket(order.Id).Status);
                Assert.IsFalse(_model.Recovery.HasPendingEquityExecutions);
            }
            finally
            {
                handler.Exit();
            }
        }

        [Test]
        public void MissingImportedProgressCannotCreateASecondBookingOfPreStartFills()
        {
            _client.SendStatus = false;
            var order = Start(40);
            _client.Report("A.B.20.01", 60, 100);
            _client.Fee("A.B.20.01");
            Assert.IsEmpty(_events);
            Assert.IsTrue(_model.Recovery.HasPendingEquityExecutions);
        }

        [TestCase("SAN1", "SBF", Market.XPAR)]
        [TestCase("SAN", "BM", Market.XMAD)]
        public void SmartEuropeanOrdersUseTheContractIdWhenTheListingWasOmitted(string symbol, string exchange, string market)
        {
            var cache = (ConcurrentDictionary<string, ContractDetails>)typeof(InteractiveBrokersBrokerage)
                .GetField("_contractDetails", Fields).GetValue(_broker);
            var listing = new Contract
            {
                SecType = "STK", Symbol = symbol, Currency = "EUR", Exchange = "SMART", ConId = 987, PrimaryExch = exchange
            };
            cache[InteractiveBrokersBrokerage.GetUniqueKey(listing)] = new ContractDetails { Contract = listing };
            _client.Listing = new Contract
            {
                SecType = "STK", Symbol = symbol, Currency = "EUR", Exchange = "SMART", ConId = 987
            };
            var order = Start(40);
            Assert.AreEqual(market, order.Symbol.ID.Market);
            Assert.AreEqual("SAN", order.Symbol.Value);
        }

        [TestCase(1101)]
        [TestCase(1102)]
        public void ReconnectionPublishesAReadyBrokerBeforeRecoveryBegins(int code)
        {
            Start();
            bool? connected = null;
            _broker.Message += (_, message) =>
            {
                if (message.Type == BrokerageMessageType.Reconnect) connected = _broker.IsConnected;
            };
            _broker.HandleError(_client, new IB.ErrorEventArgs(-1, 0, 1100, "disconnected"));
            _broker.HandleError(_client, new IB.ErrorEventArgs(-1, 0, code, "connected"));
            Assert.AreEqual(true, connected);
        }

        [TestCase(30)]
        [TestCase(100)]
        public void TerminalStatusCannotConcealAnExecutionAwaitingItsDetails(int size)
        {
            Start();
            if (size == 100)
                _broker.HandleError(_client, new IB.ErrorEventArgs(Id, 0, 10148, "Cannot cancel. Order state: Filled"));
            else
                _client.orderStatus(Id, "Cancelled", size, 0, 125, 301, 0, 125, 13, "", 0);
            Assert.IsTrue(_model.Recovery.HasPendingEquityExecutions);
            Assert.IsTrue(_model.Recovery.IsEquityExecutionPending(1));
            Assert.IsFalse(_model.Recovery.IsEquityExecutionPending(2));
            Assert.IsFalse(_events.Any(e => e.FillQuantity != 0));
            _client.Report("A.B.10.01", size, size);
            _client.Fee("A.B.10.01");
            Assert.IsFalse(_model.Recovery.HasPendingEquityExecutions);
            Assert.AreEqual(size, _events.Sum(e => e.FillQuantity));
        }

        [TestCase(true)]
        [TestCase(false)]
        public void AnImportedOrderCannotUseAnOlderCachedHoldingAsItsStartingBalance(bool loadExisting)
        {
            typeof(InteractiveBrokersBrokerage).GetField("_loadExistingHoldings", Fields).SetValue(_broker, loadExisting);
            _client.Filled = 70;
            var order = _broker.GetOpenOrders().Single();
            var holdings = _broker.GetAccountHoldings();
            Assert.AreEqual(1, _client.PositionReads);
            Assert.AreEqual(order.BrokerProgress.QuantityFilled, holdings.Single().Quantity);
        }

        [Test]
        public void HistoryCannotAcknowledgeAConcurrentLiveCancellation()
        {
            Start(40);
            var pending = (ConcurrentDictionary<int, ManualResetEventSlim>)typeof(InteractiveBrokersBrokerage)
                .GetField("_pendingOrderResponse", Fields).GetValue(_broker);
            using var waiter = new ManualResetEventSlim();
            pending[Id] = waiter;
            _client.Report("A.B.10.01", 40, 40, request: 42);
            _client.Fee("A.B.10.01");
            Assert.IsFalse(waiter.IsSet);
            _client.orderStatus(Id, "Cancelled", 40, 0, 125, 301, 0, 125, 13, "", 0);
            Assert.IsTrue(waiter.IsSet);
            Assert.IsEmpty(_events.Where(e => e.FillQuantity != 0));
        }

        [Test]
        public void ListingRequestsForTwoMissingEuropeanSymbolsDoNotShareACacheKey()
        {
            static string Key(int id) => InteractiveBrokersBrokerage.GetUniqueKey(new Contract
            {
                ConId = id, SecType = "STK", Currency = "EUR", Exchange = "SMART"
            });
            Assert.AreNotEqual(Key(1001), Key(1002));
        }

        [Test]
        public void MissingImportedProgressIsReportedAsSoonAsALiveFillCannotBeApplied()
        {
            _client.SendStatus = false;
            Start();
            _client.SendStatus = true;
            Assert.IsTrue(_broker.GetOpenOrders().Single().BrokerProgress.QuantityKnown);
            var reports = new List<BrokerageMessageEvent>();
            _broker.Message += (_, message) => reports.Add(message);
            _client.Report("A.B.10.01", 40, 40);
            _client.Fee("A.B.10.01");
            Assert.That(reports.Any(e => e.Message.Contains("progress", StringComparison.OrdinalIgnoreCase)), Is.True);
            Assert.IsEmpty(_events);
        }

        [Test]
        public void FlatStartupRequiresFreshCashForNewExposure()
        {
            typeof(InteractiveBrokersBrokerage).GetField("_loadExistingHoldings", Fields).SetValue(_broker, true);
            _client.WorkingOrder = false;
            _client.updateAccountValue("CashBalance", "87000", "USD", "test");
            var snapshot = _broker.GetStartupAccount();
            Assert.AreEqual(95000m, snapshot.Cash.Single().Amount);
            Assert.AreEqual(1, _client.CashReads);
            Assert.IsEmpty(snapshot.Holdings);
            Assert.IsEmpty(snapshot.Orders);
        }

        [TestCase(false)]
        [TestCase(true)]
        public void StartupCashOrdersAndPositionsComeFromTheSameExecutionBoundary(bool crossed)
        {
            typeof(InteractiveBrokersBrokerage).GetField("_loadExistingHoldings", Fields).SetValue(_broker, true);
            _client.Filled = 40;
            _client.updateAccountValue("CashBalance", "95000", "USD", "test");
            _client.DuringPositionRead = read =>
            {
                if (!crossed || read != 1) return;
                _client.Report("A.B.20.01", 30, 70);
                _client.Fee("A.B.20.01");
                _client.Filled = 70;
                _client.updateAccountValue("CashBalance", "91248.75", "USD", "test");
            };
            var snapshot = _broker.GetStartupAccount();
            var cash = snapshot.Cash;
            var order = snapshot.Orders.Single();
            var holding = snapshot.Holdings.Single();
            Assert.AreEqual(crossed ? 70 : 40, holding.Quantity);
            Assert.AreEqual(holding.Quantity, order.BrokerProgress.QuantityFilled);
            Assert.AreEqual(crossed ? 91248.75m : 95000m, cash.Single().Amount);
            Assert.AreEqual(crossed ? 2 : 1, _client.PositionReads);
            Assert.IsEmpty(_events);
        }


        [TestCase(false)]
        [TestCase(true)]
        public void StartupHandlesDelayedExecutionDetailsAndADelayedCashUpdate(bool statusFirst)
        {
            typeof(InteractiveBrokersBrokerage).GetField("_loadExistingHoldings", Fields).SetValue(_broker, true);
            _client.Filled = 40;
            _client.updateAccountValue("CashBalance", "95000", "USD", "test");
            _client.DuringPositionRead = read =>
            {
                if (read != 1) return;
                _client.Filled = 70;
                _client.orderStatus(Id, "Submitted", 70, 30, 125, 301, 0, 125, 13, "", 0);
                if (!statusFirst) _client.Report("A.B.20.01", 30, 70);
            };
            var snapshot = _broker.GetStartupAccount();
            var order = snapshot.Orders.Single();
            _orders.Add(order);
            _broker.OnOrderHandlerReady();
            _client.Report("A.B.20.01", 30, 70);
            _client.Fee("A.B.20.01");
            Assert.AreEqual(70, order.BrokerProgress.QuantityFilled);
            Assert.AreEqual(70, snapshot.Holdings.Single().Quantity);
            Assert.AreEqual(91248.75m, snapshot.Cash.Single().Amount);
            Assert.AreEqual(statusFirst ? 2 : 1, _client.CashReads);
            Assert.AreEqual(_client.CashReads, _client.CashCancels);
            Assert.IsEmpty(_events);
        }

        [Test]
        public void IncompleteStartupCashIsVisibleAndStillLeavesTheWorkingOrderAvailable()
        {
            typeof(InteractiveBrokersBrokerage).GetField("_loadExistingHoldings", Fields).SetValue(_broker, true);
            _client.Filled = 40;
            _client.CashAvailable = false;
            _client.updateAccountValue("CashBalance", "95000", "USD", "test");
            var reports = new List<BrokerageMessageEvent>();
            _broker.Message += (_, message) => reports.Add(message);
            var snapshot = _broker.GetStartupAccount();
            Assert.AreEqual(40, snapshot.Holdings.Single().Quantity);
            Assert.AreEqual(40, snapshot.Orders.Single().BrokerProgress.QuantityFilled);
            Assert.IsTrue(reports.Any(e => e.Message.Contains("cash", StringComparison.OrdinalIgnoreCase)));
            Assert.AreEqual(1, _client.CashCancels);
            Assert.IsFalse(_broker.StartupCashVerified);
        }


        [Test]
        public void WorkingOrderCheckAlsoCoversActivityDuringTheStartupCashRead()
        {
            typeof(InteractiveBrokersBrokerage).GetField("_loadExistingHoldings", Fields).SetValue(_broker, true);
            _client.Filled = 40;
            _client.DuringCashRead = read =>
            {
                if (read != 1) return;
                _client.Filled = 70;
                _client.orderStatus(Id, "Submitted", 70, 30, 125, 301, 0, 125, 13, "", 0);
            };
            var snapshot = _broker.GetStartupAccount();
            var order = snapshot.Orders.Single();
            _orders.Add(order);
            _broker.OnOrderHandlerReady();
            _client.Report("A.B.20.01", 30, 70);
            _client.Fee("A.B.20.01");
            Assert.AreEqual(70, order.BrokerProgress.QuantityFilled);
            Assert.AreEqual(70, snapshot.Holdings.Single().Quantity);
            Assert.AreEqual(91248.75m, snapshot.Cash.Single().Amount);
            Assert.AreEqual(2, _client.CashReads);
            Assert.AreEqual(2, _client.CashCancels);
            Assert.IsEmpty(_events);
        }

    }
}
