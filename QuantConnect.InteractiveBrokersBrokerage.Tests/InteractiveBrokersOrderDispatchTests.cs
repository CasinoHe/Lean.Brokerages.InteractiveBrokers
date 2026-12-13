using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using IBApi;
using NUnit.Framework;
using QuantConnect.Brokerages;
using QuantConnect.Brokerages.InteractiveBrokers;
using QuantConnect.Data.Auxiliary;
using QuantConnect.Interfaces;
using QuantConnect.Orders;
using QuantConnect.Securities;
using QuantConnect.Tests.Engine.DataFeeds;
using QuantConnect.Util;
using IB = QuantConnect.Brokerages.InteractiveBrokers.Client;
using LeanOrder = QuantConnect.Orders.Order;

namespace QuantConnect.Tests.Brokerages.InteractiveBrokers
{
    [TestFixture]
    public class InteractiveBrokersOrderDispatchTests
    {
        private const string Reference = "d107e5ba00174dca97dcd4455405ada9";
        private const string Marker = "IBREF-" + Reference;
        private const BindingFlags PrivateInstance = BindingFlags.Instance | BindingFlags.NonPublic;

        private sealed class RecordingClient : IB.InteractiveBrokersClient
        {
            public RecordingClient() : base(new EReaderMonitorSignal()) { }

            public override bool Connected => true;
            public Action<IBApi.Order> Send { get; set; }
            public override void PlaceOrder(Contract contract, IBApi.Order order) => Send(order);
        }

        private sealed class Eligibility : InteractiveBrokersBrokerageModel
        {
            public bool Open { get; set; } = true;
            public int Checks { get; private set; }
            public override bool CanSubmitOrder(Security security, LeanOrder order, out BrokerageMessageEvent message)
            {
                message = null;
                Checks++;
                return Open;
            }
        }

        private static FieldInfo Field(string name) => typeof(InteractiveBrokersBrokerage).GetField(name, PrivateInstance);

        private static InteractiveBrokersBrokerage CreateBroker(RecordingClient client, AlgorithmStub algorithm)
        {
            var broker = new InteractiveBrokersBrokerage();
            var maps = Composer.Instance.GetPart<IMapFileProvider>();
            Field("_algorithm").SetValue(broker, algorithm);
            Field("_client").SetValue(broker, client);
            Field("_clientId").SetValue(broker, 13);
            Field("_account").SetValue(broker, "test");
            Field("_symbolMapper").SetValue(broker, new InteractiveBrokersSymbolMapper(maps));
            Field("_exchangeProvider").SetValue(broker, new MapFilePrimaryExchangeProvider(maps));
            var cache = (ConcurrentDictionary<string, ContractDetails>)Field("_contractDetails").GetValue(broker);
            var contract = new Contract { Symbol = "SPY", SecType = "STK", Currency = "USD", Exchange = "Smart" };
            cache[InteractiveBrokersBrokerage.GetUniqueKey(contract)] = new ContractDetails { Contract = contract };
            return broker;
        }

        [TestCase("fallback " + Marker, false, false)]
        [TestCase(Marker, true, true)]
        [TestCase("normal order", false, true)]
        [TestCase("IBREF-custom", false, true)]
        public void ActualDispatchRechecksOnlyOptedInOrdersAfterPreparation(string tag, bool stillEligible, bool shouldSend)
        {
            var algorithm = new AlgorithmStub();
            var model = new Eligibility();
            algorithm.SetBrokerageModel(model);
            var security = algorithm.AddEquity("SPY");
            var order = new MarketOrder(security.Symbol, 100m, DateTime.UtcNow, tag);
            var client = new RecordingClient();
            using var broker = CreateBroker(client, algorithm);
            var waiters = (ConcurrentDictionary<int, ManualResetEventSlim>)Field("_pendingOrderResponse").GetValue(broker);
            var sent = new List<IBApi.Order>();
            client.Send = ibOrder =>
            {
                sent.Add(ibOrder);
                waiters.TryRemove(ibOrder.OrderId, out var waiter);
                waiter.Set();
            };

            // LEAN approves the request. A contract lookup, rate limit or another
            // callback then consumes the remaining time before IB can transmit.
            Assert.IsTrue(model.CanSubmitOrder(security, order, out _));
            model.Open = stillEligible;
            Assert.AreEqual(shouldSend, broker.PlaceOrder(order));
            Assert.AreEqual(shouldSend ? 1 : 0, sent.Count);
            Assert.IsEmpty(waiters);
            Assert.AreEqual(shouldSend ? 1 : 0, order.BrokerId.Count);
            bool marked = tag.EndsWith(Marker, StringComparison.Ordinal);
            Assert.AreEqual(marked ? 2 : 1, model.Checks);
            if (shouldSend)
                Assert.AreEqual(marked ? Reference : string.Empty, sent.Single().OrderRef ?? string.Empty);
        }

        [TestCase(13, "test", true)]
        [TestCase(14, "test", false)]
        [TestCase(13, "other", false)]
        public void OpenMarketOrderOnlyRecoversTheReferenceForItsOriginatingClient(int clientId, string account, bool own)
        {
            using var broker = CreateBroker(new RecordingClient(), new AlgorithmStub());
            var ibOrder = new IBApi.Order
            {
                Action = "BUY", OrderType = "MKT", TotalQuantity = 10, Tif = "DAY",
                Account = account, ClientId = clientId, OrderRef = Reference, OrderId = 12
            };
            var contract = new Contract { Symbol = "SPY", SecType = "STK", Currency = "USD", Exchange = "Smart" };
            var convert = typeof(InteractiveBrokersBrokerage).GetMethod("ConvertOrders", PrivateInstance);
            var orders = (List<LeanOrder>)convert.Invoke(broker, new object[] { ibOrder, contract, new OrderState { Status = "Submitted" } });
            Assert.AreEqual(own, orders.Single().Tag == Marker);
            CollectionAssert.AreEqual(new[] { "12" }, orders.Single().BrokerId);
        }

        [Test]
        public void AFeedLossReachesTheAlgorithmWithoutDisconnectingTheOrderChannel()
        {
            using var broker = new InteractiveBrokersBrokerage();
            var received = new List<BrokerageMessageEvent>();
            broker.Message += (_, message) => received.Add(message);
            broker.HandleError(this, new IB.ErrorEventArgs(-1, 0, 2103, "Market data farm connection is broken"));
            var feed = received.Single();
            Assert.AreEqual("2103", feed.Code);
            Assert.AreEqual(BrokerageMessageType.Information, feed.Type);
        }
    }
}
