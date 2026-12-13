using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using IBApi;
using QuantConnect.Brokerages.InteractiveBrokers;
using QuantConnect.Interfaces;
using QuantConnect.Util;
using NUnit.Framework;
using QuantConnect.Brokerages.InteractiveBrokers.Client;

namespace QuantConnect.Tests.Brokerages.InteractiveBrokers
{
    [TestFixture]
    public class InteractiveBrokersPositionSnapshotTests
    {
        private sealed class OfflineClient : InteractiveBrokersClient
        {
            public OfflineClient() : base(new EReaderMonitorSignal()) { }

            public override bool Connected => true;
            public Action<int, string> Request { get; set; }
            public List<int> Canceled { get; } = new();

            public override void RequestPositionsMulti(int requestId, string account) => Request(requestId, account);
            public override void CancelPositionsMulti(int requestId) => Canceled.Add(requestId);
        }

        private static readonly Contract Equity = new Contract { ConId = 123, Symbol = "AMZN", SecType = "STK", Exchange = "SMART", Currency = "USD" };

        private static InteractiveBrokersBrokerage CreateBrokerage(OfflineClient client, bool loadHoldings = true)
        {
            var broker = new InteractiveBrokersBrokerage();
            void Set(string field, object value) =>
                typeof(InteractiveBrokersBrokerage).GetField(field, BindingFlags.Instance | BindingFlags.NonPublic).SetValue(broker, value);
            Set("_client", client);
            Set("_account", "test");
            Set("_loadExistingHoldings", loadHoldings);
            Set("_symbolMapper", new InteractiveBrokersSymbolMapper(Composer.Instance.GetPart<IMapFileProvider>()));
            Assert.IsTrue(broker.IsConnected);
            return broker;
        }

        [Test]
        public void RepeatedAccountReadsSeeRealPositionsAndDoNotReuseAFlatStartupCache()
        {
            var client = new OfflineClient();
            using var broker = CreateBrokerage(client);
            Assert.IsEmpty(broker.GetAccountHoldings());
            Assert.IsEmpty(client.Canceled);
            client.Request = (id, account) =>
            {
                Assert.AreEqual("test", account);
                client.positionMulti(id, account, "", Equity, -12.5m, 130);
                client.positionMultiEnd(id);
            };
            var holding = broker.GetAccountHoldings().Single();
            Assert.AreEqual("AMZN", holding.Symbol.Value);
            Assert.AreEqual(-12.5m, holding.Quantity);
            Assert.AreEqual(130m, holding.AveragePrice);

            client.Request = (id, _) => client.positionMultiEnd(id);
            Assert.IsEmpty(broker.GetAccountHoldings());
            Assert.AreEqual(2, client.Canceled.Distinct().Count());
        }

        [Test]
        public void AResponseForAnotherAccountCannotChangeTheReconciledPosition()
        {
            var client = new OfflineClient();
            using var broker = CreateBrokerage(client);
            Assert.IsEmpty(broker.GetAccountHoldings());
            client.Request = (id, _) =>
            {
                client.positionMulti(id, "other", "", Equity, 100m, 55);
                client.positionMultiEnd(id);
            };
            Assert.Throws<InvalidOperationException>(() => broker.GetAccountHoldings());
        }

        [TestCase("SBF", "SAN1", Market.XPAR, "SAN")]
        [TestCase("BM", "SAN", Market.XMAD, "SAN")]
        [TestCase("HEX", "NDA FI", Market.XHEL, "NDA-FI")]
        public void PositionExchangePreservesTheEuropeanListing(string exchange, string ticker, string market, string expectedTicker)
        {
            var client = new OfflineClient();
            using var broker = CreateBrokerage(client);
            Assert.IsEmpty(broker.GetAccountHoldings());
            client.Request = (id, account) =>
            {
                var contract = new Contract { ConId = 1, SecType = "STK", Symbol = ticker, Currency = "EUR", Exchange = exchange };
                client.positionMulti(id, account, "", contract, 150m, 70);
                client.positionMultiEnd(id);
            };
            var holding = broker.GetAccountHoldings().Single();
            Assert.AreEqual(market, holding.Symbol.ID.Market);
            Assert.AreEqual(expectedTicker, holding.Symbol.Value);
        }

        [Test]
        public void ExplicitlyDisabledPositionLoadingDoesNotStartASubscription()
        {
            var client = new OfflineClient();
            using var broker = CreateBrokerage(client, loadHoldings: false);
            Assert.IsEmpty(broker.GetAccountHoldings());
            Assert.IsEmpty(broker.GetAccountHoldings());
            Assert.IsEmpty(client.Canceled);
        }

        [Test]
        public void SnapshotAfterAFlatStartupReturnsOnlyTheCurrentPosition()
        {
            using var client = new OfflineClient();
            client.Request = (id, _) => client.positionMultiEnd(id);
            Assert.IsEmpty(client.ReadPositions(41, "test", TimeSpan.FromSeconds(1)));

            var normalUpdates = 0;
            client.UpdatePortfolio += (_, _) => normalUpdates++;
            client.Request = (id, account) =>
            {
                Assert.AreEqual("test", account);
                // An unrelated FA subscription must not complete or populate our snapshot.
                client.positionMulti(100, "other", "", Equity, 11m, 45);
                client.positionMultiEnd(100);
                client.positionMulti(id, account, "", Equity, 60m, 44);
                client.positionMulti(id, account, "", Equity, 100m, 45);
                client.positionMultiEnd(id);
            };

            var holding = client.ReadPositions(42, "test", TimeSpan.FromSeconds(1)).Single();
            Assert.AreEqual(100m, holding.Quantity);
            Assert.AreEqual(45d, holding.AverageCost);
            Assert.AreEqual("test", holding.Account);
            Assert.AreEqual(1, normalUpdates);
            CollectionAssert.AreEqual(new[] { 41, 42 }, client.Canceled);
        }

        [Test]
        public void IncompleteSnapshotCannotLookLikeAFlatAccountOrLeakToTheNextQuery()
        {
            using var client = new OfflineClient();
            client.Request = (id, account) =>
            {
                client.positionMulti(id, account, "", Equity, 1m, 30);
                client.positionMultiEnd(id - 1);
            };
            Assert.Throws<TimeoutException>(() => client.ReadPositions(1, "test", TimeSpan.FromMilliseconds(25)));
            client.Request = (id, _) => client.positionMultiEnd(id);
            Assert.IsEmpty(client.ReadPositions(2, "test", TimeSpan.FromSeconds(1)));
            CollectionAssert.AreEqual(new[] { 1, 2 }, client.Canceled);
        }

        [Test]
        public void TwoAccountRowsAndFractionalSharesRemainDistinct()
        {
            using var client = new OfflineClient();
            client.Request = (id, _) =>
            {
                client.positionMulti(id, "one", "", Equity, -4.25m, 30);
                client.positionMulti(id, "two", "", Equity, 1.5m, 40);
                client.positionMultiEnd(id);
            };
            CollectionAssert.AreEquivalent(new[] { -4.25m, 1.5m },
                client.ReadPositions(3, "group", TimeSpan.FromSeconds(1)).Select(row => row.Quantity));
        }

        [Test]
        public void MatchingRequestErrorInvalidatesAnOtherwiseEmptySnapshot()
        {
            using var client = new OfflineClient();
            client.Request = (id, _) =>
            {
                client.error(id, 0, 321, "Request rejected", "");
                client.positionMultiEnd(id);
            };
            Assert.Throws<InvalidOperationException>(() => client.ReadPositions(4, "test", TimeSpan.FromSeconds(1)));
            CollectionAssert.AreEqual(new[] { 4 }, client.Canceled);
        }
    }
}
