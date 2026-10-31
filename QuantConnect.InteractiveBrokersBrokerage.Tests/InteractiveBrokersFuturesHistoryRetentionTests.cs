using System;
using System.Reflection;
using Newtonsoft.Json;
using NUnit.Framework;
using QuantConnect.Brokerages.InteractiveBrokers;
using QuantConnect.Configuration;

namespace QuantConnect.Tests.Brokerages.InteractiveBrokers
{
    [TestFixture, NonParallelizable]
    public class InteractiveBrokersFuturesHistoryRetentionTests
    {
        [TestCase("CLF26", "2025-12-31", "2027-12-31T23:59:59Z", false)]
        [TestCase("CLF26", "2025-12-31", "2028-01-01T00:00:00Z", true)]
        [TestCase("MCLH24", "2024-02-29", "2026-02-28T23:59:59Z", false)]
        [TestCase("MCLH24", "2024-02-29", "2026-03-01T00:00:00Z", true)]
        [TestCase("GCZ24", "2024-11-01", "2026-11-01T20:30:00Z", false)]
        [TestCase("GCZ24", "2024-11-01", "2026-11-02T00:30:00Z", true)]
        public void ExactCatalogExpiryControlsDownloaderRetentionWithoutChangingSymbol(string ticker, string expiry, string now, bool unavailable)
        {
            var symbol = SymbolRepresentation.ParseFutureSymbol(ticker);
            var identity = symbol.ID;
            WithMetadata(ticker, expiry, true, () => Assert.AreEqual(unavailable, Expired(symbol, now)));
            Assert.AreEqual(identity, symbol.ID, "Catalog retention metadata must never rewrite the trading contract identity");
        }

        [Test]
        public void AnotherContractOrNonDownloaderCannotOverrideRetention()
        {
            var symbol = SymbolRepresentation.ParseFutureSymbol("CLF26");
            WithMetadata("CLG26", "2030-01-31", true, () => Assert.IsTrue(Expired(symbol, "2028-01-01T00:00:00Z")));
            WithMetadata("CLF26", "2030-01-31", false, () => Assert.IsTrue(Expired(symbol, "2028-01-01T00:00:00Z")));
        }

        private static bool Expired(Symbol symbol, string now)
        {
            var method = typeof(InteractiveBrokersBrokerage).GetMethod("IsFuturesHistoryUnavailable", BindingFlags.Static | BindingFlags.NonPublic);
            Assert.IsNotNull(method, "The native guard must honor the downloader's exact-contract catalog expiry");
            var utcNow = DateTime.Parse(now, null, System.Globalization.DateTimeStyles.AdjustToUniversal | System.Globalization.DateTimeStyles.AssumeUniversal);
            return (bool)method.Invoke(null, new object[] { symbol, utcNow, TimeZones.NewYork });
        }

        private static void WithMetadata(string ticker, string expiry, bool downloader, Action check)
        {
            const string key = "data-downloader-futures-expiration-dates";
            var previous = Config.Get(key, null); var oldDownloader = Config.Get("data-downloader", null);
            try
            {
                Config.Set("data-downloader", downloader ? "BrokerageDataDownloader" : string.Empty);
                Config.Set(key, JsonConvert.SerializeObject(new System.Collections.Generic.Dictionary<string, string> { [ticker] = expiry }));
                check();
            }
            finally { Config.Set(key, previous); Config.Set("data-downloader", oldDownloader); }
        }
    }
}
