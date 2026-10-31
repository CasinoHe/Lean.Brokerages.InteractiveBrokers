using System;
using System.Reflection;
using NUnit.Framework;
using QuantConnect.Brokerages.InteractiveBrokers;
using QuantConnect.Util;

namespace QuantConnect.Tests.Brokerages.InteractiveBrokers
{
    [TestFixture]
    public class InteractiveBrokersSecondHistoryCutoffTests
    {
        [TestCase("2026-10-31T12:30:00Z", "2026-04-30T12:30:00Z")]
        [TestCase("2024-08-31T12:30:00Z", "2024-02-29T12:30:00Z")]
        [TestCase("2026-03-08T07:30:00Z", "2025-09-08T07:30:00Z")]
        [TestCase("2026-11-01T06:30:00Z", "2026-05-01T06:30:00Z")]
        public void OldSecondStartIsClampedInUtcAcrossMonthEndsAndDst(string now, string expected)
        {
            var cutoff = Clamp(Parse("2020-01-01T00:00:00Z"), Parse(now));
            Assert.AreEqual(Parse(expected), cutoff);
            // The local filter boundary must represent the same instant, even
            // when the request and cutoff use different daylight offsets.
            Assert.AreEqual(cutoff, cutoff.ConvertFromUtc(TimeZones.NewYork).ConvertToUtc(TimeZones.NewYork));
        }

        [Test]
        public void EligibleStartAndExactBoundaryArePreserved()
        {
            var now = Parse("2026-10-30T12:00:00Z");
            var cutoff = Parse("2026-04-30T12:00:00Z");
            Assert.AreEqual(cutoff, Clamp(cutoff, now));
            Assert.AreEqual(cutoff.AddSeconds(1), Clamp(cutoff.AddSeconds(1), now));
        }

        private static DateTime Parse(string value) => DateTime.Parse(value, null,
            System.Globalization.DateTimeStyles.AdjustToUniversal | System.Globalization.DateTimeStyles.AssumeUniversal);

        private static DateTime Clamp(DateTime start, DateTime now)
        {
            var method = typeof(InteractiveBrokersBrokerage).GetMethod("ClampSecondHistoryStartUtc",
                BindingFlags.NonPublic | BindingFlags.Static);
            Assert.IsNotNull(method, "The broker cutoff must have one deterministic UTC calculation used by GetHistory");
            return (DateTime)method.Invoke(null, new object[] { start, now });
        }
    }
}
