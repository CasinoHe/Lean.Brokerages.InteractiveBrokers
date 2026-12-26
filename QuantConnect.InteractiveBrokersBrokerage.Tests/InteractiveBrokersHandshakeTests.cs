using System;
using System.Threading;
using NUnit.Framework;
using QuantConnect.Brokerages.InteractiveBrokers;

namespace QuantConnect.Tests.Brokerages.InteractiveBrokers
{
    [TestFixture]
    public class InteractiveBrokersHandshakeTests
    {
        [Test]
        public void SuccessfulHandshakeRunsOnCallerAndDisarmsBeforeReturning()
        {
            using var expired = new ManualResetEventSlim();
            var caller = Environment.CurrentManagedThreadId;
            var calls = 0;
            InteractiveBrokersBrokerage.ConnectWithTimeout(() =>
            {
                Assert.AreEqual(caller, Environment.CurrentManagedThreadId);
                calls++;
            }, TimeSpan.FromMilliseconds(100), _ => expired.Set());

            Assert.AreEqual(1, calls);
            Assert.IsFalse(expired.Wait(TimeSpan.FromMilliseconds(200)));
        }

        [Test]
        public void OrdinaryConnectionFailurePropagatesToExistingRetryLogic()
        {
            var failure = new TimeoutException("socket failed before the watchdog elapsed");
            using var expired = new ManualResetEventSlim();
            var caught = Assert.Throws<TimeoutException>(() =>
                InteractiveBrokersBrokerage.ConnectWithTimeout(() => throw failure,
                    TimeSpan.FromMilliseconds(100), _ => expired.Set()));

            Assert.AreSame(failure, caught);
            Assert.IsFalse(expired.Wait(TimeSpan.FromMilliseconds(200)));
        }

        [Test]
        public void StalledHandshakeRequestsNonzeroExitOnceWhileStillBlocked()
        {
            using var released = new ManualResetEventSlim();
            var calls = 0;
            var exitCode = 0;
            InteractiveBrokersBrokerage.ConnectWithTimeout(
                () => Assert.IsTrue(released.Wait(TimeSpan.FromSeconds(5))),
                TimeSpan.FromMilliseconds(100),
                code =>
                {
                    calls++;
                    exitCode = code;
                    released.Set();
                });

            Assert.AreEqual(1, calls);
            Assert.AreEqual(1, exitCode);
        }
    }
}
