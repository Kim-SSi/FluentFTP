using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class QueuedListingFailureTests {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task MissingListingCompletionWithTwoSizeRejections(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                Keepalives = 2,
                KeepaliveCommand = "SIZE /missing",
                Replies = "550 SIZE refused\r\n550 SIZE refused",
                ReadTimeoutMs = 350,
                ExpectReconnect = true
            }, async (client, _, token) => {
                var failure = await Record.ExceptionAsync(async () => {
                    if (client is AsyncFtpClient ac) await ac.GetListing("/", FtpListOption.ForceList, token);
                    else ((FtpClient)client).GetListing("/", FtpListOption.ForceList);
                });
                Assert.NotNull(failure);
            });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task FailedNoopCannotHideListingFailure(bool asyncMode) {
            FluentFTP.Client.BaseClient.BaseFtpClient? activeClient = null;
            return RunTest(asyncMode, new TestOptions {
                Keepalives = 2,
                KeepaliveCommand = "NOOP",
                Replies = "500 NOOP refused\r\n450 Listing failed\r\n550 SIZE refused",
                OnDownloadData = async (_, _, reader, _, token) => {
                    Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
                    activeClient!.Config.NoopActiveCommands = new List<string> { "SIZE /missing" };
                    Assert.Equal("SIZE /missing", await reader.ReadLineAsync().WaitAsync(token));
                }
            }, async (client, _, token) => {
                activeClient = client;
                var failure = await Record.ExceptionAsync(async () => {
                    if (client is AsyncFtpClient ac) await ac.GetListing("/", FtpListOption.ForceList, token);
                    else ((FtpClient)client).GetListing("/", FtpListOption.ForceList);
                });
                Assert.NotNull(failure);
            });
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task ListingFailureSurvivesTwoRejectedSizeCommands(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                Keepalives = 2,
                KeepaliveCommand = "SIZE /missing",
                Replies = "450 Listing failed\r\n550 SIZE refused\r\n550 SIZE refused"
            }, async (client, _, token) => {
                var failure = await Record.ExceptionAsync(async () => {
                    if (client is AsyncFtpClient ac) {
                        await ac.GetListing("/", FtpListOption.ForceList, token);
                    }
                    else {
                        ((FtpClient)client).GetListing("/", FtpListOption.ForceList);
                    }
                });
                Assert.NotNull(failure);
            });

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public Task ListingFailureSurvivesRejectedSizeProbe(bool asyncMode, bool reverseOrder) =>
            RunTest(asyncMode, new TestOptions {
                Keepalives = 1,
                KeepaliveCommand = "SIZE /missing",
                Replies = reverseOrder
                    ? "550 SIZE refused\r\n450 Listing failed"
                    : "450 Listing failed\r\n550 SIZE refused"
            }, async (client, _, token) => {
                var failure = await Record.ExceptionAsync(async () => {
                    if (client is AsyncFtpClient ac) {
                        await ac.GetListing("/", FtpListOption.ForceList, token);
                    }
                    else {
                        ((FtpClient)client).GetListing("/", FtpListOption.ForceList);
                    }
                });
                Assert.NotNull(failure);
            });
    }
}
