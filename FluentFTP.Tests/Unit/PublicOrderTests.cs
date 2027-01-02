using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class PublicOrderTests {
        private readonly ITestOutputHelper output;
        public PublicOrderTests(ITestOutputHelper output) => this.output = output;

        [Theory]
        [InlineData(false,0)]
        [InlineData(true,0)]
        [InlineData(false,1)]
        [InlineData(true,1)]
        [InlineData(false,2)]
        [InlineData(true,2)]
        [InlineData(false,3)]
        [InlineData(true,3)]
        public Task SizeKeepalive(bool asyncMode,int order) {
            var replies=new[]{"450 File busy\r\n226 Complete","226 Complete\r\n450 File busy","450 Transfer unavailable\r\n213 16","213 16\r\n450 Transfer unavailable"};
            var probe=false;
            return RunTest(asyncMode,new TestOptions{
                Keepalives=1, KeepaliveCommand="SIZE /busy", Replies=replies[order], ReadTimeoutMs=2500,
                OnNoop=(w,_)=>{probe=true;return w.WriteLineAsync("200 NOOP OK");}
            }, async (client,_,token)=>{
                var actual=await DownloadBytes(client,token);
                output.WriteLine($"probe {probe}, returned {actual?.Length} bytes, reply {client.LastReply.Code}, connected {client.IsConnected}");
                Assert.True(probe);
                if(order<2) { Assert.Equal(Payload,actual); }
                else { Assert.Null(actual); }
                Assert.True(client.IsConnected);
            });
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task MissingSizeReplyCannotConfirmShortRange(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                Keepalives = 1,
                KeepaliveCommand = "SIZE /busy",
                Replies = "450 Transfer denied",
                ExpectReconnect = true,
                ReadTimeoutMs = 350,
                OnDownloadData = async (stream, _, reader, _, token) => {
                    Assert.Equal("SIZE /busy", await reader.ReadLineAsync().WaitAsync(token));
                    await stream.WriteAsync(Payload, 0, 4, token);
                }
            }, async (client, progress, token) => {
                Assert.Null(await DownloadBytes(client, token, progress, stopPosition: 4));
            });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task ClosingProbeCannotUndoConfirmedDownload(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                Keepalives = 1,
                KeepaliveCommand = "NOOP",
                Replies = "226 Complete\r\n500 NOOP rejected",
                OnNoop = (writer, _) => writer.WriteLineAsync("421 Goodbye"),
                CloseOnNoop = true,
                ExpectReconnect = true
            }, async (client, _, token) => {
                Assert.Equal(Payload, await DownloadBytes(client, token));
                Assert.Equal("226", client.LastReply.Code);
            });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task FailedTransferSurvivesTrailingCwdAndClose(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                Keepalives = 1,
                KeepaliveCommand = "CWD /busy",
                Replies = "550 Transfer failed\r\n250 CWD complete\r\n226 Closing"
            }, async (client, _, token) => {
                Assert.Null(await DownloadBytes(client, token));
                Assert.Equal("550", client.LastReply.Code);
            });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task RejectedCwdAndBusySizeDoNotHideCompletion(bool asyncMode) {
            FluentFTP.Client.BaseClient.BaseFtpClient? activeClient = null;
            return RunTest(asyncMode, new TestOptions {
                Keepalives = 2,
                KeepaliveCommand = "CWD /missing",
                Replies = "550 CWD refused\r\n450 SIZE busy\r\n226 Complete",
                OnDownloadData = async (stream, _, reader, _, token) => {
                    Assert.Equal("CWD /missing", await reader.ReadLineAsync().WaitAsync(token));
                    activeClient!.Config.NoopActiveCommands = new List<string> { "SIZE /busy" };
                    Assert.Equal("SIZE /busy", await reader.ReadLineAsync().WaitAsync(token));
                    await stream.WriteAsync(Payload, token);
                }
            }, async (client, progress, token) => {
                activeClient = client;
                Assert.Equal(Payload, await DownloadBytes(client, token, progress));
            });
        }

        [Theory]
        [InlineData(false, false, "226 Complete\r\n550 CWD refused\r\n450 SIZE busy", true)]
        [InlineData(true, false, "226 Complete\r\n550 CWD refused\r\n450 SIZE busy", true)]
        [InlineData(false, true, "450 SIZE busy\r\n550 CWD refused\r\n226 Complete", true)]
        [InlineData(true, true, "450 SIZE busy\r\n550 CWD refused\r\n226 Complete", true)]
        [InlineData(false, false, "550 Transfer failed\r\n250 CWD complete\r\n213 16", false)]
        [InlineData(true, false, "550 Transfer failed\r\n250 CWD complete\r\n213 16", false)]
        public Task MixedCwdAndSizeReplyOrder(bool asyncMode, bool sizeFirst, string replies, bool succeeds) {
            FluentFTP.Client.BaseClient.BaseFtpClient? activeClient = null;
            string first = sizeFirst ? "SIZE /busy" : "CWD /missing";
            string second = sizeFirst ? "CWD /missing" : "SIZE /busy";
            return RunTest(asyncMode, new TestOptions {
                Keepalives = 2,
                KeepaliveCommand = first,
                Replies = replies,
                OnDownloadData = async (stream, _, reader, _, token) => {
                    Assert.Equal(first, await reader.ReadLineAsync().WaitAsync(token));
                    activeClient!.Config.NoopActiveCommands = new List<string> { second };
                    Assert.Equal(second, await reader.ReadLineAsync().WaitAsync(token));
                    await stream.WriteAsync(Payload, token);
                }
            }, async (client, progress, token) => {
                activeClient = client;
                var result = await DownloadBytes(client, token, progress);
                if (succeeds) Assert.Equal(Payload, result);
                else Assert.Null(result);
            });
        }

    }
}
