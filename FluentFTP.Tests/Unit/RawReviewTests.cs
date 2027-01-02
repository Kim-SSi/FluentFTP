using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using FluentFTP.Exceptions;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;
namespace FluentFTP.Tests.Unit {
    public class RawReviewTests {
        private sealed class ProgressRecorder : IProgress<FtpProgress> {
            public readonly List<double> Values = new List<double>();
            public void Report(FtpProgress value) => Values.Add(value.Progress);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task AccurateSizeReportsCompletionOnce(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions { SizeResponse = Payload.Length, Replies = "226 Complete" },
                async (client, _, token) => {
                    var recorder = new ProgressRecorder();
                    byte[] actual;
                    if (client is AsyncFtpClient ac) {
                        actual = await ac.DownloadBytes("/file", progress: recorder, token: token);
                    }
                    else {
                        Assert.True(((FtpClient)client).DownloadBytes(out actual, "/file", progress: recorder.Report));
                    }
                    Assert.Equal(Payload, actual);
                    Assert.Equal(1, recorder.Values.Count(value => value == 100));
                });

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public Task ConfirmedDownloadNeedsKnownLengthWhenDataSocketStaysOpen(bool asyncMode, bool withProgress) =>
            RunTest(asyncMode, new TestOptions {
                SizeResponse = Payload.Length,
                DataReadTimeoutMs = 200,
                ReadTimeoutMs = 1500,
                OnDownloadData = async (stream, _, _, writer, token) => {
                    await stream.WriteAsync(Payload, token);
                    await writer.WriteLineAsync("226 Complete");
                    await Task.Delay(800, token);
                }
            }, async (client, _, token) => {
                var recorder = new ProgressRecorder();
                byte[] actual;
                if (client is AsyncFtpClient ac) {
                    if (!withProgress) {
                        var error = await Assert.ThrowsAsync<FtpException>(() => ac.DownloadBytes("/file", token: token));
                        Assert.IsType<TimeoutException>(error.InnerException);
                        return;
                    }
                    actual = await ac.DownloadBytes("/file", progress: withProgress ? recorder : null, token: token);
                }
                else {
                    if (!withProgress) {
                        Assert.False(((FtpClient)client).DownloadBytes(out var discarded, "/file"));
                        return;
                    }
                    Assert.True(((FtpClient)client).DownloadBytes(out actual, "/file", progress: withProgress ? recorder.Report : null));
                }
                Assert.Equal(Payload, actual);
                if (withProgress) Assert.Contains(100d, recorder.Values);
            });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task RangePastEofKeepsTimeoutCompletionParity(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                SizeResponse = Payload.Length,
                DataReadTimeoutMs = 200,
                ReadTimeoutMs = 1500,
                OnDownloadData = async (stream, _, _, writer, token) => {
                    await stream.WriteAsync(Payload, token);
                    await writer.WriteLineAsync("226 Complete");
                    await Task.Delay(800, token);
                }
            }, async (client, _, token) => {
                using var sink = new MemoryStream();
                long stop = Payload.Length + 4;
                bool result = client is AsyncFtpClient ac
                    ? await ac.DownloadStream(sink, "/file", token: token, stopPosition: stop)
                    : ((FtpClient)client).DownloadStream(sink, "/file", stopPosition: stop);
                Assert.True(result);
                Assert.Equal(Payload, sink.ToArray());
            });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task UnderstatedSizeCannotConfirmTimedOutRestart(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                SizeResponse = 8,
                DataReadTimeoutMs = 200,
                ReadTimeoutMs = 1500,
                OnDownloadData = async (stream, _, _, writer, token) => {
                    await stream.WriteAsync(Payload.AsMemory(4, 8), token);
                    await writer.WriteLineAsync("226 Complete");
                    await Task.Delay(800, token);
                }
            }, async (client, _, token) => {
                using var sink = new MemoryStream();
                if (client is AsyncFtpClient ac) {
                    var error = await Assert.ThrowsAsync<FtpException>(() =>
                        ac.DownloadStream(sink, "/file", restartPosition: 4, token: token));
                    Assert.IsType<TimeoutException>(error.InnerException);
                }
                else {
                    Assert.False(((FtpClient)client).DownloadStream(sink, "/file", restartPosition: 4));
                }
                Assert.Equal(Payload.AsSpan(4, 8).ToArray(), sink.ToArray());
            });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task AsciiSizeCannotConfirmMissingDataEof(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions {
                SizeResponse = 4,
                AsciiSizeResponse = "213 4",
                DataReadTimeoutMs = 200,
                OnDownloadData = async (stream, _, _, writer, token) => {
                    await stream.WriteAsync(Payload.AsMemory(0, 4), token);
                    await writer.WriteLineAsync("226 Complete");
                    await Task.Delay(800, token);
                }
            }, async (client, _, token) => {
                client.Config.DownloadDataType = FtpDataType.ASCII;
                using var sink = new MemoryStream();
                var recorder = new ProgressRecorder();
                if (client is AsyncFtpClient ac) {
                    var error = await Assert.ThrowsAsync<FtpException>(() => ac.DownloadStream(sink, "/file", progress: recorder, token: token));
                    Assert.IsType<TimeoutException>(error.InnerException);
                }
                else {
                    Assert.False(((FtpClient)client).DownloadStream(sink, "/file", progress: recorder.Report));
                }
                Assert.Equal(Payload[..4], sink.ToArray());
            });


        [Theory]
        [InlineData(false,3)]
        [InlineData(true,3)]
        [InlineData(false,4)]
        [InlineData(true,4)]
        public async Task OpenReadRetainsRestSuppression(bool asyncMode,int reported) {
            var server=new RawProbe { Size=reported };
            var actual=await server.Run(asyncMode,4);
            Assert.DoesNotContain(server.Commands,x=>x.StartsWith("REST "));
            Assert.Equal(1,server.Commands.Count(x=>x=="RETR /file"));
            Assert.Equal(server.Payload,actual);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ProxyHighLevelRestartUsesOneSize(bool asyncMode) {
            var server = new RawProbe { Size = 16 };
            var actual = await server.Run(asyncMode, 4, highLevel: true);
            Assert.Equal(server.Payload.Skip(4), actual);
            Assert.Equal(1, server.Commands.Count(x => x == "SIZE /file"));
            Assert.Contains("REST 4", server.Commands);
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task ProxyRestartWithHeldOpenDataSocketKeepsTimeoutParity(bool asyncMode) {
            var server = new RawProbe { Size = Payload.Length, HoldOpenAfterCompletion = true };
            var actual = await server.Run(asyncMode, 4, highLevel: true);
            Assert.Equal(Payload.AsSpan(4).ToArray(), actual);
            Assert.Equal(1, server.Commands.Count(command => command == "SIZE /file"));
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task UnderstatedSizeWithProgressReadsToEof(bool asyncMode) =>
            RunTest(asyncMode, new TestOptions { SizeResponse = 4, Replies = "226 Complete" },
                async (client, progress, token) => {
                    Assert.Equal(Payload, await DownloadBytes(client, token, progress));
                });

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task AsciiProxyRangeAtReportedEofRejectsAbort(bool asyncMode) {
            var server = new RawProbe {
                DownloadType = FtpDataType.ASCII,
                AsciiSize = 8,
                TransferReply = "426 Aborted"
            };
            Assert.Null(await server.Run(asyncMode, 4, stop: 8, highLevel: true));
        }
    }
}
