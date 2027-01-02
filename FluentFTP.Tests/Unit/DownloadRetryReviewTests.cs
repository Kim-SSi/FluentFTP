using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class DownloadRetryReviewTests {
        private readonly ITestOutputHelper output;
        public DownloadRetryReviewTests(ITestOutputHelper output) => this.output = output;

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task LostSizeReplyDoesNotAbortRetry(bool asyncMode) {
            var path = Path.GetTempFileName();
            int transfers = 0;
            var options = new TestOptions {
                ExpectReconnect = true,
                ResetOnSizeQuery = 2,
                SizeResponse = Payload.Length,
                OnDownloadData = (stream, _, _, _, token) => {
                    int start = ++transfers == 1 ? 4 : 0;
                    return stream.WriteAsync(Payload, start, Payload.Length - start, token);
                },
                OnAfterData = (writer, _, _) => writer.WriteLineAsync(transfers == 1 ? "426 Aborted" : "226 Complete")
            };
            try {
                File.WriteAllBytes(path, Payload[..4]);
                await RunTest(asyncMode, options, async (client, _, token) => {
                    client.Config.RetryAttempts = 2;
                    client.Config.VerifyMethod = FtpVerifyMethod.Size;
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry, token: token)
                        : ((FtpClient)client).DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Equal(2, transfers);
                    Assert.Equal(Payload, File.ReadAllBytes(path));
                });
            }
            finally { File.Delete(path); }
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task VerificationRetryRefreshesRemoteSize(bool asyncMode) {
            var path = Path.GetTempFileName();
            File.WriteAllBytes(path, Payload.Take(4).ToArray());
            int sizes = 0;
            int transfers = 0;
            var restarts = new List<long>();
            var options = new TestOptions { SizeResponse = Payload.Length, Replies = "226 Complete" };
            options.OnSize = () => {
                if (++sizes >= 2) options.SizeResponse = 10;
            };
            options.OnRest = (position, writer) => {
                restarts.Add(position);
                return writer.WriteLineAsync("350 Restarting");
            };
            options.OnDownloadData = (stream, _, _, _, token) => {
                transfers++;
                return stream.WriteAsync(Payload, transfers == 1 ? 4 : 0, transfers == 1 ? 12 : 10, token);
            };
            try {
                await RunTest(asyncMode, options, async (client, progress, token) => {
                    client.Config.RetryAttempts = 2;
                    client.Config.VerifyMethod = FtpVerifyMethod.Size;
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry, progress, token)
                        : ((FtpClient)client).DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry, progress.Report);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Equal(Payload.Take(10), File.ReadAllBytes(path));
                    Assert.Equal(new long[] { 4 }, restarts);
                    Assert.Equal(2, transfers);
                    Assert.True(sizes >= 3);
                });
            }
            finally { File.Delete(path); }
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public Task FailedFullSaveRetriesFromZero(bool asyncMode, bool existingPrefix) {
            var path = Path.GetTempFileName();
            if (existingPrefix) File.WriteAllBytes(path, Payload[..4]);
            else File.Delete(path);
            int transfers = 0;
            var restarts = new List<long>();
            var options = new TestOptions {
                SizeResponse = Payload.Length,
                OnRest = (offset, writer) => {
                    restarts.Add(offset);
                    return writer.WriteLineAsync("350 Restarting");
                },
                OnDownloadData = (stream, _, _, _, token) => {
                    transfers++;
                    var start = transfers == 1 && existingPrefix ? 4 : 0;
                    return stream.WriteAsync(Payload, start, Payload.Length - start, token);
                },
                OnAfterData = (writer, _, _) => writer.WriteLineAsync(transfers == 1 ? "426 Aborted" : "226 Complete")
            };
            return RunTest(asyncMode, options, async (client, _, token) => {
                try {
                    client.Config.RetryAttempts = 2;
                    client.Config.VerifyMethod = FtpVerifyMethod.Size;
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry, token: token)
                        : ((FtpClient)client).DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Equal(Payload, File.ReadAllBytes(path));
                    Assert.Equal(existingPrefix ? new long[] { 4 } : Array.Empty<long>(), restarts);
                    Assert.Equal(2, transfers);
                }
                finally { File.Delete(path); }
            });
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task RemoteShrinkAfterFailedResumeRestartsFromZero(bool asyncMode) {
            var path = Path.GetTempFileName();
            File.WriteAllText(path, "XXXX");
            int sizes = 0;
            int transfers = 0;
            var restarts = new List<long>();
            var options = new TestOptions {
                SizeResponse = Payload.Length,
                OnRest = (offset, writer) => {
                    restarts.Add(offset);
                    return writer.WriteLineAsync("350 Restarting");
                },
                OnDownloadData = (stream, _, _, _, token) => {
                    transfers++;
                    var start = transfers == 1 ? 4 : 0;
                    return stream.WriteAsync(Payload, start, 10 - start, token);
                },
                Replies = "226 Complete"
            };
            options.OnSize = () => {
                if (++sizes >= 2) options.SizeResponse = 10;
            };
            return RunTest(asyncMode, options, async (client, _, token) => {
                try {
                    client.Config.RetryAttempts = 2;
                    client.Config.VerifyMethod = FtpVerifyMethod.Size;
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry, token: token)
                        : ((FtpClient)client).DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Equal(Payload[..10], File.ReadAllBytes(path));
                    Assert.Equal(new long[] { 4 }, restarts);
                    Assert.Equal(2, transfers);
                    Assert.True(sizes >= 3);
                }
                finally { File.Delete(path); }
            });
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task RemoteShrinkToZeroRetriesFromStart(bool asyncMode) {
            var path = Path.GetTempFileName();
            File.WriteAllBytes(path, Payload[..4]);
            int sizes = 0;
            int transfers = 0;
            var restarts = new List<long>();
            var options = new TestOptions {
                SizeResponse = Payload.Length,
                Replies = "226 Complete",
                OnRest = (offset, writer) => {
                    restarts.Add(offset);
                    return writer.WriteLineAsync("350 Restarting");
                },
                OnDownloadData = (stream, _, _, _, token) => {
                    transfers++;
                    return transfers == 1 ? stream.WriteAsync(Payload, 4, 4, token) : Task.CompletedTask;
                }
            };
            options.OnSize = () => {
                if (++sizes >= 2) options.SizeResponse = 0;
            };
            return RunTest(asyncMode, options, async (client, _, token) => {
                try {
                    client.Config.RetryAttempts = 2;
                    client.Config.VerifyMethod = FtpVerifyMethod.Size;
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry, token: token)
                        : ((FtpClient)client).DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Empty(File.ReadAllBytes(path));
                    Assert.Equal(new long[] { 4 }, restarts);
                    Assert.Equal(2, transfers);
                    Assert.True(sizes >= 3);
                }
                finally { File.Delete(path); }
            });
        }

        [Theory]
        [InlineData(false, false)]
        [InlineData(true, false)]
        [InlineData(false, true)]
        [InlineData(true, true)]
        public async Task ShortFileThenRetry(bool asyncMode, bool firstShort) {
            var attempts = new List<long>();
            int pos = 0;
            int sizes = 0;
            bool restIssued = false;
            await RunTest(asyncMode, new TestOptions {
                SizeResponse = 16,
                OnSize = () => sizes++,
                OnRest = (offset,w) => {
                    attempts.Add(offset);
                    pos = (int)offset;
                    restIssued = true;
                    return w.WriteLineAsync("350 Restarting");
                },
                OnDownloadData = (stream,_,_,_,ct) => {
                    if (!restIssued) pos = 0;
                    restIssued = false;
                    return stream.WriteAsync(Payload,pos,firstShort && attempts.Count == 1 ? 4 : Payload.Length-pos,ct);
                },
                Replies = "226 Complete"
            }, async (client,_,ct) => {
                client.Config.RetryAttempts = 2;
                client.Config.VerifyMethod = FtpVerifyMethod.Size;
                var path = Path.GetTempFileName();
                try {
                    File.WriteAllBytes(path,Payload[..4]);
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path,"/file", FtpLocalExists.Resume, FtpVerify.Retry, token:ct)
                        : ((FtpClient)client).DownloadFile(path,"/file", FtpLocalExists.Resume, FtpVerify.Retry);
                    var saved = File.ReadAllBytes(path);
                    var trace = $"REST offsets {string.Join(',',attempts)} status {status} length {saved.Length} saved {System.Text.Encoding.ASCII.GetString(saved)}";
                    output.WriteLine(trace);
                    // Initial SIZE, one refresh per retry, then verification.
                    Assert.Equal(firstShort ? 3 : 2, sizes);
                    Assert.True(status == FtpStatus.Success && saved.SequenceEqual(Payload),trace);
                }
                finally { File.Delete(path); }
            });
        }

        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public async Task VerificationFailureOverwritesFromZero(bool asyncMode) {
            int sizeCalls = 0;
            int transfers = 0;
            int position = 0;
            bool restIssued = false;
            var offsets = new List<long>();
            var options = new TestOptions {
                SizeResponse = Payload.Length,
                Replies = "226 Complete",
                OnRest = (offset, writer) => {
                    offsets.Add(offset);
                    position = (int)offset;
                    restIssued = true;
                    return writer.WriteLineAsync("350 Restarting");
                },
                OnDownloadData = (stream, _, _, _, token) => {
                    transfers++;
                    if (!restIssued) position = 0;
                    restIssued = false;
                    return stream.WriteAsync(Payload, position, Payload.Length - position, token);
                }
            };
            options.OnSize = () => {
                sizeCalls++;
                // Simulate a transient wrong size during the first verification.
                options.SizeResponse = sizeCalls == 2 ? Payload.Length + 4 : Payload.Length;
            };
            await RunTest(asyncMode, options, async (client, _, token) => {
                client.Config.RetryAttempts = 2;
                client.Config.VerifyMethod = FtpVerifyMethod.Size;
                var path = Path.GetTempFileName();
                try {
                    File.WriteAllBytes(path, Payload[..4]);
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry, token: token)
                        : ((FtpClient)client).DownloadFile(path, "/file", FtpLocalExists.Resume, FtpVerify.Retry);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Equal(Payload, File.ReadAllBytes(path));
                    Assert.Equal(new long[] { 4 }, offsets);
                    Assert.Equal(2, transfers);
                    Assert.True(sizeCalls >= 3);
                }
                finally { File.Delete(path); }
            });
        }

        [Theory]
        [InlineData(false, 8)]
        [InlineData(true, 8)]
        [InlineData(false, 16)]
        [InlineData(true, 16)]
        public async Task OverwriteRetryIgnoresStaleLocalBytes(bool asyncMode, int staleBytes) {
            var path = Path.GetTempFileName();
            File.WriteAllBytes(path, Encoding.ASCII.GetBytes(new string('X', staleBytes)));
            try {
                int transfers = 0;
                var offsets = new List<long>();
                await RunTest(asyncMode, new TestOptions {
                    SizeResponse = Payload.Length,
                    OnRest = (offset, writer) => {
                        offsets.Add(offset);
                        return writer.WriteLineAsync("350 Restarting");
                    },
                    OnDownloadData = async (stream, _, _, _, token) => {
                        transfers++;
                        await stream.WriteAsync(Payload, 0, transfers == 1 ? 4 : Payload.Length, token);
                    },
                    OnAfterData = (writer, _, _) => writer.WriteLineAsync(transfers == 1 ? "426 Aborted" : "226 Complete")
                }, async (client, _, token) => {
                    client.Config.RetryAttempts = 3;
                    client.Config.VerifyMethod = FtpVerifyMethod.Size;
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", FtpLocalExists.Overwrite, FtpVerify.Retry, token: token)
                        : ((FtpClient)client).DownloadFile(path, "/file", FtpLocalExists.Overwrite, FtpVerify.Retry);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Equal(Payload, File.ReadAllBytes(path));
                    Assert.Empty(offsets);
                    Assert.Equal(2, transfers);
                });
            }
            finally { File.Delete(path); }
        }

        [Theory]
        [InlineData(false, FtpLocalExists.Overwrite)]
        [InlineData(true, FtpLocalExists.Overwrite)]
        [InlineData(false, FtpLocalExists.Resume)]
        [InlineData(true, FtpLocalExists.Resume)]
        public Task FreshRetryDoesNotRequireRest(bool asyncMode, FtpLocalExists mode) {
            int transfers = 0;
            var path = Path.GetTempFileName();
            if (mode == FtpLocalExists.Resume) File.Delete(path);
            return RunTest(asyncMode, new TestOptions {
                SizeResponse = Payload.Length,
                OnRest = (_, writer) => writer.WriteLineAsync("502 REST not implemented"),
                OnDownloadData = (stream, _, _, _, token) =>
                    stream.WriteAsync(Payload, 0, transfers++ == 0 ? 4 : Payload.Length, token),
                OnAfterData = (writer, _, _) => writer.WriteLineAsync(transfers == 1 ? "426 Aborted" : "226 Complete")
            }, async (client, _, token) => {
                try {
                    client.Config.RetryAttempts = 2;
                    client.Config.VerifyMethod = FtpVerifyMethod.Size;
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path, "/file", mode, FtpVerify.Retry, token: token)
                        : ((FtpClient)client).DownloadFile(path, "/file", mode, FtpVerify.Retry);
                    Assert.Equal(FtpStatus.Success, status);
                    Assert.Equal(Payload, File.ReadAllBytes(path));
                    Assert.Equal(2, transfers);
                }
                finally { File.Delete(path); }
            });
        }
    }
}
