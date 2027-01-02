using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FluentFTP.Client.BaseClient;
using FluentFTP.Exceptions;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
	public class NoopTransferReplyTests {
		public static IEnumerable<object[]> TransferReplyCases() {
			foreach (var upload in new[] { false, true }) {
				yield return new object[] { upload, "500 Internal error\r\n200 OK", "500", 1, "NOOP" };
				yield return new object[] { upload, "426 Aborted\r\n200 OK", "426", 1, "NOOP" };
				yield return new object[] { upload, "426 Aborted\r\n200 NOOP OK", "426", 1, "NOOP" };
				yield return new object[] { upload, "200 OK\r\n226 Complete\r\n200 OK", "226", 2, "NOOP" };
				yield return new object[] { upload, "250 Complete\r\n200 OK", "250", 1, "NOOP" };
				yield return new object[] { upload, "200 OK", null!, 1, "NOOP" };
				yield return new object[] { upload, "", null!, 1, "NOOP" };
				yield return new object[] { upload, "226 Complete", "226", 0, "NOOP" };
				yield return new object[] { upload, "426 Aborted", "426", 0, "NOOP" };
			}
			yield return new object[] { false, "110 MARK 4\r\n426 Aborted", "426", 0, "NOOP" };
			yield return new object[] { false, "110 MARK 4\r\n426 Aborted\r\n200 OK", "426", 1, "NOOP" };
			yield return new object[] { false, "200 OK\r\n426 Aborted", "426", 1, "NOOP" };
			yield return new object[] { false, "200 OK\r\n451 Local error", "451", 1, "NOOP" };
			yield return new object[] { false, "550 Denied\r\n200 OK", "550", 1, "NOOP" };
			yield return new object[] { false, "550 File unavailable\r\n250 Complete", "250", 1, "SIZE /missing" };
			yield return new object[] { false, "226 Complete\r\n550 File unavailable", "226", 1, "MDTM /missing" };
			yield return new object[] { false, "550 File unavailable\r\n426 Aborted", "426", 1, "STAT /missing" };
			yield return new object[] { false, "550 Denied\r\n213 16", "550", 1, "SIZE /file" };
			yield return new object[] { false, "550 Directory unavailable\r\n226 Complete", "226", 1, "CWD ." };
			yield return new object[] { true, "226 Complete\r\n550 Directory unavailable", "226", 1, "CWD ." };
			yield return new object[] { false, "550 Directory unavailable\r\n426 Aborted", "426", 1, "CWD ." };
			yield return new object[] { true, "426 Aborted\r\n550 Directory unavailable", "426", 1, "CWD ." };
			yield return new object[] { false, "550 Denied\r\n250 Directory changed", "550", 1, "CWD ." };
			yield return new object[] { false, "550 Directory unavailable\r\n451 Local error", "451", 1, "CWD ." };
			yield return new object[] { true, "552 Storage limit\r\n550 Directory unavailable", "552", 1, "CWD ." };
			yield return new object[] { false, "426 Aborted\r\n451 Error\r\n226 Closing\r\n200 OK", "426", 1, "NOOP" };
			yield return new object[] { false, "226 Complete\r\n426 Aborted\r\n200 OK", "426", 1, "NOOP" };
			yield return new object[] { false, "501 Erreur\r\n226 Complete\r\n504 Fehler", "226", 2, "NOOP" };
			yield return new object[] { false, "503 NOOP invalid during transfer\r\n226 Complete", "226", 1, "NOOP" };
			yield return new object[] { false, "257 \"/\"\r\n426 Aborted", "426", 1, "PWD" };
			yield return new object[] { false, "226 Complete\r\n502 PWD not implemented", "226", 1, "PWD" };
			yield return new object[] { false, "500-Unknown\r\n500 Syntax\r\n426-First\r\nDetails\r\n426 Last\r\n200-NOOP\r\n200 OK", "426", 2, "NOOP" };
		}

		// Separate classes let xUnit run sync/async and test groups independently and in parallel.
		public class Synchronous {
			[Theory]
			[MemberData(nameof(TransferReplyCases), MemberType = typeof(NoopTransferReplyTests))]
			public Task TransferResult(bool upload, string replies, string? expected, int keepalives, string keepalive) =>
				RunBasicTransfer(false, upload, replies, expected, keepalives, keepalive);
		}

		public class Asynchronous {
			[Theory]
			[MemberData(nameof(TransferReplyCases), MemberType = typeof(NoopTransferReplyTests))]
			public Task TransferResult(bool upload, string replies, string? expected, int keepalives, string keepalive) =>
				RunBasicTransfer(true, upload, replies, expected, keepalives, keepalive);
		}

		public class UploadCancellation {
			// Disposal starts after GetTransferReplyAsync has acquired the daemon semaphore.
			private static bool IsDataStreamDisposal(string message) =>
				message.Contains("Disposing(async)") && message.Contains("FtpSocketStream(data)");

			[Fact]
			public Task CancellationDuringDisposalPropagatesWithConnectedControl() =>
				RunTest(true, new TestOptions { ExpectReconnect = true }, async (client, _, token) => {
					using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
					client.LegacyLogger = (_, message) => {
						if (IsDataStreamDisposal(message)) caller.Cancel();
					};
					await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
						((AsyncFtpClient)client).UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck, token: caller.Token));
					Assert.True(caller.IsCancellationRequested);
					Assert.False(client.IsConnected);
				});

			[Theory]
			[InlineData(0)]
			[InlineData(8)]
			public Task MissingDownloadReplyHonoursCancellation(int stop) =>
				RunTest(true, new TestOptions {
					Keepalives = 1,
					CloseAfterTransfer = true,
					ExpectReconnect = true,
					OnDownloadData = async (data, _, reader, writer, token) => {
						Assert.Equal("NOOP", await reader.ReadLineAsync(token));
						((NetworkStream)writer.BaseStream).Socket.Close(0);
						await data.WriteAsync(Payload, token);
					}
				}, async (client, _, token) => {
					using var lost = new ManualResetEventSlim();
					using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
					client.LegacyLogger = (_, message) => {
						if (message.Contains("Indicating connection lost (NoopDaemon)")) lost.Set();
						if (IsDataStreamDisposal(message)) caller.Cancel();
					};
					var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
						DownloadBytes(client, caller.Token, new UploadProgress(lost, token), stop));
					Assert.Equal(caller.Token, error.CancellationToken);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task MissingReplyAfterControlLossHonoursCancellation(bool cancel) =>
				RunTest(true, new TestOptions {
					Keepalives = 1,
					CloseAfterTransfer = true,
					ExpectReconnect = true,
					OnDownloadData = async (data, _, reader, writer, token) => {
						// Reset control after one queued NOOP so the next active write fails.
						Assert.Equal("NOOP", await reader.ReadLineAsync(token));
						((NetworkStream)writer.BaseStream).Socket.Close(0);
						using var received = new MemoryStream();
						await data.CopyToAsync(received, token);
						Assert.Equal(Payload, received.ToArray());
					}
				}, async (client, _, token) => {
					using var lost = new ManualResetEventSlim();
					using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
					var control = ((IInternalFtpClient)client).GetBaseStream();
					FtpConnectionState? stateAtDisposal = null;
					client.LegacyLogger = (_, message) => {
						if (message.Contains("Indicating connection lost (NoopDaemon)")) {
							lost.Set();
						}
						if (IsDataStreamDisposal(message)) {
							stateAtDisposal = control.ConnectionState;
							if (cancel) caller.Cancel();
						}
					};

					var upload = ((AsyncFtpClient)client).UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck,
						progress: new UploadProgress(lost, token), token: caller.Token);
					if (cancel) {
						var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => upload);
						Assert.Equal(caller.Token, error.CancellationToken);
					}
					else {
						Assert.Equal(FtpStatus.Failed, await upload);
					}
					Assert.Equal(FtpConnectionState.PendingDisconnect, stateAtDisposal);
					Assert.Null(client.LastReply.Code);
					Assert.True(control.IsDisposed);
					Assert.True(client.Status.NoopDaemonCmdMode);
					Assert.Equal(0, client.Status.NoopDaemonAnyNoops);
				});

			[Theory]
			[InlineData("426", FtpStatus.Failed)]
			[InlineData("550", FtpStatus.Failed)]
			[InlineData("226", FtpStatus.Success)]
			public Task CancellationAfterFinalReplyPreservesResult(string code, FtpStatus expected) =>
				RunTest(true, new TestOptions {
					Keepalives = 1,
					Replies = code + " Result\r\n200 OK"
				}, async (client, progress, token) => {
					using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
					client.LegacyLogger = (_, message) => {
						if (message.Contains("Response: " + code)) caller.Cancel();
					};
					var status = await ((AsyncFtpClient)client).UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck,
						progress: progress, token: caller.Token);
					Assert.True(caller.IsCancellationRequested);
					Assert.Equal(expected, status);
					Assert.Equal(code, client.LastReply.Code);
					Assert.True(client.IsConnected);
				});
		}

		public class DelayedCompletionSync {
			[Fact]
			public Task SucceedsBeyondTenSeconds() => RunDelayedCompletion(false);
		}

		public class DelayedCompletionAsync {
			[Fact]
			public Task SucceedsBeyondTenSeconds() => RunDelayedCompletion(true);
		}

		public class DownloadRecovery {
			private sealed class FullDisk : MemoryStream {
				public override void Write(byte[] buffer, int offset, int count) => throw new IOException("Disk full");
				public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token) => throw new IOException("Disk full");
			}

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task ServerCompletionCannotMaskLocalWriteFailure(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					Replies = "226 Complete\r\n200 OK"
				}, async (client, _, token) => {
					using var output = new FullDisk();
					bool success = client is AsyncFtpClient ac
						? await ac.DownloadStream(output, "/file", token: token)
						: ((FtpClient)client).DownloadStream(output, "/file");
					Assert.False(success);
					Assert.Equal(0, output.Length);
					Assert.Equal("226", client.LastReply.Code);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public async Task ResumeHonoursReadTimeout(bool asynchronous) {
				bool resumed = false;
				await RunTest(asynchronous, new TestOptions {
					ReadTimeoutMs = 20000,
					SizeResponse = Payload.Length,
					OnDownloadData = (data, _, _, _, token) => data.WriteAsync(Payload, resumed ? 8 : 0, 8, token),
					OnAfterData = async (writer, _, token) => {
						if (!resumed) await Task.Delay(TimeSpan.FromSeconds(11), token);
						await writer.WriteLineAsync(resumed ? "226 Complete" : "426 Aborted");
					},
					OnRest = (offset, writer) => {
						Assert.Equal(8, offset);
						resumed = true;
						return writer.WriteLineAsync("350 Restarting");
					}
				}, async (client, progress, token) => {
					Assert.Equal(Payload, await DownloadBytes(client, token, progress));
					Assert.Equal("226", client.LastReply.Code);
				});
			}
		}

		public class PartialDownloads {
			private sealed class EstimatedSizeServer : FluentFTP.Servers.FtpBaseServer {
				public override bool AlwaysReadToEnd(string remotePath) => true;
			}

			[Theory]
			[InlineData(false, 0, 10)]
			[InlineData(true, 1, 10)]
			[InlineData(false, 1, 8)]
			[InlineData(true, 0, 8)]
			[InlineData(false, 0, 20)]
			[InlineData(true, 1, 20)]
			public Task RangeIgnoresEstimatedSize(bool asynchronous, int keepalives, int stopPosition) =>
				RunTest(asynchronous, new TestOptions {
					SizeResponse = 8,
					Keepalives = keepalives,
					Replies = (stopPosition == 8 ? "426 Aborted" : "226 Complete") + (keepalives > 0 ? "\r\n200 OK" : "")
				}, async (client, _, token) => {
					client.ServerHandler = new EstimatedSizeServer();
					Assert.Equal(Payload[..Math.Min(stopPosition, Payload.Length)], await DownloadBytes(client, token, stopPosition: stopPosition));
				});

			[Theory]
			[InlineData(false, false, 0)]
			[InlineData(true, false, 1)]
			[InlineData(false, true, 1)]
			[InlineData(true, true, 0)]
			[InlineData(false, true, 0, 8)]
			[InlineData(true, true, 1, 8)]
			public Task AsciiRangeIgnoresBinarySize(bool asynchronous, bool fallback, int keepalives, int stopPosition = 10) =>
				RunTest(asynchronous, new TestOptions {
					SizeResponse = 8,
					AsciiSizeResponse = fallback ? "550 SIZE not allowed in ASCII mode" : "213 16",
					Keepalives = keepalives,
					Replies = (stopPosition == 8 ? "426 Aborted" : "226 Complete") + (keepalives > 0 ? "\r\n200 OK" : "")
				}, async (client, _, token) => {
					if (client is AsyncFtpClient ac) await ac.Execute("TYPE I", token);
					else ((FtpClient)client).Execute("TYPE I");
					client.Config.DownloadDataType = FtpDataType.ASCII;
					Assert.Equal(Payload[..stopPosition], await DownloadBytes(client, token, stopPosition: stopPosition));
					Assert.Equal(fallback, client.Status.FileSizeASCIINotSupported);
				});

			[Theory]
			[InlineData(false, false)]
			[InlineData(true, false)]
			[InlineData(false, true)]
			[InlineData(true, true)]
			public Task IdleTypeCannotChangeRangeSize(bool asynchronous, bool alreadySending) =>
				RunTest(asynchronous, new TestOptions {
					SizeResponse = Payload.Length,
					AsciiSizeResponse = "213 20",
					Keepalives = 1,
					Replies = "426 Aborted\r\n200 OK"
				}, async (client, _, token) => {
					var idleStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
					client.LegacyLogger = (_, message) => {
						if (alreadySending && message.Contains("TYPE A")) {
							idleStarted.TrySetResult(true);
							Thread.Sleep(750);
						}
						if (!alreadySending && message.Contains("GetFileSize(")) {
							// Give the idle daemon a chance to change TYPE before SIZE.
							Thread.Sleep(1750);
						}
					};
					if (alreadySending) {
						// Start with binary cached and an idle TYPE A still in flight.
						if (client is AsyncFtpClient ac) await ac.Execute("TYPE I", token);
						else ((FtpClient)client).Execute("TYPE I");
					}
					client.Config.NoopInactiveCommands = new List<string> { "TYPE A" };
					if (alreadySending) await idleStarted.Task.WaitAsync(token);

					Assert.Null(await DownloadBytes(client, token, stopPosition: Payload.Length));
					Assert.Equal("426", client.LastReply.Code);
				});

			private sealed class ListingSizeServer : FluentFTP.Servers.FtpBaseServer {
				public override bool IsCustomFileSize() => true;

				public override long GetFileSize(FtpClient client, string path) {
					client.GetNameListing("/");
					Thread.Sleep(1750);
					return long.Parse(client.Execute("SIZE " + path).Message);
				}

				public override async Task<long> GetFileSizeAsync(AsyncFtpClient client, string path, CancellationToken token) {
					await client.GetNameListing("/", token);
					await Task.Delay(1750, token);
					return long.Parse((await client.Execute("SIZE " + path, token)).Message);
				}
			}

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task NestedListingPreservesRangeType(bool asynchronous) {
				int transfers = 0;
				return RunTest(asynchronous, new TestOptions {
					SizeResponse = Payload.Length,
					AsciiSizeResponse = "213 20",
					Keepalives = 1,
					OnAfterData = (writer, _, _) => writer.WriteLineAsync(++transfers == 1 ? "226 Complete\r\n200 OK" : "426 Aborted\r\n200 OK")
				}, async (client, _, token) => {
					client.ServerHandler = new ListingSizeServer();
					client.Config.ListingDataType = FtpDataType.Binary;
					client.Config.NoopInactiveCommands = new List<string> { "TYPE A" };
					Assert.Null(await DownloadBytes(client, token, stopPosition: Payload.Length));
					Assert.Equal("426", client.LastReply.Code);
					Assert.Equal(2, transfers);
				});
			}

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task FailedRangeSetupRestoresIdleKeepalives(bool asynchronous) {
				var idle = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
				return RunTest(asynchronous, new TestOptions {
					SizeResponse = Payload.Length,
					Keepalives = 1,
					OnNoop = async (writer, _) => {
						await writer.WriteLineAsync("200 OK");
						idle.TrySetResult(true);
					}
				}, async (client, _, token) => {
					client.LegacyLogger = (_, message) => {
						if (message.Contains("GetFileSize(")) throw new IOException("SIZE interrupted");
					};
					Assert.Null(await DownloadBytes(client, token, stopPosition: Payload.Length));
					client.Config.NoopInactiveCommands = new List<string> { "NOOP" };
					await idle.Task.WaitAsync(token);
				});
			}

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task StatCannotHidePartialDownloadDenial(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					SizeResponse = Payload.Length,
					Keepalives = 1,
					KeepaliveCommand = "STAT",
					Replies = "211 Ready\r\n550 Denied",
					ReplyToProbe = false,
					ExpectReconnect = true
				}, async (client, _, token) => {
					Assert.Null(await DownloadBytes(client, token, stopPosition: 8));
					Assert.Equal("550", client.LastReply.Code);
				});

			[Theory]
			[InlineData(false, "426", 0, true)]
			[InlineData(true, "426", 0, true)]
			[InlineData(false, "426", 1, true)]
			[InlineData(true, "426", 1, true)]
			[InlineData(false, null, 0, true)]
			[InlineData(true, null, 0, true)]
			[InlineData(false, null, 1, true)]
			[InlineData(true, null, 1, true)]
			[InlineData(false, "451", 0, false)]
			[InlineData(true, "550", 0, false)]
			[InlineData(false, "426", 0, false, 16)]
			[InlineData(true, "426", 0, false, 16)]
			[InlineData(false, "426", 1, false, 16)]
			[InlineData(true, "426", 1, false, 16)]
			[InlineData(false, null, 0, false, 16)]
			[InlineData(true, null, 0, false, 16)]
			[InlineData(false, null, 1, false, 16)]
			[InlineData(true, null, 1, false, 16)]
			public async Task PartialRangeStopPositionHandling(bool asynchronous, string? code, int keepalives, bool expectSuccess, int stopPosition = 8) {
				bool reportProgress = keepalives == 0 && stopPosition < Payload.Length;
				bool queriedSize = false;
				await RunTest(asynchronous, new TestOptions {
					SizeResponse = Payload.Length,
					OnSize = () => queriedSize = true,
					Keepalives = keepalives,
					Replies = code == null ? "" : (keepalives > 0 ? code + " Aborted\r\n200 OK" : code + " Aborted"),
					ReplyToProbe = code != null,
					ExpectReconnect = code == null
				}, async (client, progress, token) => {
					if (!expectSuccess && code == null && keepalives == 0) {
						// As with a full download, a sync NetworkStream reports an IOException,
						// while a timed-out async read reports a TimeoutException.
						if (asynchronous) {
							var error = await Assert.ThrowsAsync<FtpException>(() => DownloadBytes(client, token, null, stopPosition));
							Assert.IsType<TimeoutException>(error.InnerException);
						}
						else {
							Assert.Null(await DownloadBytes(client, token, null, stopPosition));
						}
						Assert.False(client.IsConnected);
						return;
					}
					var bytes = await DownloadBytes(client, token, reportProgress ? progress : null, stopPosition);
					Assert.Equal(expectSuccess ? Payload[..stopPosition] : null, bytes);
					Assert.Equal(code, client.LastReply.Code);
				});
				Assert.True(queriedSize);
			}
		}

		public class KeepaliveLifecycle {
			private sealed class InterruptedProgress : IProgress<FtpProgress> {
				private readonly UploadProgress m_progress;
				public InterruptedProgress(UploadProgress progress) => m_progress = progress;
				public void Report(FtpProgress value) {
					m_progress.Report(value);
					throw new AuthenticationException();
				}
			}

			[Theory]
			[InlineData(false, false)]
			[InlineData(true, false)]
			[InlineData(false, true)]
			[InlineData(true, true)]
			public Task AuthenticationFailureAfterOpenDrainsTransfer(bool asynchronous, bool upload) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					SizeResponse = Payload.Length,
					Replies = "200 OK\r\n426 Aborted"
				}, async (client, progress, token) => {
					var fail = new InterruptedProgress(progress);
					var error = await Assert.ThrowsAsync<FtpCommandException>(async () => {
						if (client is AsyncFtpClient ac) {
							if (upload) await ac.UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck, progress: fail, token: token);
							else await ac.DownloadBytes("/file", 0, progress: fail, token: token);
						}
						else {
							var sc = (FtpClient)client;
							if (upload) sc.UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck, progress: fail.Report);
							else sc.DownloadBytes(out _, "/file", progress: fail.Report);
						}
					});
					Assert.Equal("426", error.CompletionCode);
					Assert.True(client.Status.NoopDaemonCmdMode);
				});

			[Theory]
			[InlineData(false, false)]
			[InlineData(false, true)]
			[InlineData(true, false)]
			[InlineData(true, true)]
			public Task ActiveTransferPreservesFailure(bool asynchronous, bool upload) =>
				RunBasicTransfer(asynchronous, upload, "426 Aborted\r\n200 OK", "426", 1, active: true);

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task TrailingFailureAfterProbeAcknowledgements(bool asynchronous) =>
				RunBasicTransfer(asynchronous, false, "200 OK", "426", 1,
					onNoop: (w, _) => w.WriteLineAsync("200 OK\r\n226 Closing\r\n426 Aborted"));

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task MissingFinalProbeAckPreserves226AndRetiresSession(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					Replies = "226 Complete\r\n200 OK",
					ExpectReconnect = true,
					OnNoop = (_, _) => Task.CompletedTask
				}, async (client, _, token) => {
					Assert.Equal(Payload, await DownloadBytes(client, token));
					Assert.Equal("226", client.LastReply.Code);
					Assert.False(client.IsConnected);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task MissingProbeWithoutPriorKeepalivesRetiresSession(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					ExpectReconnect = true,
					OnNoop = (w, _) => w.WriteLineAsync("226 Complete")
				}, async (client, _, token) => {
					var reply = client is AsyncFtpClient ac
						? await ((IInternalFtpClient)ac).GetReplyInternal(token, "RETR /file", true, client.Config.ReadTimeout)
						: ((IInternalFtpClient)client).GetReplyInternal("RETR /file", true, client.Config.ReadTimeout);
					Assert.Equal("226", reply.Code);
					Assert.False(client.IsConnected);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task SessionClosedByProbe421Preserves226(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					Replies = "226 Complete\r\n200 OK",
					ExpectReconnect = true,
					OnNoop = (w, _) => w.WriteLineAsync("421 Closing control connection"),
					CloseOnNoop = true
				}, async (client, _, token) => {
					Assert.Equal(Payload, await DownloadBytes(client, token));
					Assert.Equal("226", client.LastReply.Code);
					Assert.False(client.IsConnected);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task ControlClosedWithoutRepliesFailsCleanly(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					ReplyToProbe = false,
					ExpectReconnect = true,
					CloseOnNoop = true
				}, async (client, _, token) => {
					Assert.Null(await DownloadBytes(client, token));
					Assert.Null(client.LastReply.Code);
					Assert.False(client.IsConnected);
				});

			[Theory]
			[InlineData(false, "226")]
			[InlineData(true, "426")]
			public Task RejectedSizeDoesNotConsumeCwdReply(bool asynchronous, string code) {
				var commands = new List<string> { "SIZE /missing" };
				return RunTest(asynchronous, new TestOptions {
					Keepalives = 2,
					Replies = code + " Result\r\n550 File unavailable\r\n250 Directory changed",
					OnDownloadData = async (data, _, reader, _, token) => {
						Assert.Equal("SIZE /missing", await reader.ReadLineAsync().WaitAsync(token));
						commands[0] = "CWD .";
						Assert.Equal("CWD .", await reader.ReadLineAsync().WaitAsync(token));
						await data.WriteAsync(Payload, token);
					}
				}, async (client, _, token) => {
					client.Config.NoopActiveCommands = commands;
					Assert.Equal(code == "226" ? Payload : null, await DownloadBytes(client, token));
					Assert.Equal(code, client.LastReply.Code);
					Assert.True(client.IsConnected);
				});
			}

			[Theory]
			[InlineData(false, "SIZE /file", "426 Aborted\r\n550 Denied\r\n213 16")]
			[InlineData(true, "SIZE /file", "550 Denied\r\n426 Aborted\r\n213 16")]
			[InlineData(true, "STAT /dir", "426 Aborted\r\n550 Denied\r\n212 Directory status")]
			public Task FailedTransferDrainsProbeAfterStatusReply(bool asynchronous, string command, string replies) =>
				RunBasicTransfer(asynchronous, false, replies, "426", 1, command, onNoop: async (writer, token) => {
					await Task.Delay(180, token);
					await writer.WriteLineAsync("200 OK");
				});

			[Theory]
			[InlineData(false, "SIZE /file", "550 Denied\r\n213 16", "550", true)]
			[InlineData(true, "SIZE /file", "550 Denied\r\n213 16", "550", true)]
			[InlineData(false, "TYPE I", "250 Complete\r\n200 OK", "250", true)]
			[InlineData(true, "TYPE I", "250 Complete\r\n200 OK", "250", true)]
			[InlineData(false, "CWD .", "500 Internal error\r\n200 OK\r\n250 Directory changed", "500", false)]
			[InlineData(true, "CWD .", "200 OK\r\n500 Internal error\r\n250 Directory changed", "500", false)]
			[InlineData(false, "CWD .", "250 Directory changed\r\n500 Internal error", "500", false)]
			[InlineData(true, "CWD .", "250 Directory changed\r\n500 Internal error", "500", false)]
			[InlineData(false, "CWD .", "250 Directory changed", null, true)]
			[InlineData(true, "CWD .", "250 Directory changed", null, true)]
			[InlineData(false, "CWD .", "250 Directory changed\r\n226 Complete", "226", false)]
			[InlineData(true, "CWD .", "250 Complete\r\n250 Directory changed", "250", false)]
			[InlineData(false, "CWD .", "500 Rejected\r\n200 OK\r\n550 Denied\r\n226 Closing", "550", false)]
			[InlineData(false, "CWD .", "500 Rejected\r\n550 Denied\r\n226 Closing\r\n200 OK", "550", false)]
			[InlineData(true, "CWD .", "226 Closing\r\n550 Denied\r\n200 OK\r\n500 Rejected", "550", false)]
			[InlineData(true, "CWD .", "226 Closing\r\n550 Denied\r\n250 Directory changed", "550", false)]
			[InlineData(false, "SIZE /file", "550 Denied\r\n226 Closing\r\n213 16", "550", false)]
			[InlineData(true, "SIZE /file", "226 Closing\r\n550 Denied\r\n213 16", "550", false)]
			[InlineData(false, "NOOP", "226 Closing\r\n500 Internal error\r\n200 OK\r\n200 OK", "500", false)]
			[InlineData(true, "CWD .", "226 Complete\r\n500 Rejected\r\n200 OK\r\n550 Denied", "550", false)]
			[InlineData(false, "PWD", "257 \"/\"\r\n250 Complete", "250", true)]
			[InlineData(true, "PWD", "257 \"/\"\r\n250 Complete", "250", true)]
			public Task CustomKeepaliveDisambiguation(bool asynchronous, string keepalive, string replies, string? expected, bool missingProbeAck) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					KeepaliveCommand = keepalive,
					Replies = replies,
					ExpectReconnect = expected == null || missingProbeAck,
					OnNoop = missingProbeAck || replies.Contains("200 OK") ? (_, _) => Task.CompletedTask : null
				}, async (client, _, token) => {
					Assert.Equal(expected is "226" or "250" ? Payload : null, await DownloadBytes(client, token));
					Assert.Equal(expected, client.LastReply.Code);
					Assert.Equal(0, client.Status.NoopDaemonAnyNoops);
				});

			[Theory]
			[InlineData(false, "CWD .", "500 Rejected\r\n550 Denied\r\n226 Closing", "550")]
			[InlineData(true, "CWD .", "500 Rejected\r\n550 Denied\r\n226 Closing", "550")]
			[InlineData(false, "CWD .", "200 Changed\r\n550 Denied\r\n226 Closing", "550")]
			[InlineData(true, "CWD .", "200 Changed\r\n550 Denied\r\n226 Closing", "550")]
			[InlineData(false, "CWD .", "500 Rejected\r\n226 Closing\r\n550 Denied", "550")]
			[InlineData(true, "CWD .", "500 Rejected\r\n226 Closing\r\n550 Denied", "550")]
			public Task DelayedProbeCannotHideTentativeTransferFailure(bool asynchronous, string keepalive, string replies, string expected) =>
				RunBasicTransfer(asynchronous, false, replies, expected, 1, keepalive, onNoop: async (writer, token) => {
					await Task.Delay(180, token);
					await writer.WriteLineAsync("200 OK");
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task MissingProbeCannotConfirmAmbiguousCwdFailure(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					KeepaliveCommand = "CWD .",
					Replies = "500 Rejected\r\n550 Denied\r\n226 Closing",
					OnNoop = (_, _) => Task.CompletedTask,
					ReadTimeoutMs = 350,
					ExpectReconnect = true
				}, async (client, _, token) => {
					Assert.Null(await DownloadBytes(client, token));
					Assert.Equal("550", client.LastReply.Code);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task DelayedProbeCannotHideTentativeFileQueryFailure(bool asynchronous) =>
				RunBasicTransfer(asynchronous, false, "500 Rejected\r\n550 Denied\r\n226 Closing", "550", 1,
					"SIZE /file", onNoop: async (writer, token) => {
						await Task.Delay(180, token);
						await writer.WriteLineAsync("200 OK");
					});

			[Theory]
			[InlineData(false, "550 Denied")]
			[InlineData(true, "550 Denied")]
			[InlineData(false, "450 Busy")]
			[InlineData(true, "450 Busy")]
			public Task ReversedFileQueryRejectionWaitsForProbe(bool asynchronous, string rejection) =>
				RunBasicTransfer(asynchronous, false, rejection + "\r\n500 Rejected\r\n226 Closing", rejection[..3], 1,
					"SIZE /file", onNoop: async (writer, token) => {
						await Task.Delay(180, token);
						await writer.WriteLineAsync("200 OK");
					});

			[Theory]
			[InlineData(false, "200 OK")]
			[InlineData(true, "200 OK")]
			[InlineData(false, "202 Superfluous")]
			[InlineData(true, "202 Superfluous")]
			public Task ProbeCanPrecedeTransferCompletion(bool asynchronous, string probeReply) =>
				RunBasicTransfer(asynchronous, false, "550 CWD refused", "226", 1, "CWD .",
					onNoop: (writer, _) => writer.WriteLineAsync(probeReply + "\r\n226 Complete"));

			[Theory]
			[InlineData(false, "550 Denied\r\n502 Unsupported\r\n226 Complete")]
			[InlineData(true, "550 Denied\r\n502 Unsupported\r\n226 Complete")]
			[InlineData(false, "502 Unsupported\r\n550 Denied\r\n226 Complete")]
			[InlineData(true, "502 Unsupported\r\n550 Denied\r\n226 Complete")]
			[InlineData(false, "226 Complete\r\n502 Unsupported\r\n550 Denied")]
			[InlineData(true, "226 Complete\r\n502 Unsupported\r\n550 Denied")]
			public Task TwoFileQueriesCanRejectBeforePositiveProbe(bool asynchronous, string replies) =>
				RunBasicTransfer(asynchronous, false, replies, "226", 2,
					"SIZE /file", onNoop: (writer, _) => writer.WriteLineAsync("200 OK"));

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task MixedSizeAndCwdCanConfirmWithProbe(bool asynchronous) {
				var commands = new List<string> { "SIZE /missing" };
				return RunTest(asynchronous, new TestOptions {
					Keepalives = 2,
					Replies = "226 Complete\r\n550 SIZE denied\r\n200 CWD OK",
					OnDownloadData = async (data, _, reader, _, token) => {
						Assert.Equal("SIZE /missing", await reader.ReadLineAsync().WaitAsync(token));
						commands[0] = "CWD .";
						Assert.Equal("CWD .", await reader.ReadLineAsync().WaitAsync(token));
						await data.WriteAsync(Payload, token);
					},
					OnNoop = (writer, _) => writer.WriteLineAsync("200 Probe OK")
				}, async (client, _, token) => {
					client.Config.NoopActiveCommands = commands;
					Assert.Equal(Payload, await DownloadBytes(client, token));
					Assert.Equal("226", client.LastReply.Code);
				});
			}

			[Theory]
			[InlineData(false, "550 CWD refused\r\n226 Complete")]
			[InlineData(true, "550 CWD refused\r\n226 Complete")]
			[InlineData(false, "226 Complete\r\n550 CWD refused")]
			[InlineData(true, "226 Complete\r\n550 CWD refused")]
			public Task RejectedProbePreservesConfirmedCwdTransfer(bool asynchronous, string replies) =>
				RunBasicTransfer(asynchronous, false, replies, "226", 1, "CWD .",
					onNoop: (writer, _) => writer.WriteLineAsync("502 Probe rejected"));

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task ListingAfterControlLossCannotConfirmQueuedReply(bool asynchronous) {
				var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
				return RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					CloseAfterTransfer = true,
					ExpectReconnect = true,
					OnDownloadData = async (data, _, reader, writer, token) => {
						Assert.Equal("NOOP", await reader.ReadLineAsync(token));
						((NetworkStream)writer.BaseStream).Socket.Close(0);
						await lost.Task.WaitAsync(token);
						await data.WriteAsync(Encoding.ASCII.GetBytes("entry\r\n"), token);
					}
				}, async (client, _, token) => {
					client.LegacyLogger = (_, message) => {
						if (message.Contains("Indicating connection lost (NoopDaemon)")) lost.TrySetResult();
					};
					if (client is AsyncFtpClient ac) {
						await Assert.ThrowsAsync<FtpCommandException>(() => ac.GetNameListing("/", token));
					}
					else {
						Assert.Throws<FtpCommandException>(() => ((FtpClient)client).GetNameListing("/"));
					}
				});
			}

			[Theory]
			[InlineData(false, "226", 1)]
			[InlineData(true, "226", 1)]
			[InlineData(false, "426", 1)]
			[InlineData(true, "426", 1)]
			[InlineData(false, null, 0)]
			[InlineData(true, null, 0)]
			[InlineData(false, null, 1)]
			[InlineData(true, null, 1)]
			public Task ActiveListingCollectsTransferReplyAndKeepalives(bool asynchronous, string? code, int keepalives) =>
				RunTest(asynchronous, new TestOptions {
					Active = true,
					Keepalives = keepalives,
					Replies = code == null ? "" : code + " Result",
					ReplyToProbe = code != null,
					ExpectReconnect = code == null,
					OnDownloadData = async (data, _, reader, writer, token) => {
						for (int i = 0; i < keepalives; i++) {
							Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
							await writer.WriteLineAsync("200 OK");
						}
						await data.WriteAsync(Encoding.ASCII.GetBytes("entry\r\n"), token);
					}
				}, async (client, _, token) => {
					if (code == "226" || keepalives == 0) {
						var items = client is AsyncFtpClient ac
							? await ac.GetNameListing("/", token)
							: ((FtpClient)client).GetNameListing("/");
						Assert.Equal(new[] { "entry" }, items);
					}
					else if (code == "426") {
						var err = client is AsyncFtpClient ac
							? await Assert.ThrowsAsync<FtpCommandException>(() => ac.GetNameListing("/", token))
							: Assert.Throws<FtpCommandException>(() => ((FtpClient)client).GetNameListing("/"));
						Assert.Equal("426", err.CompletionCode);
					}
					else if (client is AsyncFtpClient ac) {
						await Assert.ThrowsAsync<FtpCommandException>(() => ac.GetNameListing("/", token));
					}
					else {
						Assert.Throws<FtpCommandException>(() => ((FtpClient)client).GetNameListing("/"));
					}
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task SlowPassiveSetupPreservesBinaryMode(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					SlowSetup = true,
					Keepalives = 1,
					Replies = "226 Complete\r\n200 OK"
				}, async (client, _, token) => {
					client.Config.NoopInactiveCommands = new List<string> { "TYPE A" };
					Assert.Equal(Payload, await DownloadBytes(client, token));
					Assert.Equal(FtpDataType.Binary, client.Status.CurrentDataType);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task SlowActiveAcceptKeepsDaemonInTransferMode(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					Active = true,
					Keepalives = 1,
					KeepaliveBeforeActiveConnect = true,
					Replies = "426 Aborted\r\n200 OK"
				}, async (client, _, token) => {
					Assert.Null(await DownloadBytes(client, token));
					Assert.Equal("426", client.LastReply.Code);
				});

			[Theory]
			[InlineData(false, 0)]
			[InlineData(true, 0)]
			[InlineData(false, 1)]
			[InlineData(true, 1)]
			public Task ActiveAcceptTimeoutRetiresControlSession(bool asynchronous, int keepalives) =>
				RunTest(asynchronous, new TestOptions {
					Active = true,
					Keepalives = keepalives,
					DataConnectTimeoutMs = keepalives == 0 ? 500 : 2500,
					ExpectReconnect = true,
					NeverConnectActive = true
				}, async (client, _, token) => {
					var err = client is AsyncFtpClient ac
						? await Assert.ThrowsAsync<FtpException>(() => ac.DownloadBytes("/file", 0, token: token))
						: Assert.Throws<FtpException>(() => ((FtpClient)client).DownloadBytes(out byte[] _, "/file"));
					Assert.IsType<TimeoutException>(err.InnerException);
					Assert.True(client.Status.NoopDaemonCmdMode);
					Assert.False(client.IsConnected);
				});

			[Theory]
			[InlineData(false, false)]
			[InlineData(true, false)]
			[InlineData(false, true)]
			[InlineData(true, true)]
			public Task NextTransferAfterRetiredSessionReconnects(bool asynchronous, bool active) {
				int transfers = 0;
				return RunTest(asynchronous, new TestOptions {
					Active = active,
					SlowSetup = true,
					Keepalives = 1,
					ExpectReconnect = true,
					OnDownloadData = async (data, _, reader, _, token) => {
						if (Interlocked.Increment(ref transfers) == 1) {
							Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
						}
						await data.WriteAsync(Payload, token);
					},
					OnAfterData = (w, _, _) => w.WriteLineAsync(transfers == 1 ? "226 Complete\r\n200 OK" : "226 Complete"),
					OnNoop = (_, _) => Task.CompletedTask
				}, async (client, _, token) => {
					// First transfer retires the session on missing final probe ack.
					Assert.Equal(Payload, await DownloadBytes(client, token));
					Assert.False(client.IsConnected);
					// With Binary cached and no SIZE, OpenDataStream must reconnect and preserve TYPE I.
					client.Config.NoopInactiveCommands = new List<string> { "TYPE A" };
					Assert.Equal(Payload, await DownloadBytes(client, token));
					Assert.True(client.IsConnected);
					Assert.Equal(FtpDataType.Binary, client.Status.CurrentDataType);
				});
			}

			[Theory]
			[InlineData(false, true)]
			[InlineData(true, true)]
			[InlineData(false, false)]
			[InlineData(true, false)]
			public Task IncompleteTrailingReplyCannotConfirmSuccess(bool asynchronous, bool cleanEof) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					ExpectReconnect = true,
					OnAfterData = async (w, _, _) => {
						await w.WriteLineAsync("200 OK");
						await w.WriteLineAsync("226 Complete");
					},
					OnNoop = async (w, _) => {
						await w.WriteAsync("200 OK\r\n" + (cleanEof ? "426-Aborted\r\n" : "426 Ab"));
						await w.FlushAsync();
					},
					CloseOnNoop = cleanEof
				}, async (client, _, token) => {
					Assert.Null(await DownloadBytes(client, token));
					Assert.Null(client.LastReply.Code);
					Assert.False(client.IsConnected);
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task LiveNoopReplyDoesNotConsumeTransferResult(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					UseNoopAsyncSubclass = asynchronous,
					ReadTimeoutMs = 1000,
					OnDownloadData = async (data, _, reader, writer, token) => {
						Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
						await writer.WriteLineAsync("200 OK");
						await data.CopyToAsync(Stream.Null, token);
					},
					Replies = "426 Aborted"
				}, async (client, _, token) => {
					if (client is NoopAsyncFtpClient ac) {
						await using (var data = await ac.OpenWrite("/file", token: token)) {
							Assert.True(await ac.SendNoopAsync(token));
							Assert.Equal("200", (await ac.GetReply(token)).Code);
							Assert.Equal(0, client.Status.NoopDaemonAnyNoops);
							await data.WriteAsync(Payload, token);
						}
						Assert.True(await ac.IsStillConnected(token: token));
						Assert.Equal("426", (await ac.GetReply(token)).Code);
					}
					else {
						var sc = (FtpClient)client;
						using (var data = sc.OpenWrite("/file")) {
							Assert.True(sc.Noop(true));
							Assert.Equal("200", sc.GetReply().Code);
							Assert.Equal(0, client.Status.NoopDaemonAnyNoops);
							data.Write(Payload);
						}
						Assert.True(sc.IsStillConnected());
						Assert.Equal("426", sc.GetReply().Code);
					}
				});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task NextCommandReconnectsWhenRawCompletionIsMissing(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions { ExpectReconnect = true, ReadTimeoutMs = 500 },
					async (client, _, token) => {
						if (client is AsyncFtpClient ac) {
							await using var data = await ac.OpenRead("/file", token: token);
							await data.CopyToAsync(Stream.Null, token);
						}
						else {
							using var data = ((FtpClient)client).OpenRead("/file");
							data.CopyTo(Stream.Null);
						}
					});

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task ManualNoopDuringOpenReadIsDrainedByGetReply(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					UseNoopAsyncSubclass = asynchronous,
					OnDownloadData = async (data, _, reader, _, token) => {
						Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
						await data.WriteAsync(Payload, token);
					},
					Replies = "200 OK\r\n426 Aborted"
				}, async (client, _, token) => {
					using var sink = new MemoryStream();
					if (client is NoopAsyncFtpClient ac) {
						await using (var data = await ac.OpenRead("/file", token: token)) {
							Assert.True(await ac.SendNoopAsync(token));
							await data.CopyToAsync(sink, token);
						}
						Assert.Equal("426", (await ac.GetReply(token)).Code);
					}
					else {
						var sc = (FtpClient)client;
						using (var data = sc.OpenRead("/file")) {
							Assert.True(sc.Noop(true));
							data.CopyTo(sink);
						}
						Assert.Equal("426", sc.GetReply().Code);
					}
					Assert.Equal(Payload, sink.ToArray());
				});

			[Theory]
			[InlineData(false, "226 Done", null)]
			[InlineData(true, "226 Done", null)]
			[InlineData(false, "226 Done", "200 OK")]
			[InlineData(true, "226 Done", "200 OK")]
			[InlineData(false, "200 OK", "426 Aborted")]
			[InlineData(true, "200 OK", "426 Aborted")]
			public Task FinalReplyBeforeDisposalRestoresCommandMode(bool asynchronous, string first, string? second) =>
				RunTest(asynchronous, new TestOptions {
					UseNoopAsyncSubclass = asynchronous,
					OnDownloadData = async (data, _, reader, _, token) => {
						if (second != null) Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
						await data.WriteAsync(Payload, token);
					},
					Replies = second == null ? first : first + "\r\n" + second
				}, async (client, _, token) => {
					if (client is NoopAsyncFtpClient ac) {
						await using var data = await ac.OpenRead("/file", token: token);
						if (second != null) Assert.True(await ac.SendNoopAsync(token));
						await data.CopyToAsync(Stream.Null, token);
						Assert.Equal(first[..3], (await ac.GetReply(token)).Code);
						if (second != null) Assert.Equal(second[..3], (await ac.GetReply(token)).Code);
					}
					else {
						var sc = (FtpClient)client;
						using var data = sc.OpenRead("/file");
						if (second != null) Assert.True(sc.Noop(true));
						data.CopyTo(Stream.Null);
						Assert.Equal(first[..3], sc.GetReply().Code);
						if (second != null) Assert.Equal(second[..3], sc.GetReply().Code);
					}
					Assert.True(client.Status.NoopDaemonCmdMode);
				});

			[Theory]
			[InlineData(false, "SYST", "215 UNIX")]
			[InlineData(true, "SYST", "215 UNIX")]
			[InlineData(false, "STAT", "211 Ready")]
			[InlineData(true, "STAT /file", "213 File status")]
			[InlineData(false, "FEAT", "211-Features\r\n SIZE\r\n211 End")]
			[InlineData(true, "SIZE /file", "213 16")]
			public Task DistinctKeepaliveResponseCannotAccountFor250(bool asynchronous, string command, string acknowledgement) =>
				RunBasicTransfer(asynchronous, false, acknowledgement + "\r\n250 Complete", "250", 1, command,
					onNoop: (writer, _) => writer.WriteLineAsync("502 Probe rejected"));

			[Theory]
			[InlineData(false, "SYST", "215 UNIX", "226 Done", "226")]
			[InlineData(true, "SYST", "215 UNIX", "226 Done", "226")]
			[InlineData(false, "SIZE /missing", "550 File unavailable", "250 Complete", "250")]
			[InlineData(true, "SIZE /file", "213 16", "550 Denied", "550")]
			[InlineData(false, "CWD .", "500 Error", "250 Directory changed", "500")]
			[InlineData(true, "CWD .", "500 Error", "250 Directory changed", "500")]
			[InlineData(false, "CWD .", "250 Directory changed", "500 Error", "500")]
			[InlineData(true, "CWD .", "250 Directory changed", "500 Error", "500")]
			[InlineData(false, "CWD .", "550 Directory unavailable", "226 Complete", "226")]
			[InlineData(true, "CWD .", "426 Aborted", "550 Directory unavailable", "426")]
			[InlineData(false, "NOOP", "500 Error", "200 OK", "500")]
			[InlineData(true, "NOOP", "500 Error", "200 OK", "500")]
			[InlineData(false, "NOOP", "502 Rejected", "226 Done", "226")]
			[InlineData(true, "NOOP", "502 Rejected", "226 Done", "226")]
			public Task LiveReplyBeforeDisposal(bool asynchronous, string command, string first, string second, string expected) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = 1,
					KeepaliveCommand = command,
					OnDownloadData = async (data, _, reader, writer, token) => {
						Assert.Equal(command, await reader.ReadLineAsync().WaitAsync(token));
						await writer.WriteLineAsync(first);
						await data.WriteAsync(Payload, token);
					},
					Replies = second
				}, async (client, _, token) => {
					if (client is AsyncFtpClient ac) {
						await using (var data = await ac.OpenRead("/file", token: token)) {
							await data.CopyToAsync(Stream.Null, token);
							Assert.Equal(first[..3], (await ac.GetReply(token)).Code);
						}
						Assert.Equal(expected, (await ac.GetReply(token)).Code);
					}
					else {
						var sc = (FtpClient)client;
						using (var data = sc.OpenRead("/file")) {
							data.CopyTo(Stream.Null);
							Assert.Equal(first[..3], sc.GetReply().Code);
						}
						Assert.Equal(expected, sc.GetReply().Code);
					}
					Assert.True(client.IsConnected);
				});

			private sealed class ThrowingProgress : IProgress<FtpProgress> {
				public void Report(FtpProgress value) => throw new InvalidOperationException("Progress failed");
			}

			[Fact]
			public Task FxpProgressFailureCancelsBothReplyReaders() {
				// Neither server will complete. Cleanup must interrupt both pending reads.
				var source = new TestOptions { SizeResponse = Payload.Length, ExpectReconnect = true };
				var target = new TestOptions { SizeResponse = 1, ExpectReconnect = true, FxpProgress = true };
				return RunTest(true, source, (fromClient, _, token) =>
					RunTest(true, target, async (toClient, _, _) => {
						var transfer = ((AsyncFtpClient)fromClient).TransferFile("/file", (AsyncFtpClient)toClient, "/copy",
							existsMode: FtpRemoteExists.NoCheck, progress: new ThrowingProgress(), token: token);
						var error = await Assert.ThrowsAsync<InvalidOperationException>(() => transfer.WaitAsync(TimeSpan.FromSeconds(5)));
						Assert.Equal("Progress failed", error.Message);
						Assert.False(fromClient.IsConnected);
						Assert.False(toClient.IsConnected);
					}));
			}

			[Theory]
			[InlineData(false, "426 Aborted", "226 Done")]
			[InlineData(true, "426 Aborted", "226 Done")]
			[InlineData(false, "226 Done", "226 Done")]
			[InlineData(false, "226 Done", "426 Aborted")]
			[InlineData(true, "226 Done", "226 Done")]
			[InlineData(true, "226 Done", "426 Aborted")]
			public Task FxpChecksBothCompletions(bool asynchronous, string sourceReply, string destinationReply) {
				// Sync FXP waits on the source first, so its target daemon can queue NOOP.
				var ready = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
				var source = new TestOptions {
					SizeResponse = Payload.Length,
					OnAfterData = async (writer, _, token) => {
						await ready.Task.WaitAsync(token);
						await writer.WriteLineAsync(sourceReply);
					}
				};
				var target = new TestOptions {
					SizeResponse = 0,
					Keepalives = asynchronous ? 0 : 1,
					OnAfterData = async (writer, reader, token) => {
						if (!asynchronous) {
							Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
							await writer.WriteLineAsync("200 OK");
						}
						await writer.WriteLineAsync(destinationReply);
						ready.SetResult(true);
					}
				};
				return RunTest(asynchronous, source, (fromClient, _, token) =>
					RunTest(asynchronous, target, async (toClient, _, _) => {
						var result = fromClient is AsyncFtpClient ac
							? await ac.TransferFile("/file", (AsyncFtpClient)toClient, "/copy", existsMode: FtpRemoteExists.NoCheck, token: token)
							: ((FtpClient)fromClient).TransferFile("/file", (FtpClient)toClient, "/copy", existsMode: FtpRemoteExists.NoCheck);
						bool success = sourceReply.StartsWith("226") && destinationReply.StartsWith("226");
						Assert.Equal(success ? FtpStatus.Success : FtpStatus.Failed, result);
						Assert.Equal(sourceReply[..3], fromClient.LastReply.Code);
						Assert.Equal(destinationReply[..3], toClient.LastReply.Code);
					}));
			}

			[Theory]
			[InlineData(false, "RETR")]
			[InlineData(true, "RETR")]
			[InlineData(false, "STOR")]
			[InlineData(true, "STOR")]
			[InlineData(false, "APPE")]
			[InlineData(true, "APPE")]
			[InlineData(false, "LIST")]
			[InlineData(true, "LIST")]
			[InlineData(false, "NLST")]
			[InlineData(true, "NLST")]
			[InlineData(false, "FXP")]
			[InlineData(true, "FXP")]
			public Task InFlightIdleTypeCannotChangeTransfer(bool asynchronous, string command) {
				var idleStarted = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
				var options = new TestOptions {
					SizeResponse = command == "FXP" ? 0 : null,
					IdleKeepalives = true,
					Replies = "226 Complete",
					OnType = async (type, token) => {
						if (type == "TYPE A") {
							// Start while the client still has binary mode cached.
							idleStarted.TrySetResult(true);
							await Task.Delay(650, token);
						}
						return "200 OK";
					}
				};
				return RunTest(asynchronous, options, async (client, progress, token) => {
					if (client is AsyncFtpClient ac) await ac.Execute("TYPE I", token);
					else ((FtpClient)client).Execute("TYPE I");
					client.Config.NoopInactiveCommands = new List<string> { "TYPE A" };
					await idleStarted.Task.WaitAsync(token);

					if (command == "FXP") {
						var source = new TestOptions { SizeResponse = Payload.Length };
						source.OnAfterData = options.OnAfterData = (writer, _, _) => writer.WriteLineAsync("226 Complete");
						await RunTest(asynchronous, source, async (from, _, _) => {
							var result = from is AsyncFtpClient sender
								? await sender.TransferFile("/file", (AsyncFtpClient)client, "/copy", existsMode: FtpRemoteExists.NoCheck, token: token)
								: ((FtpClient)from).TransferFile("/file", (FtpClient)client, "/copy", existsMode: FtpRemoteExists.NoCheck);
							Assert.Equal(FtpStatus.Success, result);
						});
						Assert.Equal(("RETR", false), source.Transfer);
						Assert.Equal(("STOR", false), options.Transfer);
						return;
					}
					if (command == "STOR") {
						var status = client is AsyncFtpClient uploader
							? await uploader.UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck, progress: progress, token: token)
							: ((FtpClient)client).UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck, progress: progress.Report);
						Assert.Equal(FtpStatus.Success, status);
					}
					else if (command == "LIST") {
						var items = client is AsyncFtpClient listing
							? await listing.GetListing("/", FtpListOption.ForceList, token)
							: ((FtpClient)client).GetListing("/", FtpListOption.ForceList);
						Assert.Equal("file", Assert.Single(items).Name);
					}
					else if (command == "NLST") {
						var names = client is AsyncFtpClient namesClient
							? await namesClient.GetNameListing("/", token)
							: ((FtpClient)client).GetNameListing("/");
						Assert.Equal("file", Assert.Single(names));
					}
					else {
						if (command == "APPE") {
							using var stream = client is AsyncFtpClient appender
								? await appender.OpenAppend("/file", checkIfFileExists: false, token: token)
								: ((FtpClient)client).OpenAppend("/file", checkIfFileExists: false);
							await stream.WriteAsync(Payload, token);
						}
						else {
							using var stream = client is AsyncFtpClient reader
								? await reader.OpenRead("/file", checkIfFileExists: false, token: token)
								: ((FtpClient)client).OpenRead("/file", checkIfFileExists: false);
							using var sink = new MemoryStream();
							await stream.CopyToAsync(sink, token);
							Assert.Equal(Payload, sink.ToArray());
						}
						var reply = client is AsyncFtpClient asyncClient ? await asyncClient.GetReply(token) : ((FtpClient)client).GetReply();
						Assert.Equal("226", reply.Code);
					}
					Assert.Equal((command, false), options.Transfer);
				});
			}

			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task RejectedListingTypeIsNotAnEmptyListing(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					OnType = (type, _) => Task.FromResult(type == "TYPE A" ? "550 Type rejected" : "200 OK")
				}, async (client, _, token) => {
					client.Config.ListingDataType = FtpDataType.ASCII;
					if (client is AsyncFtpClient ac) {
						await Assert.ThrowsAsync<FtpCommandException>(() => ac.GetListing("/", FtpListOption.ForceList, token));
						await Assert.ThrowsAsync<FtpCommandException>(() => ac.GetNameListing("/", token));
					}
					else {
						Assert.Throws<FtpCommandException>(() => ((FtpClient)client).GetListing("/", FtpListOption.ForceList));
						Assert.Throws<FtpCommandException>(() => ((FtpClient)client).GetNameListing("/"));
					}
				});

			[Theory]
			[InlineData(false, true, 1)]
			[InlineData(true, true, 1)]
			[InlineData(false, false, 0)]
			[InlineData(true, false, 0)]
			[InlineData(false, false, 1)]
			[InlineData(true, false, 1)]
			public Task RawOpenReadDrainsReplyOnGetReplyOrNextCommand(bool asynchronous, bool explicitGetReply, int keepalives) =>
				RunTest(asynchronous, new TestOptions {
					Keepalives = keepalives,
					StaleDataCheck = !explicitGetReply && keepalives > 0,
					Replies = explicitGetReply ? "200 OK\r\n426 Aborted" : (keepalives == 0 ? "226 Complete" : "226 Complete\r\n200 OK")
				}, async (client, _, token) => {
					using var sink = new MemoryStream();
					if (client is AsyncFtpClient ac) {
						await using (var data = await ac.OpenRead("/file", token: token)) {
							await data.CopyToAsync(sink, token);
						}
						if (explicitGetReply) Assert.Equal("426", (await ac.GetReply(token)).Code);
					}
					else {
						var sc = (FtpClient)client;
						using (var data = sc.OpenRead("/file")) {
							data.CopyTo(sink);
						}
						if (explicitGetReply) Assert.Equal("426", sc.GetReply().Code);
					}
					Assert.Equal(Payload, sink.ToArray());
				});
		}

		public class EncryptedControl {
			[Theory]
			[InlineData(false)]
			[InlineData(true)]
			public Task RejectedDataCertificateDrainsRepliesOnlyOnce(bool asynchronous) =>
				RunTest(asynchronous, new TestOptions {
					UseTls = true,
					DataTls = true,
					Keepalives = 1,
					ReadTimeoutMs = 2000,
					OnDownloadData = async (data, _, reader, _, token) => {
						Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
						using var otherCertificate = CreateServerCertificate();
						using var tls = new SslStream(data, true);
						try {
							await tls.AuthenticateAsServerAsync(otherCertificate).WaitAsync(token);
						}
						catch (Exception ex) when (ex is AuthenticationException || ex is IOException) {
							// The client rejects the different data certificate.
						}
					},
					Replies = "426 TLS failure\r\n200 OK"
				}, async (client, _, token) => {
					client.Config.ValidateAnyCertificate = false;
					await Assert.ThrowsAsync<AuthenticationException>(() => DownloadBytes(client, token));
					Assert.True(client.IsConnected);
					Assert.Equal("426", client.LastReply.Code);
				});

			[Theory]
			[InlineData(false, "226 Complete", "226", true)]
			[InlineData(true, "226 Complete", "226", true)]
			[InlineData(false, "426 Aborted", "426", false)]
			[InlineData(true, "426 Aborted", "426", false)]
			[InlineData(false, "226 Closing\r\n426 Aborted", "426", false)]
			[InlineData(true, "226 Closing\r\n426 Aborted", "426", false)]
			public Task BufferedFtpsRepliesAreAllConsumed(bool asynchronous, string replies, string expectedCode, bool expectSuccess) =>
				RunTest(asynchronous, new TestOptions {
					UseTls = true,
					Keepalives = 1,
					OnAfterData = async (w, r, token) => {
						Assert.Equal("NOOP", await r.ReadLineAsync().WaitAsync(token));
						await w.WriteLineAsync("200 OK\r\n200 OK\r\n" + replies);
					}
				}, async (client, _, token) => {
					Assert.Equal(expectSuccess ? Payload : null, await DownloadBytes(client, token));
					Assert.Equal(expectedCode, client.LastReply.Code);
				});

			[Theory]
			[InlineData(false, true)]
			[InlineData(true, true)]
			[InlineData(false, false)]
			[InlineData(true, false)]
			public Task FailedDataTlsHandshakeRestoresCommandMode(bool asynchronous, bool active) =>
				RunTest(asynchronous, new TestOptions {
					Active = active,
					UseTls = true,
					DataTls = true,
					ExpectReconnect = true,
					FailDataHandshake = true
				}, async (client, _, token) => {
					Assert.Null(await DownloadBytes(client, token));
					Assert.True(client.Status.NoopDaemonCmdMode);
					Assert.False(client.IsConnected);
				});
		}

		private static Task RunDelayedCompletion(bool asynchronous) =>
			RunTest(asynchronous, new TestOptions {
				Keepalives = 1,
				ReadTimeoutMs = 20000,
				OnAfterData = async (w, _, token) => {
					await w.WriteLineAsync("200 OK");
					await Task.Delay(TimeSpan.FromSeconds(11), token);
					await w.WriteLineAsync("226 Complete");
				}
			}, async (client, _, token) => {
				Assert.Equal(Payload, await DownloadBytes(client, token));
				Assert.Equal("226", client.LastReply.Code);
			});

		private static Task RunBasicTransfer(bool asynchronous, bool upload, string replies, string? expected, int keepalives,
			string keepalive = "NOOP", bool active = false, Func<StreamWriter, CancellationToken, Task>? onNoop = null) {
			return RunTest(asynchronous, new TestOptions {
				Active = active,
				Keepalives = keepalives,
				KeepaliveCommand = keepalive,
				Replies = replies,
				ReplyToProbe = replies.Length > 0,
				ExpectReconnect = expected == null,
				OnNoop = onNoop
			}, async (client, progress, token) => {
				bool expectSuccess = expected is "226" or "250";
				if (upload) {
					var status = client is AsyncFtpClient ac
						? await ac.UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck, progress: progress, token: token)
						: ((FtpClient)client).UploadBytes(Payload, "/file", FtpRemoteExists.NoCheck, progress: progress.Report);
					Assert.Equal(expectSuccess ? FtpStatus.Success : FtpStatus.Failed, status);
				}
				else {
					Assert.Equal(expectSuccess ? Payload : null, await DownloadBytes(client, token));
				}
				Assert.Equal(expected, client.LastReply.Code);
				Assert.Equal(expected != null, client.IsConnected);
				if (replies.Contains("426-")) {
					Assert.Equal("426-First\nDetails", client.LastReply.InfoMessages);
					Assert.Equal("Last", client.LastReply.Message);
				}
			});
		}
	}
}
