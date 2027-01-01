using System;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using FluentFTP.Client.BaseClient;
using FluentFTP.Exceptions;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
	public class TransferRecoveryTests {
		[Theory]
		[InlineData(false, 0)]
		[InlineData(true, 0)]
		[InlineData(false, 4)]
		[InlineData(true, 4)]
		public Task DestinationWriteFailureNeverReturnsSuccess(bool asynchronous, int savedBytes) =>
			RunTest(asynchronous, new TestOptions {
				Replies = "226 Complete"
			}, async (client, _, token) => {
				using var sink = new FailingStream(savedBytes);
				Assert.False(await DownloadStream(client, sink, token));
				Assert.Equal("226", client.LastReply.Code);
				Assert.Equal(Payload[..savedBytes], sink.ToArray());
			});

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task UploadSourceFailureReturnsFailedAndDrainsReply(bool asynchronous) =>
			RunTest(asynchronous, new TestOptions {
				Replies = "226 Complete",
				ExpectedUpload = Payload[..4]
			}, async (client, progress, token) => {
				using var source = new FailingSource();
				var status = client is AsyncFtpClient ac
					? await ac.UploadStream(source, "/file", FtpRemoteExists.NoCheck, progress: progress, token: token)
					: ((FtpClient)client).UploadStream(source, "/file", FtpRemoteExists.NoCheck, progress: progress.Report);
				Assert.Equal(FtpStatus.Failed, status);
				Assert.Equal("226", client.LastReply.Code);
			});

		[Theory]
		[InlineData(false, false)]
		[InlineData(true, false)]
		[InlineData(false, true)]
		[InlineData(true, true)]
		public async Task PrematureEofWithKnownLengthResumesOrFails(bool asynchronous, bool canResume) {
			bool resumed = false;
			await RunTest(asynchronous, new TestOptions {
				SizeResponse = Payload.Length,
				OnRest = (offset, w) => {
					Assert.False(resumed);
					Assert.Equal(4, offset);
					resumed = true;
					return w.WriteLineAsync("350 Restarting");
				},
				OnDownloadData = async (data, _, _, _, token) => {
					if (!resumed) await data.WriteAsync(Payload.AsMemory(0, 4), token);
					else if (canResume) await data.WriteAsync(Payload.AsMemory(4), token);
				},
				OnAfterData = (w, _, _) => w.WriteLineAsync(canResume && resumed ? "226 Complete" : "426 Aborted")
			}, async (client, progress, token) => {
				Assert.Equal(canResume ? Payload : null, await DownloadBytes(client, token, progress: progress));
				Assert.Equal(canResume ? "226" : "426", client.LastReply.Code);
			});
			Assert.True(resumed);
		}

		[Theory]
		[InlineData(false, 0, "226")]
		[InlineData(true, 0, "226")]
		[InlineData(false, 0, "250")]
		[InlineData(true, 0, "250")]
		[InlineData(false, 1, "226")]
		[InlineData(true, 1, "226")]
		[InlineData(false, 1, "250")]
		[InlineData(true, 1, "250")]
		public async Task ShortCompletedDownloadDoesNotAppendAReplay(bool asynchronous, int keepalives, string code) {
			bool resumed = false;
			await RunTest(asynchronous, new TestOptions {
				SizeResponse = 2 * Payload.Length,
				Keepalives = keepalives,
				Replies = code + " Complete" + (keepalives == 0 ? "" : "\r\n200 OK"),
				// Accept REST but send the same payload from byte zero on every RETR.
				OnRest = (offset, writer) => {
					resumed = true;
					return writer.WriteLineAsync("350 Restarting");
				}
			}, async (client, progress, token) => {
				Assert.Null(await DownloadBytes(client, token, progress));
				Assert.Equal(code, client.LastReply.Code);
			});
			Assert.False(resumed);
		}

		[Theory]
		[InlineData(false, false, "426")]
		[InlineData(true, false, "426")]
		[InlineData(false, true, "226")]
		[InlineData(true, true, "226")]
		public async Task DownloadRecoversAfterTcpReset(bool asynchronous, bool unknownSize, string replyCode) {
			bool resumed = false;
			bool queriedSize = false;
			using var wrotePrefix = new ManualResetEventSlim(false);
			await RunTest(asynchronous, new TestOptions {
				SizeResponse = unknownSize ? null : Payload.Length,
				OnSize = () => queriedSize = true,
				OnRest = (offset, w) => {
					Assert.Equal(4, offset);
					resumed = true;
					return w.WriteLineAsync("350 Restarting");
				},
				OnDownloadData = async (data, socket, _, _, token) => {
					if (!resumed) {
						await data.WriteAsync(Payload.AsMemory(0, 4), token);
						wrotePrefix.Wait(token);
						socket.LingerState = new LingerOption(true, 0);
					}
					else {
						await data.WriteAsync(Payload.AsMemory(4), token);
					}
				},
				OnAfterData = (w, _, _) => w.WriteLineAsync(resumed ? "226 Complete" : replyCode + " Result")
			}, async (client, progress, token) => {
				using var sink = new SignalOnWrite(wrotePrefix.Set);
				Assert.True(await DownloadStream(client, sink, token, unknownSize ? null : progress));
				Assert.Equal(Payload, sink.ToArray());
				Assert.Equal("226", client.LastReply.Code);
			});
			Assert.True(resumed);
			Assert.Equal(!unknownSize, queriedSize);
		}

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public async Task DualChannelDropResumesWithoutNoop(bool asynchronous) {
			bool resumed = false;
			using var wrotePrefix = new ManualResetEventSlim(false);
			await RunTest(asynchronous, new TestOptions {
				ExpectReconnect = true,
				OnRest = (offset, w) => {
					Assert.Equal(4, offset);
					resumed = true;
					return w.WriteLineAsync("350 Restarting");
				},
				OnDownloadData = async (data, socket, _, _, token) => {
					if (!resumed) {
						await data.WriteAsync(Payload.AsMemory(0, 4), token);
						wrotePrefix.Wait(token);
						socket.LingerState = new LingerOption(true, 0);
					}
					else {
						await data.WriteAsync(Payload.AsMemory(4), token);
					}
				},
				CloseAfterTransfer = true,
				OnAfterData = (w, _, _) => w.WriteLineAsync("226 Complete"),
				CloseOnlyFirstTransfer = true
			}, async (client, _, token) => {
				using var sink = new SignalOnWrite(wrotePrefix.Set);
				Assert.True(await DownloadStream(client, sink, token));
				Assert.Equal(Payload, sink.ToArray());
				Assert.Equal("226", client.LastReply.Code);
			});
			Assert.True(resumed);
		}

		[Theory]
		[InlineData(false, 0, "250")]
		[InlineData(true, 0, "250")]
		[InlineData(false, 4, "226")]
		[InlineData(true, 4, "226")]
		public Task DataReadTimeoutNeverReturnsSuccess(bool asynchronous, int saved, string code) {
			return RunTest(asynchronous, new TestOptions {
				DataReadTimeoutMs = 500,
				OnDownloadData = async (data, _, _, _, token) => {
					if (saved > 0) await data.WriteAsync(Payload.AsMemory(0, saved), token);
					await ExpectDataClose(data, token);
				},
				Replies = code + " Complete"
			}, async (client, _, token) => {
				using var sink = new MemoryStream();
				if (client is AsyncFtpClient ac) {
					var err = await Assert.ThrowsAsync<FtpException>(() => ac.DownloadStream(sink, "/file", token: token));
					Assert.IsType<TimeoutException>(err.InnerException);
				}
				else {
					Assert.False(((FtpClient)client).DownloadStream(sink, "/file"));
				}
				Assert.Equal(Payload[..saved], sink.ToArray());
				Assert.Equal(code, client.LastReply.Code);
			});
		}

		[Theory]
		[InlineData(0)]
		[InlineData(1)]
		public Task AsyncCancelDuringReadRetiresControlSession(int keepalives) =>
			RunTest(true, new TestOptions {
				Keepalives = keepalives,
				ExpectReconnect = true,
				OnDownloadData = async (data, _, reader, _, token) => {
					for (int i = 0; i < keepalives; i++) Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(token));
					await data.WriteAsync(Payload.AsMemory(0, 4), token);
					await ExpectDataClose(data, token);
				},
				CloseAfterTransfer = true
			}, async (client, _, token) => {
				using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
				using var sink = new SignalOnWrite(cancel.Cancel);
				await Assert.ThrowsAnyAsync<OperationCanceledException>(
					() => ((AsyncFtpClient)client).DownloadStream(sink, "/file", token: cancel.Token));
				Assert.Equal(4, sink.Length);
				Assert.False(client.IsConnected);
			});

		private static async Task ExpectDataClose(NetworkStream data, CancellationToken token) {
			try {
				Assert.Equal(0, await data.ReadAsync(new byte[1], token));
			}
			catch (IOException ex) when (ex.InnerException is SocketException { SocketErrorCode: SocketError.ConnectionReset }) {
				// Cancelling a pending read on older runtimes can reset the data connection instead of sending EOF.
			}
		}

		private static Task<bool> DownloadStream(BaseFtpClient client, Stream sink, CancellationToken token, UploadProgress? progress = null) =>
			client is AsyncFtpClient ac
				? ac.DownloadStream(sink, "/file", progress: progress, token: token)
				: Task.FromResult(((FtpClient)client).DownloadStream(sink, "/file", progress: progress != null ? progress.Report : null));

		private sealed class FailingSource : MemoryStream {
			public FailingSource() : base(Payload) { }
			public override int Read(byte[] buffer, int offset, int count) {
				if (Position > 0) throw new IOException("Source failed", new IOException());
				return base.Read(buffer, offset, Math.Min(4, count));
			}
			public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken token) =>
				Task.FromResult(Read(buffer, offset, count));
		}

		private sealed class SignalOnWrite : MemoryStream {
			private readonly Action m_signal;
			public SignalOnWrite(Action signal) => m_signal = signal;
			public override void Write(byte[] buffer, int offset, int count) {
				base.Write(buffer, offset, count);
				if (Length >= 4) m_signal();
			}
			public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token) {
				Write(buffer, offset, count);
				return Task.CompletedTask;
			}
		}

		private sealed class FailingStream : MemoryStream {
			private readonly int m_saved;
			public FailingStream(int saved) => m_saved = saved;
			public override void Write(byte[] buffer, int offset, int count) {
				base.Write(buffer, offset, Math.Min(m_saved, count));
				throw new IOException("Destination failed", new IOException());
			}
			public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token) {
				Write(buffer, offset, count);
				return Task.CompletedTask;
			}
		}
	}
}
