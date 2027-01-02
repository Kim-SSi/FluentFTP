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
		[InlineData(false, false)]
		[InlineData(true, false)]
		[InlineData(false, true)]
		[InlineData(true, true)]
		public Task DestinationTimeoutAfterFullNetworkReadNeverReturnsSuccess(bool asynchronous, bool socketTimeout) =>
			RunTest(asynchronous, new TestOptions {
				SizeResponse = Payload.Length,
				Replies = "226 Complete"
			}, async (client, progress, token) => {
				using var sink = new TimeoutSink(socketTimeout);
				if (socketTimeout) {
					Assert.False(await DownloadStream(client, sink, token, progress));
				}
				else if (client is AsyncFtpClient ac) {
					var error = await Assert.ThrowsAsync<FtpException>(() => ac.DownloadStream(sink, "/file", progress: progress, token: token));
					Assert.IsType<TimeoutException>(error.InnerException);
				}
				else {
					var error = Assert.Throws<FtpException>(() => ((FtpClient)client).DownloadStream(sink, "/file", progress: progress.Report));
					Assert.IsType<TimeoutException>(error.InnerException);
				}
				Assert.Empty(sink.ToArray());
				Assert.Equal("226", client.LastReply.Code);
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
		[InlineData(false)]
		[InlineData(true)]
		public Task UploadSourceTimeoutAtReportedLengthIsNotSuccess(bool asynchronous) =>
			RunTest(asynchronous, new TestOptions {
				ExpectedUpload = Payload[..4], Replies = "226 Complete"
			}, async (client, _, token) => {
				using var source = new FailingSource(timeout: true);
				var error = client is AsyncFtpClient ac
					? await Assert.ThrowsAsync<FtpException>(() => ac.UploadStream(source, "/file", FtpRemoteExists.NoCheck, token: token))
					: Assert.Throws<FtpException>(() => ((FtpClient)client).UploadStream(source, "/file", FtpRemoteExists.NoCheck));
				Assert.IsType<TimeoutException>(error.InnerException);
				Assert.Equal("226", client.LastReply.Code);
			});

		private static Task<bool> DownloadStream(BaseFtpClient client, Stream sink, CancellationToken token, UploadProgress? progress = null) =>
			client is AsyncFtpClient ac
				? ac.DownloadStream(sink, "/file", progress: progress, token: token)
				: Task.FromResult(((FtpClient)client).DownloadStream(sink, "/file", progress: progress != null ? progress.Report : null));

		private sealed class FailingSource : MemoryStream {
			private readonly bool m_timeout;
			public FailingSource(bool timeout = false) : base(Payload) => m_timeout = timeout;
			public override long Length => m_timeout ? 4 : base.Length;
			public override int Read(byte[] buffer, int offset, int count) {
				if (Position > 0 && m_timeout) throw new TimeoutException("Source timed out");
				if (Position > 0) throw new IOException("Source failed", new IOException());
				return base.Read(buffer, offset, Math.Min(4, count));
			}
			public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken token) =>
				Task.FromResult(Read(buffer, offset, count));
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

		private sealed class TimeoutSink : MemoryStream {
			private readonly bool m_socketTimeout;
			public TimeoutSink(bool socketTimeout) => m_socketTimeout = socketTimeout;
			public override void Write(byte[] buffer, int offset, int count) {
				if (m_socketTimeout) throw new IOException("Destination timed out", new SocketException((int)SocketError.TimedOut));
				throw new TimeoutException("Destination timed out");
			}
			public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken token) {
				Write(buffer, offset, count);
				return Task.CompletedTask;
			}
		}
	}
}
