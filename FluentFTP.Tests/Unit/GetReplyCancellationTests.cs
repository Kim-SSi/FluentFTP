using System;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace FluentFTP.Tests.Unit {
	public class GetReplyCancellationTests {
		private sealed class TestClient : AsyncFtpClient {
			public TestClient() {
				m_stream = new CancellableCloseStream(this);
				Config.DisconnectWithQuit = false;
			}
		}

		private sealed class CancellableCloseStream : FtpSocketStream {
			public CancellableCloseStream(AsyncFtpClient client) : base(client) { }

			public override ValueTask CloseAsync(CancellationToken token = default) {
				token.ThrowIfCancellationRequested();
				return base.CloseAsync(token);
			}
		}

		[Theory]
		[InlineData(true)]
		[InlineData(false)]
		public async Task CancelledDataCloseRetiresBothStreams(bool connected) {
			using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
			listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
			listener.Listen(1);
			using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
			using var client = new TestClient();
			var ftp = (IInternalFtpClient)client;
			var control = ftp.GetBaseStream();
			await control.ConnectAsync("127.0.0.1", ((IPEndPoint)listener.LocalEndPoint!).Port, FtpIpVersion.IPv4, deadline.Token);
			using var server = await listener.AcceptAsync(deadline.Token);
			if (!connected) control.ConnectionState = FtpConnectionState.PendingDisconnect;
			using var data = new FtpDataStream(client) { CommandStatus = new FtpReply { Code = "150" } };
			var token = new CancellationToken(canceled: true);
			var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => data.CloseAsync(token).AsTask());
			Assert.Equal(token, error.CancellationToken);
			Assert.True(control.IsDisposed);
			Assert.Null(ftp.GetBaseStream());
			Assert.True(data.IsDisposed);
		}

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public async Task CancelledReplyDisposesControlStream(bool exhaustNoop) {
			using var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
			listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
			listener.Listen(1);

			using var client = new TestClient();
			var ftp = (IInternalFtpClient)client;
			var control = ftp.GetBaseStream();
			using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
			await control.ConnectAsync("127.0.0.1", ((IPEndPoint)listener.LocalEndPoint!).Port, FtpIpVersion.IPv4, deadline.Token);
			using var server = await listener.AcceptAsync(deadline.Token);

			// Leave the reply pending. Cancellation must retire the connection before a late reply can arrive.
			using var caller = new CancellationTokenSource();
			var reply = ftp.GetReplyInternal(caller.Token, "STOR /file", exhaustNoop);
			if (exhaustNoop) {
				using var reader = new StreamReader(new NetworkStream(server));
				Assert.Equal("NOOP", await reader.ReadLineAsync().WaitAsync(deadline.Token));
			}
			caller.Cancel();

			await Assert.ThrowsAnyAsync<OperationCanceledException>(() => reply.WaitAsync(TimeSpan.FromSeconds(5)));
			Assert.True(control.IsDisposed);
			Assert.Null(ftp.GetBaseStream());
		}
	}
}
