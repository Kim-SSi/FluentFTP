using FluentFTP.Client.BaseClient;
using FluentFTP.Exceptions;
using FluentFTP.Proxy.AsyncProxy;
using FluentFTP.Proxy.SyncProxy;
using System;
using System.IO;
using System.Linq;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace FluentFTP.Tests.Unit {
	public class Socks4ProxyTests {
		private const int ControlPort = 2121;
		private const string HostName = "ftp.invalid";

		private static BaseFtpClient CreateClient(TcpListener listener, bool asyncClient, bool socks4a) {
			var profile = new FtpProxyProfile {
				FtpHost = socks4a ? HostName : "127.0.0.1",
				FtpPort = ControlPort,
				FtpCredentials = new NetworkCredential("test", "test"),
				ProxyHost = "127.0.0.1",
				ProxyPort = ((IPEndPoint)listener.LocalEndpoint).Port
			};
			BaseFtpClient client = asyncClient
				? (socks4a ? new AsyncFtpClientSocks4aProxy(profile) : new AsyncFtpClientSocks4Proxy(profile))
				: (socks4a ? new FtpClientSocks4aProxy(profile) : new FtpClientSocks4Proxy(profile));
			client.Config.DataConnectionType = FtpDataConnectionType.EPSV;
			client.Config.DisconnectWithQuit = false;
			client.Config.ReadTimeout = client.Config.DataConnectionReadTimeout = 5000;
			return client;
		}

		private static async Task CheckRequest(NetworkStream stream, int port, bool socks4a, CancellationToken token) {
			var request = new byte[9];
			await stream.ReadExactlyAsync(request, token);
			Assert.Equal(new byte[] { 4, 1, (byte)(port >> 8), (byte)port, (byte)(socks4a ? 0 : 127), 0, 0, 1, 0 }, request);
			if (socks4a) {
				var host = new byte[HostName.Length + 1];
				await stream.ReadExactlyAsync(host, token);
				Assert.Equal(HostName + "\0", Encoding.ASCII.GetString(host));
			}
		}

		private static async Task StopPeer(TcpListener listener, CancellationTokenSource cancel, Task peer) {
			cancel.Cancel();
			listener.Stop();
			// The success path already awaited the peer. On failure, preserve the original assertion.
			if (!peer.IsCompletedSuccessfully) {
				await Record.ExceptionAsync(() => peer);
			}
		}

		[Theory]
		[InlineData(false, 0, 91, 8)]
		[InlineData(true, 0, 91, 8)]
		public async Task Socks4aRequestIncludesTerminatedHostname(bool asyncClient, byte version, byte status, int length) {
			using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
			var token = deadline.Token;
			var listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			using var client = CreateClient(listener, asyncClient, true);
			var server = Task.Run(async () => {
				using var socket = await listener.AcceptSocketAsync(token);
				using var stream = new NetworkStream(socket);
				await CheckRequest(stream, ControlPort, true, token);
				var reply = new byte[] { version, status, 0, 0, 0, 0, 0, 0 };
				await stream.WriteAsync(reply.AsMemory(0, length), token);
			});
			try {
				if (client is AsyncFtpClient ac) {
					await Assert.ThrowsAsync<FtpProxyException>(() => ac.Connect(token));
				}
				else {
					Assert.Throws<FtpProxyException>(() => ((FtpClient)client).Connect());
				}
				await server;
			}
			finally {
				await StopPeer(listener, deadline, server);
			}
		}
	}
}
