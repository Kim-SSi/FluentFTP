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
		private const string Body = "0123456789abcdef";
		private static readonly byte[] Reply = { 0, 90, 0x30, 0x39, 127, 0, 0, 1 };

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
		[InlineData(false, false)]
		[InlineData(false, true)]
		[InlineData(true, false)]
		[InlineData(true, true)]
		public async Task TransfersKeepOnlyFtpBytes(bool asyncClient, bool socks4a) {
			using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
			var token = deadline.Token;
			var listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			using var client = CreateClient(listener, asyncClient, socks4a);
			var server = Task.Run(() => Serve(listener, socks4a, token));
			try {
				using var saved = new MemoryStream();
				if (client is AsyncFtpClient ac) {
					await ac.Connect(token);
					Assert.True(await ac.DownloadStream(saved, "/file", token: token));
					Assert.Equal(Body, Encoding.ASCII.GetString(saved.ToArray()));
					saved.SetLength(0);
					await using (var stream = await ac.OpenRead("/file", FtpDataType.Binary, 0, -1, token)) {
						Assert.Equal(0, stream.Position);
						await stream.CopyToAsync(saved, token);
					}
					Assert.True((await ac.GetReply(token)).Success);
					Assert.Equal(Body, Encoding.ASCII.GetString(saved.ToArray()));
					Assert.Equal("file", Assert.Single(await ac.GetNameListing("/", token)));
					Assert.Equal("file", Assert.Single(await ac.GetListing("/", FtpListOption.ForceList, token)).Name);
					Assert.Equal(new[] { "Lines captured:", "file" }, await ac.ExecuteDownloadText("TEXT", token));
					saved.SetLength(0);
					Assert.True(await ac.DownloadStream(saved, "/file", 4, stopPosition: 10, token: token));
					Assert.Equal(Body[4..10], Encoding.ASCII.GetString(saved.ToArray()));
					await server;
					await ac.Disconnect(token);
				}
				else {
					var sc = (FtpClient)client;
					sc.Connect();
					Assert.True(sc.DownloadStream(saved, "/file"));
					Assert.Equal(Body, Encoding.ASCII.GetString(saved.ToArray()));
					saved.SetLength(0);
					using (var stream = sc.OpenRead("/file", FtpDataType.Binary, 0, -1)) {
						Assert.Equal(0, stream.Position);
						stream.CopyTo(saved);
					}
					Assert.True(sc.GetReply().Success);
					Assert.Equal(Body, Encoding.ASCII.GetString(saved.ToArray()));
					Assert.Equal("file", Assert.Single(sc.GetNameListing("/")));
					Assert.Equal("file", Assert.Single(sc.GetListing("/", FtpListOption.ForceList)).Name);
					Assert.Equal(new[] { "Lines captured:", "file" }, sc.ExecuteDownloadText("TEXT"));
					saved.SetLength(0);
					Assert.True(sc.DownloadStream(saved, "/file", 4, stopPosition: 10));
					Assert.Equal(Body[4..10], Encoding.ASCII.GetString(saved.ToArray()));
					await server;
					sc.Disconnect();
				}
			}
			finally {
				await StopPeer(listener, deadline, server);
			}
		}

		[Theory]
		[InlineData(false, false, false)]
		[InlineData(false, true, false)]
		[InlineData(true, false, false)]
		[InlineData(true, true, false)]
		[InlineData(true, false, true)]
		[InlineData(true, true, true)]
		public async Task FailedDataConnectionLeavesControlUsable(bool asyncClient, bool clone, bool stall) {
			using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
			var token = deadline.Token;
			var listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			using var original = CreateClient(listener, asyncClient, false);
			using var copy = clone ? original.Clone() : null;
			var client = copy ?? original;
			var server = Task.Run(() => Serve(listener, false, token, rejectData: true, stall: stall));
			try {
				if (client is AsyncFtpClient ac) {
					await ac.Connect(token);
					if (stall) {
						ac.Config.DataConnectionReadTimeout = 350;
						await Assert.ThrowsAsync<TimeoutException>(() => ac.OpenRead("/file", token: token));
					}
					else {
						await Assert.ThrowsAsync<FtpProxyException>(() => ac.OpenRead("/file", token: token));
					}
					Assert.Equal("257", (await ac.Execute("PWD", token)).Code);
				}
				else {
					var sc = (FtpClient)client;
					sc.Connect();
					Assert.Throws<FtpProxyException>(() => sc.OpenRead("/file"));
					Assert.Equal("257", sc.Execute("PWD").Code);
				}
				await server;
			}
			finally {
				await StopPeer(listener, deadline, server);
			}
		}

		private static async Task Serve(TcpListener listener, bool socks4a, CancellationToken token, bool rejectData = false, bool stall = false) {
			using var control = new NetworkStream(await listener.AcceptSocketAsync(token), true);
			await CheckRequest(control, ControlPort, socks4a, token);
			// A single write can carry both the proxy reply and the FTP greeting.
			await control.WriteAsync(Reply.Concat(Encoding.ASCII.GetBytes("220 Ready\r\n")).ToArray(), token);
			using var reader = new StreamReader(control, Encoding.ASCII);
			using var writer = new StreamWriter(control, Encoding.ASCII) { NewLine = "\r\n", AutoFlush = true };
			NetworkStream? data = null;
			int offset = 0;
			try {
				while (await reader.ReadLineAsync(token) is string command) {
					var op = command.Split(' ')[0];
					switch (op) {
						case "EPSV":
							await writer.WriteLineAsync("229 Entering Extended Passive Mode (|||12345|)");
							data = new NetworkStream(await listener.AcceptSocketAsync(token), true);
							await CheckRequest(data, 12345, socks4a, token);
							if (rejectData) {
								if (!stall) {
									await data.WriteAsync(new byte[] { 0, 91, 0, 0, 0, 0, 0, 0 }, token);
								}
								Assert.Equal(0, await data.ReadAsync(new byte[1], token));
								Assert.Equal("PWD", await reader.ReadLineAsync(token)); // No RETR after rejection.
								await writer.WriteLineAsync("257 \"/\"");
								return;
							}
							await data.WriteAsync(Reply.AsMemory(0, 1), token);
							await Task.Delay(20, token);
							await data.WriteAsync(Reply.AsMemory(1), token);
							break;
						case "REST":
							offset = int.Parse(command.Substring(5));
							await writer.WriteLineAsync("350 Restarting");
							break;
						case "RETR":
						case "LIST":
						case "NLST":
						case "TEXT":
							Assert.NotNull(data);
							await writer.WriteLineAsync("150 Opening");
							var payload = op switch {
								"RETR" => Body[offset..],
								"LIST" => "-rw-r--r-- 1 user user 16 Jan 10 2026 file\r\n",
								_ => "file\r\n"
							};
							await data.WriteAsync(Encoding.ASCII.GetBytes(payload), token);
							data.Dispose();
							data = null;
							await writer.WriteLineAsync("226 Complete");
							if (offset > 0) {
								return; // The ranged download is the last operation.
							}
							break;
						default:
							await writer.WriteLineAsync(op switch {
								"USER" => "331 Password",
								"PASS" => "230 Logged in",
								"SYST" => "215 UNIX Type: L8",
								"PWD" => "257 \"/\"",
								"FEAT" => "211-Features\r\n SIZE\r\n211 End",
								"SIZE" => "213 16",
								_ => "200 OK"
							});
							break;
					}
				}
			}
			finally {
				data?.Dispose();
			}
		}

		[Theory]
		[InlineData(false, 0, 90, 7)]
		[InlineData(true, 0, 90, 7)]
		[InlineData(false, 4, 90, 8)]
		[InlineData(true, 4, 90, 8)]
		[InlineData(false, 0, 91, 8)]
		[InlineData(true, 0, 91, 8)]
		public async Task InvalidReplyClosesConnection(bool asyncClient, byte version, byte status, int length) {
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
				socket.Shutdown(SocketShutdown.Send);
				Assert.Equal(0, await stream.ReadAsync(new byte[1], token));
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

		[Fact]
		public async Task CancellationDuringPartialReplyClosesConnection() {
			using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(10));
			using var cancel = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token);
			var listener = new TcpListener(IPAddress.Loopback, 0);
			listener.Start();
			using var client = (AsyncFtpClient)CreateClient(listener, true, false);
			var connect = client.Connect(cancel.Token);
			try {
				using var socket = await listener.AcceptSocketAsync(deadline.Token);
				using var stream = new NetworkStream(socket);
				await CheckRequest(stream, ControlPort, false, deadline.Token);
				await stream.WriteAsync(Reply.AsMemory(0, 3), deadline.Token);
				cancel.CancelAfter(50);
				await Assert.ThrowsAnyAsync<OperationCanceledException>(() => connect);
				Assert.False(deadline.IsCancellationRequested);
				try {
					Assert.Equal(0, await stream.ReadAsync(new byte[1], deadline.Token));
				}
				catch (IOException ex) when (ex.InnerException is SocketException { SocketErrorCode: SocketError.ConnectionReset }) {
					// Cancelling before all three bytes arrive can reset the socket instead of sending FIN.
				}
			}
			finally {
				await StopPeer(listener, cancel, connect);
			}
		}
	}
}
