using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FluentFTP.Client.BaseClient;
using Xunit;

namespace FluentFTP.Tests.Unit {
	internal static class LoopbackTransfer {
		internal static readonly byte[] Payload = Encoding.ASCII.GetBytes("0123456789abcdef");
		private static readonly X509Certificate2 ServerCertificate = CreateServerCertificate();

		internal static X509Certificate2 CreateServerCertificate() {
			using var key = RSA.Create(2048);
			var req = new CertificateRequest("CN=localhost", key, HashAlgorithmName.SHA256, RSASignaturePadding.Pkcs1);
			using var cert = req.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
			return new X509Certificate2(cert.Export(X509ContentType.Pfx));
		}

		internal static async Task<byte[]?> DownloadBytes(BaseFtpClient client, CancellationToken token, UploadProgress? progress = null, long stopPosition = 0) {
			if (client is AsyncFtpClient ac) {
				return await ac.DownloadBytes("/file", 0, progress: progress, token: token, stopPosition: stopPosition);
			}
			return ((FtpClient)client).DownloadBytes(out byte[] bytes, "/file", progress: progress != null ? progress.Report : null, stopPosition: stopPosition) ? bytes : null;
		}

		internal sealed class TestOptions {
			public string Replies { get; set; } = "";
			public bool ReplyToProbe { get; set; } = true;
			public string KeepaliveCommand { get; set; } = "NOOP";
			public int Keepalives { get; set; }
			public bool Active { get; set; }
			public bool UseTls { get; set; }
			public bool DataTls { get; set; }
			public bool UseNoopAsyncSubclass { get; set; }
			public bool SlowSetup { get; set; }
			public bool ExpectReconnect { get; set; }
			public bool FxpProgress { get; set; }
			public bool StaleDataCheck { get; set; }
			public int? ReadTimeoutMs { get; set; }
			public int? DataConnectTimeoutMs { get; set; }
			public int? DataReadTimeoutMs { get; set; }
			public bool AdvertiseSize { get; set; }
			public int? SizeResponse { get; set; }
			public string MissingSizeResponse { get; set; } = "550 No size";
			public string? AsciiSizeResponse { get; set; }
			public byte[]? ExpectedUpload { get; set; }
			public bool KeepaliveBeforeActiveConnect { get; set; }
			public bool NeverConnectActive { get; set; }
			public bool FailDataHandshake { get; set; }
			public bool CloseAfterTransfer { get; set; }
			public bool CloseOnlyFirstTransfer { get; set; }
			public bool CloseOnNoop { get; set; }
			public int ResetOnSizeQuery { get; set; }
			public Action? OnSize { get; set; }
			public Func<string, CancellationToken, Task<string>>? OnType { get; set; }
			public bool IdleKeepalives { get; set; }
			public (string Command, bool Ascii) Transfer { get; set; }
			public Func<long, StreamWriter, Task>? OnRest { get; set; }
			public Func<string, NetworkStream, Socket, CancellationToken, Task>? OnUploadData { get; set; }
			public Func<NetworkStream, Socket, StreamReader, StreamWriter, CancellationToken, Task>? OnDownloadData { get; set; }
			public Func<StreamWriter, StreamReader, CancellationToken, Task>? OnAfterData { get; set; }
			public Func<StreamWriter, CancellationToken, Task>? OnNoop { get; set; }
		}

		private static BaseFtpClient CreateClient(bool asynchronous, TestOptions options, int port) {
			if (options.SlowSetup) {
				return asynchronous ? new SlowSetupAsyncClient(port) : new SlowSetupClient(port);
			}
			if (options.UseNoopAsyncSubclass) {
				return new NoopAsyncFtpClient("127.0.0.1", "user", "pass", port);
			}
			return asynchronous
				? new AsyncFtpClient("127.0.0.1", "user", "pass", port)
				: new FtpClient("127.0.0.1", "user", "pass", port);
		}

		internal static async Task RunTest(bool asynchronous, TestOptions options, Func<BaseFtpClient, UploadProgress, CancellationToken, Task> action) {
			using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(30));
			var token = deadline.Token;
			using var listener = Listen();
			using var ready = new ManualResetEventSlim(options.Keepalives == 0);
			using BaseFtpClient client = CreateClient(asynchronous, options, Port(listener));

			client.Config.DataConnectionType = options.Active ? FtpDataConnectionType.EPRT : FtpDataConnectionType.EPSV;
			client.Config.Noop = options.IdleKeepalives || options.Keepalives != 0;
			client.Config.NoopInterval = 1000;
			client.Config.NoopActiveCommands = new List<string> { options.KeepaliveCommand };
			client.Config.NoopInactiveCommands = new List<string> { "PWD" };
			if (options.UseTls) {
				client.Config.EncryptionMode = FtpEncryptionMode.Implicit;
				client.Config.DataConnectionEncryption = options.DataTls;
				client.Config.ValidateAnyCertificate = true;
			}
			if (options.DataConnectTimeoutMs.HasValue) client.Config.DataConnectionConnectTimeout = options.DataConnectTimeoutMs.Value;
			if (options.DataReadTimeoutMs.HasValue) client.Config.DataConnectionReadTimeout = options.DataReadTimeoutMs.Value;
			client.Config.ReadTimeout = options.ReadTimeoutMs ?? (options.ExpectReconnect ? 1500 : 5000);
			client.Config.DisconnectWithQuit = false;
			client.Config.StaleDataCheck = options.StaleDataCheck;

			var server = Task.Run(async () => {
				await Serve(listener, ready, options, session: 1, token);
				if (options.ExpectReconnect) await Serve(listener, ready, options, session: 2, token);
			}, token);

			var progress = new UploadProgress(ready, token);
			if (client is AsyncFtpClient ac) await ac.Connect(token);
			else ((FtpClient)client).Connect();

			// Start the progress listener only once the primary session owns its socket.
			if (options.FxpProgress) {
				server = Task.WhenAll(server, Serve(listener, ready, options, session: 3, token));
			}

			await action(client, progress, token);

			// Every test verifies the next control command receives its own 257 reply.
			FtpReply pwd;
			if (client is AsyncFtpClient asyncClient) {
				pwd = await asyncClient.Execute("PWD", token);
				await asyncClient.Disconnect(token);
			}
			else {
				pwd = ((FtpClient)client).Execute("PWD");
				((FtpClient)client).Disconnect();
			}
			await server.WaitAsync(token);
			Assert.Equal("257", pwd.Code);
			Assert.True(client.Status.NoopDaemonCmdMode);
			Assert.Equal(0, client.Status.NoopDaemonAnyNoops);
		}

		private static async Task Serve(Socket listener, ManualResetEventSlim ready, TestOptions options, int session, CancellationToken token) {
			int keepalives = options.Keepalives;
			using var control = new NetworkStream(await listener.AcceptAsync(token), ownsSocket: true);
			using var tls = options.UseTls ? new SslStream(control) : null;
			if (tls != null) {
				await tls.AuthenticateAsServerAsync(ServerCertificate).WaitAsync(token);
			}

			Stream channel = tls ?? (Stream)control;
			using var reader = new StreamReader(channel, Encoding.ASCII);
			using var writer = new StreamWriter(channel, Encoding.ASCII) { NewLine = "\r\n", AutoFlush = true };
			using var passive = Listen();
			await writer.WriteLineAsync("220 Ready");
			int activePort = 0;
			int sizeQueries = 0;
			bool fxp = false;
			bool ascii = false;

			async Task<Socket> OpenData() {
				if (activePort == 0) return await passive.AcceptAsync(token);
				var socket = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
				await socket.ConnectAsync(IPAddress.Loopback, activePort, token);
				return socket;
			}

			async Task<string?> ReadCommand() {
				try {
					return await reader.ReadLineAsync(token);
				}
				catch (IOException ex) when (session == 1 && options.ExpectReconnect &&
					ex.InnerException is SocketException { SocketErrorCode: SocketError.ConnectionReset }) {
					// Cancelling a pending read can reset the old control connection instead of sending EOF.
					return null;
				}
			}

			while (await ReadCommand() is string command) {
				var verb = command.Split(' ')[0];
				switch (verb) {
					case "USER": await writer.WriteLineAsync("331 Password"); break;
					case "PASS": await writer.WriteLineAsync("230 Logged in"); break;
					case "SYST": await writer.WriteLineAsync("215 UNIX Type: L8"); break;
					case "PWD": await writer.WriteLineAsync("257 \"/\""); break;
					case "FEAT":
						await writer.WriteLineAsync(options.AdvertiseSize || options.SizeResponse.HasValue ? "211-Features\r\n SIZE\r\n211 End" : "500 No features");
						break;
					case "TYPE":
						ascii = command == "TYPE A";
						await writer.WriteLineAsync(options.OnType == null ? "200 OK" : await options.OnType(command, token));
						break;
					case "SIZE":
						if (session == 1 && ++sizeQueries == options.ResetOnSizeQuery) {
							control.Socket.LingerState = new LingerOption(true, 0);
							return;
						}
						options.OnSize?.Invoke();
						await writer.WriteLineAsync(ascii && options.AsciiSizeResponse != null ? options.AsciiSizeResponse :
							options.SizeResponse.HasValue ? $"213 {options.SizeResponse.Value}" : options.MissingSizeResponse);
						break;
					case "REST":
						if (options.OnRest != null) await options.OnRest(long.Parse(command.Split(' ')[1]), writer);
						else await writer.WriteLineAsync("350 Restarting");
						break;
					case "EPRT":
						activePort = int.Parse(command.Split('|')[3]);
						await writer.WriteLineAsync("200 EPRT OK");
						break;
					case "PASV":
						fxp = true;
						await writer.WriteLineAsync("227 Entering Passive Mode (127,0,0,1,4,1)");
						break;
					case "PORT":
						fxp = true;
						await writer.WriteLineAsync("200 PORT OK");
						break;
					case "EPSV":
						await writer.WriteLineAsync($"229 Entering Extended Passive Mode (|||{Port(passive)}|)");
						break;
					case "LIST":
					case "APPE":
					case "NLST":
					case "STOR":
					case "RETR":
						options.Transfer = (verb, ascii);
						await writer.WriteLineAsync("150 Opening data connection");
						if (fxp) {
							if (options.OnAfterData != null) await options.OnAfterData(writer, reader, token);
							break;
						}
						if (options.NeverConnectActive) {
							while (await ReadCommand() is string pending) {
								Assert.Equal(options.KeepaliveCommand, pending);
								keepalives--;
							}
							Assert.True(keepalives <= 0);
							return;
						}
						if (options.KeepaliveBeforeActiveConnect) {
							Assert.Equal(options.KeepaliveCommand, await reader.ReadLineAsync().WaitAsync(token));
							keepalives--;
						}
						using (var socket = await OpenData())
						using (var data = new NetworkStream(socket)) {
							if (options.FailDataHandshake) {
								var record = new byte[1];
								await data.ReadExactlyAsync(record, token);
								Assert.Equal(22, record[0]);
								socket.LingerState = new LingerOption(true, 0);
								socket.Close(0);
								Assert.Null(await ReadCommand());
								return;
							}
							bool upload = verb is "STOR" or "APPE";
							if (upload && options.OnUploadData != null) {
								await options.OnUploadData(command, data, socket, token);
							}
							else if (options.OnDownloadData != null) {
								await options.OnDownloadData(data, socket, reader, writer, token);
								ready.Set();
							}
							else {
								for (int i = 0; i < keepalives; i++) {
									Assert.Equal(options.KeepaliveCommand, await reader.ReadLineAsync().WaitAsync(token));
								}
								ready.Set();
								if (verb is "STOR" or "APPE") {
									using var received = new MemoryStream();
									await data.CopyToAsync(received, token);
									Assert.Equal(options.ExpectedUpload ?? Payload, received.ToArray());
								}
								else if (verb is "LIST" or "NLST") {
									var entry = verb == "LIST" ? "-rw-r--r-- 1 user user 16 Jan 10 2026 file" : "file";
									await data.WriteAsync(Encoding.ASCII.GetBytes(entry + "\r\n"), token);
								}
								else {
									await data.WriteAsync(Payload, token);
								}
							}
						}
						if (options.CloseAfterTransfer && (!options.CloseOnlyFirstTransfer || session == 1)) return;
						if (options.OnAfterData != null) await options.OnAfterData(writer, reader, token);
						else if (options.Replies.Length > 0) await writer.WriteLineAsync(options.Replies);
						break;
					case "NOOP":
						if (options.OnNoop != null) await options.OnNoop(writer, token);
						else if (options.ReplyToProbe) await writer.WriteLineAsync(options.Replies.Contains("200 NOOP") ? "200 NOOP OK" : "200 OK");
						if (options.CloseOnNoop) return;
						break;
					default:
						await writer.WriteLineAsync("200 OK");
						break;
				}
			}
		}

		private static Socket Listen() {
			var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
			listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
			listener.Listen(1);
			return listener;
		}

		private static int Port(Socket listener) => ((IPEndPoint)listener.LocalEndPoint!).Port;

		// Progress<T> dispatches asynchronously. Hold the final chunk until the server sees the keepalive.
		internal sealed class UploadProgress : IProgress<FtpProgress> {
			private readonly ManualResetEventSlim m_ready;
			private readonly CancellationToken m_token;
			public UploadProgress(ManualResetEventSlim ready, CancellationToken token) {
				m_ready = ready;
				m_token = token;
			}
			public List<FtpProgress> Reports { get; } = new();
			public void Report(FtpProgress value) {
				Reports.Add(value);
				m_ready.Wait(m_token);
			}
		}

		// Leave time for an idle command after reconnect or while opening the data socket.
		private sealed class SlowSetupClient : FtpClient {
			public SlowSetupClient(int port) : base("127.0.0.1", "user", "pass", port) { }

			public override void Connect(bool reConnect) {
				base.Connect(reConnect);
				if (reConnect) Thread.Sleep(1750);
			}

			protected override void Connect(FtpSocketStream stream, string host, int port, FtpIpVersion ipVersions) {
				base.Connect(stream, host, port, ipVersions);
				Thread.Sleep(1750);
			}
		}

		private sealed class SlowSetupAsyncClient : AsyncFtpClient {
			public SlowSetupAsyncClient(int port) : base("127.0.0.1", "user", "pass", port) { }

			public override async Task Connect(bool reConnect, CancellationToken token = default) {
				await base.Connect(reConnect, token);
				if (reConnect) await Task.Delay(1750, token);
			}

			protected override async Task ConnectAsync(FtpSocketStream stream, string host, int port, FtpIpVersion ipVersions, CancellationToken token) {
				await base.ConnectAsync(stream, host, port, ipVersions, token);
				await Task.Delay(1750, token);
			}
		}

		internal sealed class NoopAsyncFtpClient : AsyncFtpClient {
			public NoopAsyncFtpClient(string host, string user, string pass, int port) : base(host, user, pass, port) { }
			public Task<bool> SendNoopAsync(CancellationToken token) => Noop(true, token);
		}
	}
}
