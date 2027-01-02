using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using FluentFTP.Client.BaseClient;
using FluentFTP.Exceptions;
using Xunit;

namespace FluentFTP.Tests.Unit {
	// A passive proxy download, with the commands recorded in wire order.
	internal sealed class LoopbackDownload {
		public readonly byte[] Payload = Encoding.ASCII.GetBytes("0123456789abcdef");
		public readonly List<string> Commands = new List<string>();
		public long SavedBytes { get; private set; }
		public bool RejectRestart { get; set; }
		public bool EstimatedSize { get; set; }

		private sealed class EstimatedSizeServer : FluentFTP.Servers.FtpBaseServer {
			public override bool AlwaysReadToEnd(string remotePath) => true;
		}
		public int ResetAfter { get; set; }
		public bool ChangeTypeDuringTransfer { get; set; }
		private readonly TaskCompletionSource m_saved = new(TaskCreationOptions.RunContinuationsAsynchronously);

		private sealed class Sink : MemoryStream {
			private readonly LoopbackDownload m_server;
			public Sink(LoopbackDownload server) => m_server = server;
			public override void Write(byte[] buffer, int offset, int count) {
				base.Write(buffer, offset, count);
				if (Length >= m_server.ResetAfter) m_server.m_saved.TrySetResult();
			}
		}

		public int? Size { get; set; }

		public async Task<byte[]?> Run(bool asynchronous, long restart, long stop = 0, bool progress = false) {
			using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
			var token = timeout.Token;
			using var listener = Listen();
			var port = Port(listener);
			var server = Task.Run(() => Serve(listener, token), token);
			using var client = CreateClient(asynchronous, port);
			client.Config.DataConnectionType = FtpDataConnectionType.EPSV;
			client.Config.DisconnectWithQuit = false;
			client.Config.ReadTimeout = 3000;
			if (ChangeTypeDuringTransfer) {
				client.Config.Noop = true;
				client.Config.NoopInterval = 1000;
				client.Config.NoopActiveCommands = new List<string> { "TYPE A" };
			}
			using var sink = new Sink(this);
			bool ok = false;
			if (client is AsyncFtpClient ac) {
				await ac.Connect(token);
				if (EstimatedSize) client.ServerHandler = new EstimatedSizeServer();
				if (RejectRestart) {
					var error = await Assert.ThrowsAsync<FtpCommandException>(() => ac.OpenRead("/file", FtpDataType.Binary, restart, -1, token));
					Assert.Equal("501", error.CompletionCode);
					Assert.Equal("257", (await ac.Execute("PWD", token)).Code);
				}
				else {
					ok = await ac.DownloadStream(sink, "/file", restart, progress ? new Progress<FtpProgress>() : null, token, stop);
				}
				await ac.Disconnect(token);
			}
			else {
				var sync = (FtpClient)client;
				sync.Connect();
				if (EstimatedSize) client.ServerHandler = new EstimatedSizeServer();
				if (RejectRestart) {
					var error = Assert.Throws<FtpCommandException>(() => sync.OpenRead("/file", FtpDataType.Binary, restart, -1));
					Assert.Equal("501", error.CompletionCode);
					Assert.Equal("257", sync.Execute("PWD").Code);
				}
				else {
					ok = sync.DownloadStream(sink, "/file", restart, progress ? _ => { } : null, stop);
				}
				sync.Disconnect();
			}
			await server.WaitAsync(token);
			SavedBytes = sink.Length;
			return ok ? sink.ToArray() : null;
		}

		public async Task<long> UploadPosition(bool asynchronous, bool append) {
			using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
			var token = timeout.Token;
			using var listener = Listen();
			var server = Task.Run(() => Serve(listener, token), token);
			using var client = CreateClient(asynchronous, Port(listener));
			client.Config.DataConnectionType = FtpDataConnectionType.EPSV;
			client.Config.DisconnectWithQuit = false;
			long position;
			if (client is AsyncFtpClient ac) {
				await ac.Connect(token);
				await using (var stream = append ? await ac.OpenAppend("/file", FtpDataType.Binary, -1, token)
					: await ac.OpenWrite("/file", FtpDataType.Binary, -1, token)) {
					position = stream.Position;
				}
				Assert.Equal("226", (await ac.GetReply(token)).Code);
				await ac.Disconnect(token);
			}
			else {
				var sync = (FtpClient)client;
				sync.Connect();
				using (var stream = append ? sync.OpenAppend("/file", FtpDataType.Binary, -1)
					: sync.OpenWrite("/file", FtpDataType.Binary, -1)) {
					position = stream.Position;
				}
				Assert.Equal("226", sync.GetReply().Code);
				sync.Disconnect();
			}
			await server.WaitAsync(token);
			return position;
		}

		private static BaseFtpClient CreateClient(bool asynchronous, int port) {
			var profile = new FtpProxyProfile {
				FtpHost = "127.0.0.1", FtpPort = 21, FtpCredentials = new NetworkCredential("user", "pass"),
				ProxyHost = "127.0.0.1", ProxyPort = port
			};
			return asynchronous ? new Proxy.AsyncProxy.AsyncFtpClientHttp11Proxy(profile) : new Proxy.SyncProxy.FtpClientHttp11Proxy(profile);
		}

		private static async Task AcceptTunnel(Stream stream, CancellationToken token) {
			using var reader = new StreamReader(stream, Encoding.ASCII, leaveOpen: true);
			while (await reader.ReadLineAsync().WaitAsync(token) is { Length: > 0 }) { }
			await stream.WriteAsync(Encoding.ASCII.GetBytes("HTTP/1.1 200 OK\r\n\r\n"), token);
		}

		private async Task Serve(Socket listener, CancellationToken token) {
			using var control = new NetworkStream(await listener.AcceptAsync(token), ownsSocket: true);
			await AcceptTunnel(control, token);
			using var reader = new StreamReader(control, Encoding.ASCII);
			using var writer = new StreamWriter(control, Encoding.ASCII) { NewLine = "\r\n", AutoFlush = true };
			await writer.WriteLineAsync("220 Ready");
			int offset = 0;
			bool ascii = false;
			NetworkStream? data = null;
			try {
				while (await reader.ReadLineAsync().WaitAsync(token) is string command) {
					Commands.Add(command);
					switch (command.Split(' ')[0]) {
						case "USER": await writer.WriteLineAsync("331 Password"); break;
						case "PASS": await writer.WriteLineAsync("230 Logged in"); break;
						case "SYST": await writer.WriteLineAsync("215 UNIX Type: L8"); break;
						case "PWD": await writer.WriteLineAsync("257 \"/\""); break;
						case "FEAT": await writer.WriteLineAsync("211-Features\r\n SIZE\r\n211 End"); break;
						case "TYPE":
							ascii = command == "TYPE A";
							await writer.WriteLineAsync("200 OK");
							break;
						case "SIZE": await writer.WriteLineAsync(ascii ? "213 4" : Size.HasValue ? $"213 {Size}" : "550 No size"); break;
						case "EPSV":
							await writer.WriteLineAsync("229 Entering Extended Passive Mode (|||12345|)");
							data = new NetworkStream(await listener.AcceptAsync(token), ownsSocket: true);
							await AcceptTunnel(data, token);
							break;
						case "REST":
							if (RejectRestart) {
								await writer.WriteLineAsync("501 No restart");
								Assert.Equal(0, await data!.ReadAsync(new byte[1], token).AsTask().WaitAsync(TimeSpan.FromSeconds(2)));
								break;
							}
							offset = int.Parse(command.Substring(5));
							await writer.WriteLineAsync("350 Restarting");
							break;
						case "STOR":
						case "APPE":
							await writer.WriteLineAsync("150 Opening data connection");
							await data!.CopyToAsync(Stream.Null, token);
							data.Dispose();
							await writer.WriteLineAsync("226 Complete");
							break;
						case "RETR":
							await writer.WriteLineAsync("150 Opening data connection");
							if (ResetAfter > 0) {
								await data!.WriteAsync(Payload.AsMemory(0, ResetAfter), token);
								await m_saved.Task.WaitAsync(token);
								if (ChangeTypeDuringTransfer) {
									Assert.Equal("TYPE A", await reader.ReadLineAsync().WaitAsync(token));
									ascii = true;
									await writer.WriteLineAsync("200 OK");
								}
								data.Socket.Close(0);
								ResetAfter = 0;
							}
							else {
								await data!.WriteAsync(Payload.AsMemory(offset), token);
							}
							data.Dispose();
							await writer.WriteLineAsync("226 Complete");
							break;
						default: await writer.WriteLineAsync("200 OK"); break;
					}
				}
			}
			finally {
				data?.Dispose();
			}
		}

		private static Socket Listen() {
			var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
			listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
			listener.Listen(1);
			return listener;
		}

		private static int Port(Socket listener) => ((IPEndPoint)listener.LocalEndPoint!).Port;
	}
}
