using FluentFTP.Exceptions;
using FluentFTP.Proxy.Enums;
using System;
using System.Net;
using System.Net.Sockets;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace FluentFTP.Proxy.Socks {
	internal sealed class Socks4Proxy {
		private const int ReplyLength = 8;
		private readonly string _destinationHost;
		private readonly int _destinationPort;
		private readonly FtpSocketStream _socketStream;
		private readonly bool _useHostName;

		public Socks4Proxy(string destinationHost, int destinationPort, FtpSocketStream socketStream, bool useHostName = false) {
			_destinationHost = destinationHost;
			_destinationPort = destinationPort;
			_socketStream = socketStream;
			_useHostName = useHostName;
		}

		private byte[] CreateRequest() {
			// CONNECT with an empty USERID. SOCKS4a adds a null-terminated host after the USERID.
			var host = _useHostName ? Encoding.ASCII.GetBytes(_destinationHost) : null;
			var request = new byte[host == null ? 9 : 10 + host.Length];
			request[0] = (byte)SocksVersion.V4;
			request[1] = 1;
			request[2] = checked((byte)(_destinationPort >> 8));
			request[3] = (byte)(_destinationPort & 0xff);

			if (host != null) {
				request[7] = 1; // 0.0.0.1 signals proxy-side resolution
				host.CopyTo(request, 9);
			}
			else {
				if (!IPAddress.TryParse(_destinationHost, out var address) || address.AddressFamily != AddressFamily.InterNetwork) {
					throw new ArgumentException($"SOCKS4 requires an IPv4 address for {_destinationHost}.");
				}
				address.GetAddressBytes().CopyTo(request, 4);
			}
			return request;
		}

		public void Connect() {
			try {
				var buffer = CreateRequest();
				_socketStream.Write(buffer, 0, buffer.Length);

				// Read only the CONNECT reply. The FTP greeting may already be queued behind it.
				int offset = 0;
				while (offset < ReplyLength) {
					int count = _socketStream.Read(buffer, offset, ReplyLength - offset);
					if (count == 0) {
						throw new FtpProxyException($"Incomplete SOCKS4 reply ({offset} of {ReplyLength} bytes)");
					}
					offset += count;
				}
				ValidateReply(buffer);
			}
			catch {
				_socketStream.Close();
				throw;
			}
		}

		public async Task ConnectAsync(CancellationToken cancellationToken) {
			// A failed proxy read must not run FTP transfer cleanup on a cloned client.
			var disposeOnError = _socketStream.DisposeOnError;
			if (_socketStream is FtpDataStream) {
				_socketStream.DisposeOnError = false;
			}
			try {
				var buffer = CreateRequest();
				await _socketStream.WriteAsync(buffer, 0, buffer.Length, cancellationToken);

				int offset = 0;
				while (offset < ReplyLength) {
					int count = await _socketStream.ReadAsync(buffer, offset, ReplyLength - offset, cancellationToken);
					if (count == 0) {
						throw new FtpProxyException($"Incomplete SOCKS4 reply ({offset} of {ReplyLength} bytes)");
					}
					offset += count;
				}
				ValidateReply(buffer);
			}
			catch {
				// No FTP transfer has started. Close only the socket, even for a cloned client.
				await _socketStream.DisposeAsync();
				throw;
			}
			finally {
				_socketStream.DisposeOnError = disposeOnError;
			}
		}

		private void ValidateReply(byte[] reply) {
			if (reply[0] != 0) {
				throw new FtpProxyException($"Invalid SOCKS4 reply version {reply[0]}");
			}

			switch (reply[1]) {
				case 90:
					// Negotiation reads and writes are not part of the FTP transfer.
					if (_socketStream is FtpDataStream data) {
						data.SetPosition(0);
					}
					break;
				case 91:
					throw new FtpProxyException("Request rejected or failed");
				case 92:
					throw new FtpProxyException("Request rejected because SOCKS server cannot connect to identd on the client");
				case 93:
					throw new FtpProxyException("Request rejected because the client program and identd report different user-ids");
				default:
					throw new FtpProxyException($"Unknown error with code {reply[1]}");
			}
		}
	}
}
