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
			var buffer = CreateRequest();
			_socketStream.Write(buffer, 0, buffer.Length);

			var receivedBytes = _socketStream.Read(buffer, 0, 2);
			if (receivedBytes != 2) {
				_socketStream.Close();
				throw new FtpProxyException($"Negotiation Response had an invalid length of {receivedBytes}");
			}
			if (buffer[1] != 90) {
				_socketStream.Close();
				if (buffer[1] == 91) {
					throw new FtpProxyException("Request rejected or failed");
				}
				if (buffer[1] == 92) {
					throw new FtpProxyException("Request rejected becuase SOCKS server cannot connect to identd on the client");
				}
				if (buffer[1] == 93) {
					throw new FtpProxyException("Request rejected because the client program and identd report different user-ids");
				}
				throw new FtpProxyException($"Unknown error with code {buffer[1]}");
			}
		}

		public async Task ConnectAsync(CancellationToken cancellationToken) {
			var buffer = CreateRequest();
			await _socketStream.WriteAsync(buffer, 0, buffer.Length, cancellationToken);

			var receivedBytes = await _socketStream.ReadAsync(buffer, 0, 2, cancellationToken);
			if (receivedBytes != 2) {
				_socketStream.Close();
				throw new FtpProxyException($"Negotiation Response had an invalid length of {receivedBytes}");
			}
			if (buffer[1] != 90) {
				_socketStream.Close();
				if (buffer[1] == 91) {
					throw new FtpProxyException("Request rejected or failed");
				}
				if (buffer[1] == 92) {
					throw new FtpProxyException("Request rejected becuase SOCKS server cannot connect to identd on the client");
				}
				if (buffer[1] == 93) {
					throw new FtpProxyException("Request rejected because the client program and identd report different user-ids");
				}
				throw new FtpProxyException($"Unknown error with code {buffer[1]}");
			}
		}

	}
}