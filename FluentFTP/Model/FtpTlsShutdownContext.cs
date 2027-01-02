using System.Net.Sockets;
using System.Security.Authentication;

namespace FluentFTP {
	/// <summary>
	/// Details of an upload data connection captured before TLS shutdown.
	/// </summary>
	public sealed class FtpTlsShutdownContext {
		internal FtpTlsShutdownContext(FtpSocketStream stream, Socket socket, SslProtocols protocol) {
			Socket = socket;
			SslProtocol = protocol;
			ReadTimeout = stream.ReadTimeout;
			Command = (stream as FtpDataStream)?.CommandStatus.Command;
			ConnectionState = stream.ConnectionState;
		}

		/// <summary>
		/// The underlying TCP socket. FluentFTP owns it and closes it after the callback returns.
		/// Only use it during the callback. Do not dispose it or send application data.
		/// </summary>
		public Socket Socket { get; }

		/// <summary>The negotiated TLS protocol.</summary>
		public SslProtocols SslProtocol { get; }

		/// <summary>The stream's read timeout in milliseconds. The callback must bound its own waits.</summary>
		public int ReadTimeout { get; }

		/// <summary>The STOR or APPE command that opened the upload data connection.</summary>
		public string Command { get; }

		/// <summary>The connection state before disposal, including pending disconnects.</summary>
		public FtpConnectionState ConnectionState { get; }
	}
}
