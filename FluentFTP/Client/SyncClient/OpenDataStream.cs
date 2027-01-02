using System;
using System.IO;
using System.Net.Sockets;
using System.Text.RegularExpressions;
using System.Linq;
using System.Net;
using FluentFTP.Exceptions;
using FluentFTP.Helpers;
using System.Threading;
using System.Threading.Tasks;

namespace FluentFTP {
	public partial class FtpClient {

		/// <summary>
		/// Opens a data stream.
		/// </summary>
		/// <param name='command'>The command to execute that requires a data stream</param>
		/// <param name="restart">Restart location in bytes for file transfer</param>
		/// <returns>The data stream.</returns>
		protected FtpDataStream OpenDataStream(string command, long restart) {
			var type = Config.DataConnectionType;
			FtpDataStream stream = null;

			LogFunction(nameof(OpenDataStream), new object[] { command, restart });

			// A custom range size lookup can open its own listing stream.
			var wasOpeningDataStream = OpeningDataStream;
			OpeningDataStream = true;
			try {
				if (!IsConnected) {
					if (Config.SelfConnectMode == FtpSelfConnectMode.Never ||
						(Status.ConnectCount == 0 && Config.SelfConnectMode == FtpSelfConnectMode.OnConnectionLost)) {
						throw new FtpException("A " + (Status.ConnectCount == 0 ? "C" : "Rec") + "onnect needed but forbidden by the client config (\"SelfConnectMode\")");
					}
					Connect(true);
				}

				// The PORT and PASV commands do not work with IPv6 so
				// if either one of those types are set change them
				// to EPSV or EPRT appropriately.
				if (m_stream.LocalEndPoint.AddressFamily == AddressFamily.InterNetworkV6) {
					switch (type) {
						case FtpDataConnectionType.PORT:
							type = FtpDataConnectionType.EPRT;
							Log(FtpTraceLevel.Info, "Changed data connection type to EPRT because we are connected with IPv6.");
							break;

						case FtpDataConnectionType.PASV:
						case FtpDataConnectionType.PASVEX:
						case FtpDataConnectionType.PASVUSE:
							type = FtpDataConnectionType.EPSV;
							Log(FtpTraceLevel.Info, "Changed data connection type to EPSV because we are connected with IPv6.");
							break;
					}
				}

				switch (type) {
					case FtpDataConnectionType.AutoPassive:
					case FtpDataConnectionType.EPSV:
					case FtpDataConnectionType.PASV:
					case FtpDataConnectionType.PASVEX:
					case FtpDataConnectionType.PASVUSE:
						stream = OpenPassiveDataStream(type, command, restart);
						break;

					case FtpDataConnectionType.AutoActive:
					case FtpDataConnectionType.EPRT:
					case FtpDataConnectionType.PORT:
						stream = OpenActiveDataStream(type, command, restart);
						break;
				}
			}
			finally {
				OpeningDataStream = wasOpeningDataStream;
			}

			if (stream == null) {
				throw new InvalidOperationException("The specified data channel type is not implemented.");
			}

			return stream;
		}

		private void RestartDataStream(FtpDataStream stream, long restart) {
			try {
				// #887: keep raw EOF handling, but an estimate cannot bound a download.
				if (IsProxy() && !(m_proxyRestartRequired && ServerHandler?.AlwaysReadToEnd(LastStreamPath) == true)) {
					var type = Status.CurrentDataType;
					var length = type == FtpDataType.ASCII && Status.FileSizeASCIINotSupported
						? -1 : GetFileSize(LastStreamPath);
					if (Status.CurrentDataType != type) {
						SetDataType(type);
					}
					if (type == FtpDataType.ASCII && Status.FileSizeASCIINotSupported) {
						length = -1;
					}
					if (length > 0) {
						stream.SetLength(length);
					}
					if (length >= 0 && restart >= length) {
						if (m_proxyRestartRequired) {
							throw new EndOfStreamException("Cannot resume a proxy download at or beyond the reported end of the file.");
						}
						return;
					}
				}

				var reply = Execute("REST " + restart);
				if (!reply.Success) {
					throw new FtpCommandException(reply);
				}
			}
			catch {
				// No transfer started. Release the passive socket or active listener without reading a reply.
				stream.Dispose();
				throw;
			}
		}
	}
}
