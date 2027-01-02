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
	public partial class AsyncFtpClient {

		/// <summary>
		/// Opens a data stream.
		/// </summary>
		/// <param name='command'>The command to execute that requires a data stream</param>
		/// <param name="restart">Restart location in bytes for file transfer</param>
		/// <param name="token">The token that can be used to cancel the entire process</param>
		/// <returns>The data stream.</returns>
		protected async Task<FtpDataStream> OpenDataStreamAsync(string command, long restart, CancellationToken token = default(CancellationToken)) {
			var type = Config.DataConnectionType;
			FtpDataStream stream = null;

			LogFunction(nameof(OpenDataStreamAsync), new object[] { command, restart });

			// A custom range size lookup can open its own listing stream.
			var wasOpeningDataStream = OpeningDataStream;
			OpeningDataStream = true;
			try {
				if (!IsConnected) {
					if (Config.SelfConnectMode == FtpSelfConnectMode.Never ||
						(Status.ConnectCount == 0 && Config.SelfConnectMode == FtpSelfConnectMode.OnConnectionLost)) {
						throw new FtpException("A " + (Status.ConnectCount == 0 ? "C" : "Rec") + "onnect needed but forbidden by the client config (\"SelfConnectMode\")");
					}
					await Connect(true, token);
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
						stream = await OpenPassiveDataStreamAsync(type, command, restart, token);
						break;

					case FtpDataConnectionType.AutoActive:
					case FtpDataConnectionType.EPRT:
					case FtpDataConnectionType.PORT:
						stream = await OpenActiveDataStreamAsync(type, command, restart, token);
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

		private async Task RestartDataStreamAsync(FtpDataStream stream, long restart, CancellationToken token) {
			try {
				// #887: keep raw EOF handling, but an estimate cannot bound a download.
				if (IsProxy() && !(m_proxyRestartRequired && ServerHandler?.AlwaysReadToEnd(LastStreamPath) == true)) {
					var type = Status.CurrentDataType;
					var length = type == FtpDataType.ASCII && Status.FileSizeASCIINotSupported
						? -1 : await GetFileSize(LastStreamPath, -1, token);
					if (Status.CurrentDataType != type) {
						await SetDataTypeAsync(type, token);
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

				var reply = await Execute("REST " + restart, token);
				if (!reply.Success) {
					throw new FtpCommandException(reply);
				}
			}
			catch {
				// No transfer started. Release the passive socket or active listener without reading a reply.
				await stream.DisposeAsync();
				throw;
			}
		}
	}
}
