using System;
using System.IO;
using System.Net.Sockets;
using FluentFTP.Client.Modules;
using FluentFTP.Helpers;

namespace FluentFTP.Exceptions {
	/// <summary>
	/// Extension methods related to FTP tasks
	/// </summary>
	public static class IOExceptions {

		// NetworkStream can wrap a receive timeout in an IOException.
		internal static bool IsSocketTimeout(this Exception ex) {
			return ex is TimeoutException ||
				(ex is IOException && ex.InnerException is SocketException socket && socket.SocketErrorCode == SocketError.TimedOut);
		}

		/// <summary>
		/// Check if operation can resume after <see cref="IOException"/>.
		/// </summary>
		/// <param name="exception">Received exception.</param>
		/// <returns>Result of checking.</returns>
		public static bool IsResumeAllowed(this IOException exception) {
			// resume if server disconnects midway (fixes #39 and #410)
			if (exception.InnerException != null || exception.Message.ContainsAnyCI(ServerStringModule.unexpectedEOF)) {
				if (exception.InnerException is SocketException socketException) {
#if NETSTANDARD || NET5_0_OR_GREATER
					return (int)socketException.SocketErrorCode == 10054;
#else
					return socketException.ErrorCode == 10054;
#endif
				}

				return true;
			}

			return false;
		}


	}
}