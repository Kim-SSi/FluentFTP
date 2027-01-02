using System;
using System.Diagnostics;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;
using FluentFTP;

namespace Examples {
	internal static class TlsUploadShutdown {
		// Call Enable(client.Config) before connecting to a server affected by TLS 1.3 upload resets.
		// Register both because even an AsyncFtpClient stream can be disposed synchronously.
		public static void Enable(FtpConfig config) {
			config.OnTlsUploadShutdown = DrainUpload;
			config.OnTlsUploadShutdownAsync = DrainUploadAsync;
		}

		private static bool IsTls13Upload(FtpTlsShutdownContext context) {
			if (context.ConnectionState != FtpConnectionState.Connected ||
				context.SslProtocol != SslProtocols.Tls13) {
				return false;
			}

			var command = context.Command;
			return command != null && (command.StartsWith("STOR ", StringComparison.OrdinalIgnoreCase) ||
				command.StartsWith("APPE ", StringComparison.OrdinalIgnoreCase));
		}

		// The callback owns its deadline. Use 15 seconds when reads would otherwise wait indefinitely.
		private static int GetDrainTimeout(FtpTlsShutdownContext context) =>
			context.ReadTimeout > 0 ? context.ReadTimeout : 15000;

		// Closing with unread session tickets can reset TCP and discard queued writes.
		// Send FIN after close_notify, then drain until EOF with one deadline for the entire wait.
		private static void DrainUpload(FtpTlsShutdownContext context) {
			if (!IsTls13Upload(context)) {
				return;
			}

			var timeout = GetDrainTimeout(context);
			var timer = Stopwatch.StartNew();
			context.Socket.Shutdown(SocketShutdown.Send);
			var buffer = new byte[4096];
			do {
				// ReceiveTimeout applies to a single call. Zero would wait indefinitely.
				var remaining = timeout - timer.ElapsedMilliseconds;
				if (remaining <= 0) {
					throw new TimeoutException("Timed out draining the upload connection.");
				}
				context.Socket.ReceiveTimeout = (int)remaining;
			} while (context.Socket.Receive(buffer) > 0);
		}

		private static async Task DrainUploadAsync(FtpTlsShutdownContext context, CancellationToken token) {
			if (token.IsCancellationRequested || !IsTls13Upload(context)) {
				return;
			}

			using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
			timeout.CancelAfter(GetDrainTimeout(context));
			context.Socket.Shutdown(SocketShutdown.Send);
			var buffer = new byte[4096];
			while (await context.Socket.ReceiveAsync(buffer.AsMemory(), SocketFlags.None, timeout.Token).ConfigureAwait(false) > 0) {
			}
		}
	}
}
