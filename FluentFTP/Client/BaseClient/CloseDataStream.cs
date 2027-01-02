using FluentFTP.Exceptions;

using System;
using System.Threading;
using System.Threading.Tasks;

namespace FluentFTP.Client.BaseClient {

	public partial class BaseFtpClient {

		/// <summary>
		/// Disconnects a data stream
		/// </summary>
		/// <param name="stream">The data stream to close</param>
		FtpReply IInternalFtpClient.CloseDataStreamInternal(FtpDataStream stream) {
			LogFunction("CloseDataStream");

			var reply = new FtpReply();

			if (stream == null) {
				throw new ArgumentException("The data stream parameter was null");
			}

			try {
				// Listings and low-level streams must collect the same pending
				// keepalives as high-level transfers, including during disposal.
				if (!IsConnected) {
					var pending = Status.NoopDaemonAnyNoops > 0;
					AbandonTransfer(stream);
					if (pending) {
						throw new FtpCommandException(null, "Lost the control connection before receiving the transfer reply.");
					}
				}
				else if (stream.CommandStatus.Type == FtpResponseType.PositivePreliminary) {
					reply = GetTransferReply(stream);
					if (!reply.Success) {
						throw new FtpCommandException(reply);
					}
				}
				else {
					stream.Dispose();
				}
			}
			catch (Exception ex) when (ex.IsSocketTimeout()) {
				// #1690: without queued keepalives, tolerate a missing listing reply.
				((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "Timeout on data stream close", ex, true);
			}
			finally {
				// if this is a clone of the original control connection we should Dispose() the entire client
				if (IsClone) {
					((IInternalFtpClient)this).DisconnectInternal();
					((IInternalFtpClient)this).DisposeInternal();
				}
			}

			return reply;
		}

		/// <summary>
		/// Disconnects a data stream
		/// </summary>
		/// <param name="stream">The data stream to close</param>
 		/// <param name="token">Cancellation token</param>

		async Task<FtpReply> IInternalFtpClient.CloseDataStreamInternal(FtpDataStream stream, CancellationToken token) {
			LogFunction("CloseDataStream");

			var reply = new FtpReply();

			if (stream == null) {
				throw new ArgumentException("The data stream parameter was null");
			}

			try {
				// Listings and low-level streams must collect the same pending
				// keepalives as high-level transfers, including during disposal.
				if (!IsConnected) {
					var pending = Status.NoopDaemonAnyNoops > 0;
					await AbandonTransferAsync(stream, token);
					token.ThrowIfCancellationRequested();
					if (pending) {
						throw new FtpCommandException(null, "Lost the control connection before receiving the transfer reply.");
					}
				}
				else if (stream.CommandStatus.Type == FtpResponseType.PositivePreliminary) {
					reply = await GetTransferReplyAsync(stream, token);
					if (!reply.Success) {
						throw new FtpCommandException(reply);
					}
				}
				else {
					await stream.DisposeAsync(token);
				}
			}
			catch (OperationCanceledException) {
				await AbandonTransferAsync(stream, token);
				throw;
			}
			catch (Exception ex) when (ex.IsSocketTimeout()) {
				// #1690: without queued keepalives, tolerate a missing listing reply.
				((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "Timeout on data stream close", ex, true);
			}
			finally {
				// if this is a clone of the original control connection we should Dispose() the entire client
				if (IsClone) {
					await ((IInternalFtpClient)this).DisconnectInternal(token);
					await ((IInternalFtpClient)this).DisposeInternal(token);
				}
			}

			return reply;
		}

	}
}
