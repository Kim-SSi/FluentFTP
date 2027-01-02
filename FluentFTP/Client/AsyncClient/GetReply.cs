using System;
using System.Threading;
using System.Threading.Tasks;
using System.Diagnostics;
using FluentFTP.Client.Modules;

namespace FluentFTP {
	public partial class AsyncFtpClient {

		/// <summary>
		/// Retrieves a reply from the server.
		/// </summary>
		/// <param name="token">The token that can be used to cancel the entire process.</param>
		/// <returns>FtpReply representing the response from the server</returns>
		public async Task<FtpReply> GetReply(CancellationToken token = default(CancellationToken)) {
			// A caller using OpenRead/OpenWrite and disposing the returned
			// Stream still owns its final reply and any active keepalives.
			if (PendingDataReply && IsConnected) {
				return await GetTransferReplyAsync(null, token);
			}
			return await ((IInternalFtpClient)this).GetReplyInternal(token, null, false, 0);
		}
	}
}