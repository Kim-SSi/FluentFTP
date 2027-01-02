using System.Threading.Tasks;
using System.Threading;

namespace FluentFTP {
	public partial class FtpClient {

		/// <summary>
		/// Retrieves a reply from the server.
		/// </summary>
		/// <returns>FtpReply representing the response from the server</returns>
		public FtpReply GetReply() {
			// A caller using OpenRead/OpenWrite and disposing the returned
			// Stream still owns its final reply and any active keepalives.
			if (PendingDataReply && IsConnected) {
				return GetTransferReply(null);
			}
			return ((IInternalFtpClient)this).GetReplyInternal(null, false, 0);
		}
	}
}