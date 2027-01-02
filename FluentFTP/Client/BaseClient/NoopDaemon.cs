using System;
using System.Threading;
using System.Threading.Tasks;

namespace FluentFTP.Client.BaseClient {

	public partial class BaseFtpClient {

		// Disposing a raw OpenRead/OpenWrite/OpenAppend stream leaves its final
		// reply for GetReply or the next command. Neither kind of NOOP is safe
		// in between, since idle commands read replies and active ones queue more.
		internal volatile bool PendingDataReply;

		// Idle commands such as TYPE A can undo the selected transfer type during a slow data connection.
		internal volatile bool OpeningDataStream;

		// Finish an in-flight idle TYPE before checking the cache. Block new idle
		// commands through setup, but release the semaphore for FTP commands.
		internal DataStreamSetup BeginDataStreamSetup() {
			m_daemonSemaphore.Wait();
			var setup = new DataStreamSetup(this);
			m_daemonSemaphore.Release();
			return setup;
		}

		internal async Task<DataStreamSetup> BeginDataStreamSetupAsync(CancellationToken token) {
			await m_daemonSemaphore.WaitAsync(token);
			var setup = new DataStreamSetup(this);
			m_daemonSemaphore.Release();
			return setup;
		}

		internal readonly struct DataStreamSetup : IDisposable {
			private readonly BaseFtpClient m_client;
			private readonly bool m_wasOpening;

			internal DataStreamSetup(BaseFtpClient client) {
				m_client = client;
				m_wasOpening = client.OpeningDataStream;
				client.OpeningDataStream = true;
			}

			public void Dispose() {
				m_client.OpeningDataStream = m_wasOpening;
			}
		}

		// After 125/150 the final reply belongs to the data command, even
		// while the server is still connecting to an active listener.
		internal void BeginDataTransfer(FtpReply reply) {
			if (reply.Code == "125" || reply.Code == "150") {
				LastTransferHadAmbiguousKeepalive = false;
				ResetTransferState();
				Status.NoopDaemonCmdMode = false;
			}
		}

		private bool CanSendKeepalive => Status.NoopDaemonEnable && !PendingDataReply &&
			(!OpeningDataStream || !Status.NoopDaemonCmdMode) &&
			m_stream?.ConnectionState == FtpConnectionState.Connected;

		internal bool NoopIntervalElapsed => Config.NoopInterval > 0 &&
			(DateTime.UtcNow - LastCommandTimestamp).TotalMilliseconds > Config.NoopInterval;

		/// <summary>
		/// NoopDaemon for NOOP handling
		/// </summary>
		protected void NoopDaemon(CancellationToken ct) {

			((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "NoopDaemon(" + this.ClientType + ") is initialized, NoopInterval = " + Config.NoopInterval + "ms");

			Random rnd = new Random();

			do { // while(true)

				if (ct.IsCancellationRequested) {
					break;
				}

				if (CanSendKeepalive) {

					bool gotEx = false;

					if (NoopIntervalElapsed) {

						m_daemonSemaphore.Wait(ct);

						try {
							// A transfer may have completed while we waited for the semaphore.
							if (!CanSendKeepalive || !NoopIntervalElapsed) {
								continue;
							}

							// Choose and account for the command in the same mode.
							bool commandMode = Status.NoopDaemonCmdMode;
							var commands = commandMode ? Config.NoopInactiveCommands : Config.NoopActiveCommands;
							string rndCmd = commands[rnd.Next(commands.Count)];

							if (commandMode) {
								Log(FtpTraceLevel.Verbose, "Command:  " + rndCmd + " (<-NoopDaemon)");
							}
							else {
								((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "Sending " + rndCmd + " (<-NoopDaemon)");
							}

							LastCommandTimestamp = DateTime.UtcNow;

							// send the random NOOP command
							try {
								m_stream.WriteLine(m_textEncoding, rndCmd);
							}
							catch (Exception ex) {
								((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "Got exception (#1): " + ex.Message + " (NoopDaemon)");
								gotEx = true;
							}

							if (!gotEx) {
								if (!commandMode) {
									// Only active keepalive replies are left for the transfer to read.
									Status.NoopDaemonAnyNoops++;
									var verb = rndCmd.Split(' ')[0].ToUpperInvariant();
									if (verb == "TYPE") {
										// The daemon does not read the reply to an active TYPE.
										Status.CurrentDataType = FtpDataType.Unknown;
									}
									else if (verb is "SIZE" or "MDTM" || (verb == "STAT" && rndCmd.TrimEnd().Length > verb.Length)) {
										// File status queries can fail with the same 550 as a transfer.
										(m_transferReplies ??= new TransferReplies()).RegisterFileQuery();
									}
									else if (verb is not ("NOOP" or "PWD" or "XPWD" or "SYST" or "STAT" or "FEAT" or "HELP")) {
										// Other commands such as CWD can account for a 250.
										(m_transferReplies ??= new TransferReplies()).RegisterCustom();
									}
								}
								else {
									bool success = false;

									m_stream.ConnectionState = FtpConnectionState.Unknown;

									try {
										var reply = ((IInternalFtpClient)this).GetReplyInternal(rndCmd + " (<-NoopDaemon)", false, 10000, false);
										success = reply.Success;
										gotEx = reply.Code == "421";
									}
									catch (Exception ex) {
										((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "Got exception (#2): " + ex.Message + " (NoopDaemon)");
										gotEx = true;
									}
									finally {
										LastCommandTimestamp = DateTime.UtcNow;
									}

									// A rejected idle command still completed its exchange.
									if (!gotEx && m_stream != null) {
										m_stream.ConnectionState = FtpConnectionState.Connected;
									}
									if (success) {
										if (rndCmd.StartsWith("TYPE I", StringComparison.OrdinalIgnoreCase)) {
											Status.CurrentDataType = FtpDataType.Binary;
										}
										if (rndCmd.StartsWith("TYPE A", StringComparison.OrdinalIgnoreCase)) {
											Status.CurrentDataType = FtpDataType.ASCII;
										}
									}
								}
							}
						}
						catch (Exception ex) {
							((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "Got exception (#3): " + ex.Message + " (NoopDaemon)");
							gotEx = true;
						}
						finally {
							if (gotEx) {
								Status.NoopDaemonEnable = false;
								if (m_stream != null) {
									m_stream.ConnectionState = FtpConnectionState.PendingDisconnect;
								}
							}
							m_daemonSemaphore.Release();
						}
						if (gotEx) {
							((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "Indicating connection lost (NoopDaemon)");
						}
					}
				}

				Thread.Sleep(250);

			} while (true);

			((IInternalFtpClient)this).LogStatus(FtpTraceLevel.Verbose, "NoopDaemon terminated");
		}
	}
}
