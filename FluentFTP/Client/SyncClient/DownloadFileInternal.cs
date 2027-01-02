using System;
using System.Diagnostics;
using System.IO;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;

using FluentFTP.Client.Modules;
using FluentFTP.Exceptions;
using FluentFTP.Helpers;
using FluentFTP.Proxy.SyncProxy;
using FluentFTP.Streams;

namespace FluentFTP {
	public partial class FtpClient {

		/// <summary>
		/// Download a file from the server and write the data into the given stream.
		/// Reads data in chunks. Retries if server disconnects midway.
		/// </summary>
		protected virtual bool DownloadFileInternal(string localPath, string remotePath, Stream outStream, long restartPosition,
			Action<FtpProgress> progress, FtpProgress metaProgress, long knownFileSize, bool isAppend, long stopPosition) {

			Stream downStream = null;
			var disposeOutStream = false;

			string remoteDir;
			string pwdSave = string.Empty;

			var autoNav = Config.ShouldAutoNavigate(remotePath);
			var autoRestore = Config.ShouldAutoRestore(remotePath);

			if (autoNav) {
				var temp = GetAbsolutePath(remotePath);
				remoteDir = temp.GetFtpDirectoryName();
				remotePath = Path.GetFileName(remotePath);

				pwdSave = GetWorkingDirectory();
				if (pwdSave != remoteDir) {
					LogWithPrefix(FtpTraceLevel.Verbose, "AutoNavigate to: \"" + remoteDir + "\"");
					SetWorkingDirectory(remoteDir);
				}
			}

			var wasOpeningDataStream = OpeningDataStream;
			try {
				// A full binary restart needs SIZE even without progress reporting.
				bool validateRestart = restartPosition > 0 && stopPosition == 0 && Config.DownloadDataType == FtpDataType.Binary;
				bool proxyRestart = restartPosition > 0 && IsProxy();
				// Query SIZE in the requested transfer type for ranges, progress and full restarts.
				if ((stopPosition > 0 || progress != null || validateRestart) && knownFileSize <= 0) {
					// Finish any idle TYPE before checking the cached type, then protect SIZE through OpenDataStream.
					m_daemonSemaphore.Wait();
					OpeningDataStream = true;
					m_daemonSemaphore.Release();

					SetDataType(Config.DownloadDataType);
				}

				long remoteSize = 0;
				// An estimated size (e.g. on z/OS) cannot bound a range or identify EOF.
				bool alwaysReadToEnd = ServerHandler?.AlwaysReadToEnd(remotePath) == true;
				// A resume already has a length to validate even without a progress callback.
				bool needSize = stopPosition > 0 ? !alwaysReadToEnd : progress != null || validateRestart || (isAppend && knownFileSize > 0);
				bool asciiRange = stopPosition > 0 && Config.DownloadDataType == FtpDataType.ASCII;
				if (needSize && !proxyRestart && !(asciiRange && Status.FileSizeASCIINotSupported)) {
					remoteSize = knownFileSize > 0 ? knownFileSize : GetFileSize(remotePath);
					// SIZE can fall back to binary, which cannot bound an ASCII range.
					if (asciiRange && Status.FileSizeASCIINotSupported) {
						remoteSize = 0;
					}
				}

				long fileLen = remoteSize;
				// #690: honor the "stop position" if provided and if less than the file length
				if (stopPosition > 0 && (fileLen <= 0 || stopPosition < fileLen)) {
					fileLen = stopPosition;
				}

				// open the file for reading
				downStream = OpenDownloadStream(remotePath, proxyRestart ? -1 : remoteSize > 0 ? remoteSize : fileLen, restartPosition);
				if (proxyRestart && !alwaysReadToEnd) {
					// The proxy restart performed the authoritative SIZE lookup.
					remoteSize = downStream.Length > 0 ? downStream.Length : Config.DownloadDataType == FtpDataType.Binary ? knownFileSize : 0;
					fileLen = stopPosition > 0 && (remoteSize <= 0 || stopPosition < remoteSize)
						? stopPosition : remoteSize;
				}

				// Fix: workaround for SOCKS4 and SOCKS4a proxies
				if (restartPosition == 0) {
					if (this is FtpClientSocks4Proxy || this is FtpClientSocks4aProxy) {

						// first 6 bytes contains 2 bytes of unknown (to me) purpose and 4 ip address bytes
						// we need to skip them otherwise they will be downloaded to the file
						// moreover, these bytes cause "Failed to get the EPSV port" error
						downStream.Read(new byte[6], 0, 6);
					}
				}

				// A reported SIZE can be smaller than the requested range. Only the stop position caps that read.
				var readToEnd = remoteSize <= 0 || alwaysReadToEnd || Config.DownloadDataType == FtpDataType.ASCII;
				// With no progress requested, a known resume length is a minimum, not a read limit.
				long readLimit = stopPosition > 0 ? stopPosition : 0;
				// An ASCII or estimated length cannot predict the final byte count.
				long progressSize = (readLimit > 0 ? readLimit : readToEnd ? 0 : fileLen) - restartPosition;

				const int rateControlResolution = 100;
				var rateLimitBytes = Config.DownloadRateLimit != 0 ? (long)Config.DownloadRateLimit * 1024 : 0;
				var chunkSize = FileTransferModule.CalculateTransferChunkSize(this, rateLimitBytes, rateControlResolution);

				var buffer = new byte[chunkSize];
				var offset = restartPosition;
				long bytesProcessed = 0;

				var transferStarted = DateTime.Now;
				var sw = new Stopwatch();

				long lastResume = -1;
				bool reading = true;
				FtpReply confirmedReply = default;

				// Fix #554: ability to download zero-byte files
				if (Config.DownloadZeroByteFiles && outStream == null && localPath != null) {
					outStream = FtpFileStream.GetFileWriteStream(this, localPath, false, 0, knownFileSize, isAppend, restartPosition);
					disposeOutStream = true;
				}

				// Retry only when a failed read can be resumed.
				while (true) {
					try {
						((FtpDataStream)downStream).DisposeOnError = false;
						// read a chunk of bytes from the FTP stream
						long limitCheckBytes = 0;
						sw.Start();
						while (readLimit <= 0 || offset < readLimit) {
							int count = readLimit > 0 ? (int)Math.Min(buffer.Length, readLimit - offset) : buffer.Length;
							int readBytes = downStream.Read(buffer, 0, count);
							if (readBytes == 0) {
								break;
							}

							reading = false;
							// Fix #552: only create outstream when first bytes downloaded
							if (outStream == null && localPath != null) {
								outStream = FtpFileStream.GetFileWriteStream(this, localPath, false, 0, knownFileSize, isAppend, restartPosition);
								disposeOutStream = true;
							}

							// write chunk to output stream
							outStream.Write(buffer, 0, readBytes);
							offset += readBytes;
							bytesProcessed += readBytes;
							limitCheckBytes += readBytes;

							// send progress reports
							if (progress != null) {
								ReportProgress(progress, bytesProcessed > progressSize ? 0 : progressSize, offset, bytesProcessed, DateTime.Now - transferStarted, localPath, remotePath, metaProgress);
							}

							// honor the rate limit
							var swTime = sw.ElapsedMilliseconds;
							if (rateLimitBytes > 0) {
								var timeShouldTake = limitCheckBytes * 1000 / rateLimitBytes;
								if (timeShouldTake > swTime) {
									Thread.Sleep((int)(timeShouldTake - swTime));
								}
								else if (swTime > timeShouldTake + rateControlResolution) {
									limitCheckBytes = 0;
									sw.Restart();
								}
							}
							reading = true;
						}

						if (offset >= fileLen || readToEnd) {
							// Report the actual length at EOF for a short range or an estimated SIZE.
							if (progress != null && bytesProcessed > 0 && (offset < stopPosition || (readLimit == 0 && (bytesProcessed != progressSize || alwaysReadToEnd || Config.DownloadDataType == FtpDataType.ASCII)))) {
								reading = false;
								ReportProgress(progress, bytesProcessed, offset, bytesProcessed, DateTime.Now - transferStarted, localPath, remotePath, metaProgress);
							}
							break;
						}

						// zero return value (with no Exception) indicates EOS; so we should fail here and attempt to resume
						throw new EndOfStreamException($"Unexpected EOF for remote file {remotePath} [{offset}/{fileLen} bytes read]");
					}
					catch (IOException ex) {
						LogWithPrefix(FtpTraceLevel.Verbose, "IOException in DownloadFileInternal", ex);

						var reply = GetTransferReply((FtpDataStream)downStream, allowMissing: true);
						bool timeoutComplete = ex.IsSocketTimeout() && !readToEnd && fileLen > 0 && offset == fileLen;
						bool resetComplete = !ex.IsSocketTimeout() && !IsProxy() && ex.IsResumeAllowed() &&
							stopPosition == 0 && Config.DownloadDataType == FtpDataType.Binary && !alwaysReadToEnd &&
							downStream.Length > 0 && offset == downStream.Length;
						if (reading && (reply.Code is "226" or "250") && (timeoutComplete || resetComplete)) {
							// Some servers confirm completion but keep the data socket open.
							confirmedReply = reply;
							if (progress != null && bytesProcessed > 0 && bytesProcessed != progressSize) {
								ReportProgress(progress, bytesProcessed, offset, bytesProcessed, DateTime.Now - transferStarted, localPath, remotePath, metaProgress);
							}
							break;
						}
						// After a clean EOF and a positive completion, retrying an overstated SIZE can append the file twice.
						if (!reading || ex.IsSocketTimeout() || lastResume == offset || (ex is EndOfStreamException && reply.Success) ||
							(stopPosition == 0 && !readToEnd && fileLen > 0 && offset == fileLen)) {
							throw;
						}
						lastResume = offset;

						// resume if server disconnected midway, or throw if there is an exception doing that as well
						if (!ResumeDownload(remotePath, ref downStream, offset, ex)) {
							sw.Stop();
							throw;
						}
						// The file may have changed between the original SIZE and the resumed RETR.
						if (Config.DownloadDataType == FtpDataType.Binary && !alwaysReadToEnd && downStream.Length > 0) {
							remoteSize = downStream.Length;
							fileLen = stopPosition > 0 && stopPosition < remoteSize ? stopPosition : remoteSize;
							if (offset > fileLen || (offset == fileLen && !reply.Success)) throw new EndOfStreamException("Remote file changed while resuming download");
							readToEnd = false;
							progressSize = (readLimit > 0 ? readLimit : fileLen) - restartPosition;
						}
					}
					catch (TimeoutException) {
						var reply = GetTransferReply((FtpDataStream)downStream, allowMissing: true);
						if (reading && !readToEnd && (reply.Code is "226" or "250") && fileLen > 0 && offset == fileLen) {
							confirmedReply = reply;
							if (progress != null && bytesProcessed > 0 && bytesProcessed != progressSize) {
								ReportProgress(progress, bytesProcessed, offset, bytesProcessed, DateTime.Now - transferStarted, localPath, remotePath, metaProgress);
							}
							break;
						}
						throw;
					}
				}

				sw.Stop();

				long tot = bytesProcessed;
				long ems = sw.ElapsedMilliseconds;
				string bps = ems == 0 ? "?" : (tot * 1000L / ems).FileSizeToString();
				string successText = "Downloaded " + tot + " bytes, " + sw.Elapsed.ToShortString() + ", " + bps + "/s";
				if (Config.Noop) {
					successText += ", " + Status.NoopDaemonAnyNoops + " NOOPs";
				}
				LogWithPrefix(FtpTraceLevel.Verbose, successText);

				// disconnect FTP streams before exiting
				outStream?.Flush();

				// Fix #552: close the filestream if it was created in this method
				if (disposeOutStream) {
					outStream?.Dispose();
					disposeOutStream = false;
				}

				// A partial download can trigger 426 or no reply. A stop at SIZE is a full download.
				bool stoppedEarly = stopPosition > 0 && offset >= stopPosition && stopPosition != remoteSize;
				FtpReply status = confirmedReply.Code != null ? confirmedReply : GetTransferReply((FtpDataStream)downStream, allowMissing: stoppedEarly);

				// Fix #353: if server sends 550 or 5xx the transfer was received but could not be confirmed by the server
				// Fix #509: if server sends 450 or 4xx the transfer was aborted or failed midway
				if (!status.Success && !(stoppedEarly && (status.Code == "426" || (status.Code == null && !LastTransferHadAmbiguousKeepalive)))) {
					return false;
				}

				if (autoRestore) {
					if (pwdSave != GetWorkingDirectory()) {
						LogWithPrefix(FtpTraceLevel.Verbose, "AutoNavigate-restore to: \"" + pwdSave + "\"");
						SetWorkingDirectory(pwdSave);
					}
				}

				return true;
			}
			catch (Exception ex1) {
				// Fix #552: close the filestream if it was created in this method
				if (disposeOutStream) {
					try {
						outStream?.Dispose();
						disposeOutStream = false;
					}
					catch (Exception) {
					}
				}

				if (ex1 is AuthenticationException) {
					CloseFailedTransfer(downStream as FtpDataStream, throwOnFailure: true);
					throw;
				}

				// close stream before throwing error
				try {
					AbandonTransfer(downStream as FtpDataStream);
				}
				catch (Exception) {
				}

				LogWithPrefix(FtpTraceLevel.Verbose, "Error encountered downloading file");

				if (ex1 is IOException) {
					LogWithPrefix(FtpTraceLevel.Verbose, "IOException for file " + localPath, ex1);
					return false;
				}

				// Fix #1121: detect "file does not exist" exceptions and throw FtpMissingObjectException
				if (ex1.Message.ContainsAnyCI(ServerStringModule.fileNotFound)) {
					LogWithPrefix(FtpTraceLevel.Error, "File does not exist", ex1);
					throw new FtpMissingObjectException("Cannot download non-existant file: " + remotePath, ex1, remotePath, FtpObjectType.File);
				}

				// catch errors during download
				throw new FtpException("Error while downloading the file from the server. See InnerException for more info.", ex1);
			}
			finally {
				// Restore the guard even if TYPE or SIZE fails before the stream opens.
				OpeningDataStream = wasOpeningDataStream;
			}
		}

		// A high-level download must never append the start of the file when #887 suppresses REST.
		private bool m_proxyRestartRequired;

		private Stream OpenDownloadStream(string path, long length, long restart) {
			m_proxyRestartRequired = restart > 0 && IsProxy();
			try {
				// For proxy restarts, check SIZE only once, after TYPE, when issuing REST.
				if (m_proxyRestartRequired && length == 0) {
					length = -1;
				}
				if (length == 0) {
					using var setup = BeginDataStreamSetup();
					SetDataType(Config.DownloadDataType);
					return OpenReadInternal(path, Config.DownloadDataType, length, restart, false);
				}
				return OpenReadInternal(path, Config.DownloadDataType, length, restart, false);
			}
			finally {
				m_proxyRestartRequired = false;
			}
		}

		/// <summary>
		/// Setup a resume on failure of download
		/// </summary>
		protected bool ResumeDownload(string remotePath, ref Stream downStream, long offset, IOException ex) {
			try {
				// if resume possible
				if (ex.IsResumeAllowed()) {
					// dispose the old bugged out stream
					if (downStream is FtpDataStream data && !data.IsDisposed) {
						data.ConnectionState = FtpConnectionState.PendingDisconnect;
						data.Dispose();
					}
					LogWithPrefix(FtpTraceLevel.Info, "Attempting download resume from offset " + offset);

					if (IsProxy()) {
						downStream = OpenDownloadStream(remotePath, 0, offset);
					}
					else {
						using var setup = BeginDataStreamSetup();
						SetDataType(Config.DownloadDataType);
						bool authoritativeSize = Config.DownloadDataType == FtpDataType.Binary && ServerHandler?.AlwaysReadToEnd(remotePath) != true;
						long currentSize = authoritativeSize ? GetFileSize(remotePath) : -1;
						if (currentSize >= 0 && offset > 0 && offset >= currentSize) return false;
						downStream = OpenDownloadStream(remotePath, currentSize > 0 ? currentSize : -1, offset);
					}
					return true;
				}
			}
			catch (EndOfStreamException) when (offset > 0 && IsProxy()) {
				return false;
			}
			catch (Exception resumeEx) {
				throw new AggregateException("Additional error occured while trying to resume downloading the file '" + remotePath + "' from offset " + offset, new Exception[] { ex, resumeEx });
			}

			return false;
		}
	}
}
