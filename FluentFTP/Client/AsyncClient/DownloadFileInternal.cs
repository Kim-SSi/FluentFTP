using System;
using System.Diagnostics;
using System.IO;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;

using FluentFTP.Client.Modules;
using FluentFTP.Exceptions;
using FluentFTP.Helpers;
using FluentFTP.Proxy.AsyncProxy;
using FluentFTP.Streams;

namespace FluentFTP {
	public partial class AsyncFtpClient {

		/// <summary>
		/// Download a file from the server and write the data into the given stream asynchronously.
		/// Reads data in chunks. Retries if server disconnects midway.
		/// </summary>
		protected virtual async Task<bool> DownloadFileInternalAsync(string localPath, string remotePath, Stream outStream, long restartPosition,
			IProgress<FtpProgress> progress, CancellationToken token, FtpProgress metaProgress, long knownFileSize, bool isAppend, long stopPosition) {

			Stream downStream = null;
			var disposeOutStream = false;

			string remoteDir;
			string pwdSave = string.Empty;

			var autoNav = Config.ShouldAutoNavigate(remotePath);
			var autoRestore = Config.ShouldAutoRestore(remotePath);

			if (autoNav) {
				var temp = await GetAbsolutePathAsync(remotePath, token);
				remoteDir = temp.GetFtpDirectoryName();
				remotePath = Path.GetFileName(remotePath);

				pwdSave = await GetWorkingDirectory(token);
				if (pwdSave != remoteDir) {
					LogWithPrefix(FtpTraceLevel.Verbose, "AutoNavigate to: \"" + remoteDir + "\"");
					await SetWorkingDirectory(remoteDir, token);
				}
			}

			var wasOpeningDataStream = OpeningDataStream;
			try {
				// Query SIZE in the requested transfer type for ranges and progress.
				if ((stopPosition > 0 || progress != null) && knownFileSize <= 0) {
					// Finish any idle TYPE before checking the cached type, then protect SIZE through OpenDataStream.
					await m_daemonSemaphore.WaitAsync(token);
					OpeningDataStream = true;
					m_daemonSemaphore.Release();

					await SetDataTypeAsync(Config.DownloadDataType, token);
				}

				long remoteSize = 0;
				// An estimated size (e.g. on z/OS) cannot bound a range or identify EOF.
				bool alwaysReadToEnd = ServerHandler?.AlwaysReadToEnd(remotePath) == true;
				bool needSize = stopPosition > 0 ? !alwaysReadToEnd : progress != null;
				bool asciiRange = stopPosition > 0 && Config.DownloadDataType == FtpDataType.ASCII;
				if (needSize && !(asciiRange && Status.FileSizeASCIINotSupported)) {
					remoteSize = knownFileSize > 0 ? knownFileSize : await GetFileSize(remotePath, -1, token);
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
				downStream = await OpenDownloadStreamAsync(remotePath, remoteSize > 0 ? remoteSize : fileLen, restartPosition, token);

				// Fix: workaround for SOCKS4 and SOCKS4a proxies
				if (restartPosition == 0) {
					if (this is AsyncFtpClientSocks4Proxy || this is AsyncFtpClientSocks4aProxy) {

						// first 6 bytes contains 2 bytes of unknown (to me) purpose and 4 ip address bytes
						// we need to skip them otherwise they will be downloaded to the file
						// moreover, these bytes cause "Failed to get the EPSV port" error
						await downStream.ReadAsync(new byte[6], 0, 6, token);
					}
				}

				// A reported SIZE can be smaller than the requested range. Only the stop position caps that read.
				var readToEnd = remoteSize <= 0 || alwaysReadToEnd || Config.DownloadDataType == FtpDataType.ASCII;
				long readLimit = stopPosition > 0 ? stopPosition : (readToEnd ? 0 : fileLen);
				// An ASCII or estimated length cannot predict the final byte count.
				long progressSize = readLimit - restartPosition;

				const int rateControlResolution = 100;
				var rateLimitBytes = Config.DownloadRateLimit != 0 ? (long)Config.DownloadRateLimit * 1024 : 0;
				var chunkSize = FileTransferModule.CalculateTransferChunkSize(this, rateLimitBytes, rateControlResolution);

				var buffer = new byte[chunkSize];
				var offset = restartPosition;
				long bytesProcessed = 0;

				var transferStarted = DateTime.Now;
				var sw = new Stopwatch();

				var earlySuccess = false;
				bool reading = true;

				// Fix #554: ability to download zero-byte files
				if (Config.DownloadZeroByteFiles && outStream == null && localPath != null) {
					outStream = FtpFileStream.GetFileWriteStream(this, localPath, true, 0, knownFileSize, isAppend, restartPosition);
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
							int readBytes = await downStream.ReadAsync(buffer, 0, count, token);
							if (readBytes == 0) {
								break;
							}

							reading = false;
							// Fix #552: only create outstream when first bytes downloaded
							if (outStream == null && localPath != null) {
								outStream = FtpFileStream.GetFileWriteStream(this, localPath, true, 0, knownFileSize, isAppend, restartPosition);
								disposeOutStream = true;
							}

							// write chunk to output stream
							await outStream.WriteAsync(buffer, 0, readBytes, token);
							offset += readBytes;
							bytesProcessed += readBytes;
							limitCheckBytes += readBytes;

							// send progress reports
							if (progress != null) {
								ReportProgress(progress, progressSize, offset, bytesProcessed, DateTime.Now - transferStarted, localPath, remotePath, metaProgress);
							}

							// honor the rate limit
							var swTime = sw.ElapsedMilliseconds;
							if (rateLimitBytes > 0) {
								var timeShouldTake = limitCheckBytes * 1000 / rateLimitBytes;
								if (timeShouldTake > swTime) {
									await Task.Delay((int)(timeShouldTake - swTime), token);
									token.ThrowIfCancellationRequested();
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
							if (progress != null && bytesProcessed > 0 && (offset < stopPosition || (readLimit == 0 && (remoteSize > 0 || alwaysReadToEnd || Config.DownloadDataType == FtpDataType.ASCII)))) {
								reading = false;
								ReportProgress(progress, bytesProcessed, offset, bytesProcessed, DateTime.Now - transferStarted, localPath, remotePath, metaProgress);
							}
							break;
						}
						// zero return value (with no Exception) indicates EOS; so we should fail here and attempt to resume
						throw new IOException($"Unexpected EOF for remote file {remotePath} [{offset}/{fileLen} bytes read]");
					}
					catch (IOException ex) {
						LogWithPrefix(FtpTraceLevel.Verbose, "IOException in DownloadFileInternal", ex);

						FtpReply exStatus = await GetTransferReplyAsync((FtpDataStream)downStream, token, LastCommandExecuted + ", after IOException");
						// A server completion cannot confirm a failed local write.
						if (!reading) {
							throw;
						}
						if (exStatus.Code == "226") {
							earlySuccess = true;
							sw.Stop();
							break;
						}

						// resume if server disconnected midway, or throw if there is an exception doing that as well
						var resumeResult = await ResumeDownloadAsync(remotePath, downStream, offset, ex, token);
						if (resumeResult.Item1) {
							downStream = resumeResult.Item2;
						}
						else {
							sw.Stop();
							throw;
						}
					}
					catch (TimeoutException) {
						if (!reading) {
							await GetTransferReplyAsync((FtpDataStream)downStream, token, allowMissing: true);
							throw;
						}
						// fix: attempting to download data after we reached the end of the stream
						// often throws a timeout exception, so we silently absorb that here
						if (offset >= fileLen && !readToEnd) {
							break;
						}
						else {
							sw.Stop();
							throw;
						}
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
				if (outStream != null) {
					await outStream.FlushAsync(token);
				}

				// Fix #552: close the filestream if it was created in this method
				if (disposeOutStream) {
					outStream?.Dispose();
					disposeOutStream = false;
				}

				if (earlySuccess) {
					return true;
				}

				// A partial download can trigger 426 or no reply. A stop at SIZE is a full download.
				bool stoppedEarly = stopPosition > 0 && offset >= stopPosition && stopPosition != remoteSize;
				FtpReply status = await GetTransferReplyAsync((FtpDataStream)downStream, token, allowMissing: stoppedEarly);

				// Fix #353: if server sends 550 or 5xx the transfer was received but could not be confirmed by the server
				// Fix #509: if server sends 450 or 4xx the transfer was aborted or failed midway
				if (!status.Success && !(stoppedEarly && (status.Code == "426" || (status.Code == null && !LastTransferHadAmbiguousKeepalive)))) {
					return false;
				}

				if (autoRestore) {
					if (pwdSave != await GetWorkingDirectory(token)) {
						LogWithPrefix(FtpTraceLevel.Verbose, "AutoNavigate-restore to: \"" + pwdSave + "\"");
						await SetWorkingDirectory(pwdSave, token);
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
					await CloseFailedTransferAsync(downStream as FtpDataStream, token, throwOnFailure: true);
					throw;
				}

				// close stream before throwing error
				try {
					await AbandonTransferAsync(downStream as FtpDataStream);
				}
				catch (Exception) {
				}

				LogWithPrefix(FtpTraceLevel.Verbose, "Error encountered downloading file");

				if (ex1 is IOException) {
					LogWithPrefix(FtpTraceLevel.Verbose, "IOException for file " + localPath, ex1);
					return false;
				}

				if (ex1 is OperationCanceledException) {
					LogWithPrefix(FtpTraceLevel.Info, "Download cancellation requested");
					throw;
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

		private async Task<Stream> OpenDownloadStreamAsync(string path, long length, long restart, CancellationToken token) {
			m_proxyRestartRequired = restart > 0 && IsProxy();
			try {
				// For proxy restarts, check SIZE only once, after TYPE, when issuing REST.
				if (m_proxyRestartRequired && length == 0) {
					length = -1;
				}
				return await OpenReadInternal(path, Config.DownloadDataType, length, restart, false, token);
			}
			finally {
				m_proxyRestartRequired = false;
			}
		}

		/// <summary>
		/// Setup a resume on failure of download
		/// </summary>
		protected async Task<Tuple<bool, Stream>> ResumeDownloadAsync(string remotePath, Stream downStream, long offset, IOException ex, CancellationToken token = default) {
			try {
				// if resume possible
				if (ex.IsResumeAllowed()) {
					// dispose the old bugged out stream
					if (downStream is FtpDataStream data && !data.IsDisposed) {
						data.ConnectionState = FtpConnectionState.PendingDisconnect;
						await data.DisposeAsync(token);
					}
					LogWithPrefix(FtpTraceLevel.Info, "Attempting download resume from offset " + offset);

					// create and return a new stream starting at the current remotePosition
					return Tuple.Create(true, await OpenDownloadStreamAsync(remotePath, 0, offset, token));
				}

				// resume not allowed
				return Tuple.Create(false, (Stream)null);
			}
			catch (OperationCanceledException) {
				throw;
			}
			catch (EndOfStreamException) when (offset > 0 && IsProxy()) {
				return Tuple.Create(false, (Stream)null);
			}
			catch (Exception resumeEx) {
				throw new AggregateException("Additional error occured while trying to resume downloading the file '" + remotePath + "' from offset " + offset, new Exception[] { ex, resumeEx });
			}
		}

	}
}
