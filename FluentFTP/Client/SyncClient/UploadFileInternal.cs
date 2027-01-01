using System;
using System.Diagnostics;
using System.IO;
using System.Security.Authentication;
using System.Threading;
using System.Threading.Tasks;

using FluentFTP.Client.Modules;
using FluentFTP.Exceptions;
using FluentFTP.Helpers;

namespace FluentFTP {
	public partial class FtpClient {

		/// <summary>
		/// Upload the given stream to the server as a new file. Overwrites the file if it exists.
		/// Writes data in chunks. Retries if server disconnects midway.
		/// </summary>
		protected virtual FtpStatus UploadFileInternal(Stream fileData, string localPath, string remotePath, bool createRemoteDir,
			FtpRemoteExists existsMode, bool fileExists, bool fileExistsKnown, Action<FtpProgress> progress, FtpProgress metaProgress) {

			Stream upStream = null;

			// throw an error if need to resume uploading and cannot seek the local file stream
			if (!fileData.CanSeek && existsMode == FtpRemoteExists.Resume) {
				throw new ArgumentException("You have requested resuming file upload with FtpRemoteExists.Resume, but the local file stream cannot be seeked. Use another type of Stream or another existsMode.", nameof(fileData));
			}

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

					if (createRemoteDir) {
						if (!DirectoryExists(remoteDir)) {
							CreateDirectory(remoteDir);
						}
					}

					SetWorkingDirectory(remoteDir);
				}
			}

			var wasOpeningDataStream = OpeningDataStream;
			try {
				// Keep idle TYPE commands out of both SIZE checks and the subsequent APPE.
				// Active keepalives can still run during the transfer.
				if (Config.Noop && Config.UploadDataType == FtpDataType.Binary) {
					m_daemonSemaphore.Wait();
					OpeningDataStream = true;
					m_daemonSemaphore.Release();
				}

				// An ASCII SIZE can differ from the prefix length of a binary upload.
				if (Config.UploadDataType == FtpDataType.Binary &&
					existsMode is FtpRemoteExists.Resume or FtpRemoteExists.ResumeNoCheck or FtpRemoteExists.AddToEnd or FtpRemoteExists.AddToEndNoCheck) {
					SetDataType(FtpDataType.Binary);
				}

				long localPosition = 0, remotePosition = 0, remoteFileLen = -1;
				// An aborted in-place STOR can leave the old file intact. Its size
				// cannot establish how many bytes of this upload were retained.
				bool canResume = existsMode != FtpRemoteExists.OverwriteInPlace;

				// check if the file exists, and skip, overwrite or append
				if (existsMode == FtpRemoteExists.NoCheck || existsMode == FtpRemoteExists.OverwriteInPlace) {
				}
				else if (existsMode is FtpRemoteExists.ResumeNoCheck or FtpRemoteExists.AddToEndNoCheck) {

					// start from the end of the remote file, or if failed to read the length then start from the beginning
					remoteFileLen = GetFileSize(remotePath);
					canResume = remoteFileLen >= 0;
					remoteFileLen = remotePosition = Math.Max(0, remoteFileLen);

					// calculate the local position for appending / resuming
					localPosition = FileTransferModule.CalculateAppendLocalPosition(remotePath, existsMode, remotePosition);

				}
				else {

					// check if the remote file exists
					if (!fileExistsKnown) {
						fileExists = FileExists(remotePath);
					}

					if (existsMode == FtpRemoteExists.Skip) {

						if (fileExists) {
							LogWithPrefix(FtpTraceLevel.Info, "Skipping file because Skip is enabled and file already exists on server (Remote: " + remotePath + ", Local: " + localPath + ")");

							// Fix #413 - progress callback isn't called if the file has already been uploaded to the server
							// send progress reports for skipped files
							progress?.Invoke(new FtpProgress(100.0, localPosition, 0, TimeSpan.FromSeconds(0), localPath, remotePath, metaProgress));

							return FtpStatus.Skipped;
						}
					}
					else if (existsMode == FtpRemoteExists.Overwrite) {

						// delete the remote file if it exists and we need to overwrite
						if (fileExists) {
							DeleteFile(remotePath);
						}
					}
					else if (existsMode is FtpRemoteExists.Resume or FtpRemoteExists.AddToEnd) {
						if (fileExists) {

							// start from the end of the remote file, or if failed to read the length then start from the beginning
							remoteFileLen = remotePosition = GetFileSize(remotePath, 0);

							// calculate the local position for appending / resuming
							localPosition = FileTransferModule.CalculateAppendLocalPosition(remotePath, existsMode, remotePosition);
						}
					}
				}

				// ensure the remote dir exists .. only if the file does not already exist!
				if (createRemoteDir && !fileExists) {
					var dirname = remotePath.GetFtpDirectoryName();
					if (!DirectoryExists(dirname)) {
						CreateDirectory(dirname);
					}
				}

				// FIX #213 : Do not change Stream.Position if not supported
				if (fileData.CanSeek) {
					try {
						// seek to required offset
						fileData.Position = localPosition;
					}
					catch {
					}
				}

				long localFileLen;
				// calc local file len - local file might be a stream kind that cannot get length
				try {
					localFileLen = fileData.Length;
				}
				catch (NotSupportedException) {
					localFileLen = 0;
				}

				// skip uploading if the mode is resume and the local and remote file have the same length
				if (existsMode is FtpRemoteExists.Resume or FtpRemoteExists.ResumeNoCheck &&
					(localFileLen == remoteFileLen)) {
					LogWithPrefix(FtpTraceLevel.Info, "Skipping file because Resume is enabled and file is fully uploaded (Remote: " + remotePath + ", Local: " + localPath + ")");

					// send progress reports for skipped files
					progress?.Invoke(new FtpProgress(100.0, localPosition, 0, TimeSpan.FromSeconds(0), localPath, remotePath, metaProgress));

					return FtpStatus.Skipped;
				}

				// open a file connection
				if (remotePosition == 0 && existsMode is not (FtpRemoteExists.ResumeNoCheck or FtpRemoteExists.AddToEndNoCheck)) {
					upStream = OpenWriteInternal(remotePath, Config.UploadDataType, remoteFileLen, false);
				}
				else {
					upStream = OpenAppendInternal(remotePath, Config.UploadDataType, remoteFileLen, false);
				}

				// calculate chunk size and rate limiting
				const int rateControlResolution = 100;
				var rateLimitBytes = Config.UploadRateLimit != 0 ? (long)Config.UploadRateLimit * 1024 : 0;
				var chunkSize = FileTransferModule.CalculateTransferChunkSize(this, rateLimitBytes, rateControlResolution);

				// calc desired length based on the mode (if need to append to the end of remote file, length is sum of local+remote)
				var remoteFileDesiredLen = (existsMode is FtpRemoteExists.AddToEnd or FtpRemoteExists.AddToEndNoCheck) ?
					(upStream.Length + localFileLen)
					: localFileLen;

				var buffer = new byte[chunkSize];

				var transferStarted = DateTime.Now;
				var sw = new Stopwatch();

				// always set the length of the remote file based on the desired size
				// also fixes #288 - Upload hangs with only a few bytes left
				try {
					upStream.SetLength(remoteFileDesiredLen);
				}
				catch {
				}

				bool reached100Percent = false;
				long bytesProcessed = 0;
				long initialSize = remotePosition;
				long prefix = remotePosition - localPosition;
				canResume &= upStream.Position == initialSize;

				// loop till entire file uploaded
				while (localFileLen == 0 || localPosition < localFileLen) {
					int readBytes = 0;
					bool writing = false;
					((FtpDataStream)upStream).DisposeOnError = false;
					try {
						// read a chunk of bytes from the file
						long limitCheckBytes = 0;

						sw.Start();
						while ((readBytes = fileData.Read(buffer, 0, buffer.Length)) > 0) {

							// write chunk to the FTP stream
							writing = true;
							upStream.Write(buffer, 0, readBytes);
							writing = false;

							// move file pointers ahead
							localPosition += readBytes;
							remotePosition += readBytes;
							bytesProcessed += readBytes;
							limitCheckBytes += readBytes;

							// send progress reports
							if (progress != null) {
								ReportProgress(progress, localFileLen, localPosition, bytesProcessed, DateTime.Now - transferStarted, localPath, remotePath, metaProgress);
								if (upStream.Position >= upStream.Length) {
									reached100Percent = true;
								}
							}

							// honor the speed limit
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
						}

						// zero return value (with no Exception) indicates EOS; so we should terminate the outer loop here
						break;
					}
					catch (IOException ex) when (writing) {
						// Retry at most once, and only when we can reproduce the missing bytes.
						if (!canResume || !fileData.CanSeek || fileData.Position != localPosition + readBytes) {
							throw;
						}
						canResume = false;

						if (!ResumeUpload(remotePath, ref upStream, remotePosition, ex,
							size => FileTransferModule.TrySeekUploadSource(fileData, size, initialSize, prefix, localFileLen))) {
							throw;
						}
						remotePosition = upStream.Position;
						localPosition = remotePosition - prefix;
						bytesProcessed = localPosition;
						upStream.SetLength(remoteFileDesiredLen);
					}
					catch (TimeoutException) {
						// fix: attempting to upload data after we reached the end of the stream
						// often throws a timeout exception, so we silently absorb that here
						if (localFileLen > 0 && localPosition >= localFileLen) {
							break;
						}
						else {
							sw.Stop();
							throw;
						}
					}
				}

				try {
					// flush any buffered data first
					upStream.FlushAsync();

					// wait until the stream reports that all bytes have been written
					// (some stream implementations update Position asynchronously)
					try {
						while (upStream.Position < upStream.Length) {
							Task.Delay(50);
						}
						// a short extra pause to give the OS socket layer time to drain
						Task.Delay(100);
					}
					catch (OperationCanceledException) {
						throw;
					}
				}
				catch (Exception ex) {
					LogWithPrefix(FtpTraceLevel.Info, "Error waiting for data stream to complete: " + ex.ToString());
				}

				sw.Stop();

				// send a last final progress report unless we already reached 100% in the loop above, because some stream implementations update
				// Position asynchronously and might not report 100% in the loop above
				if (!reached100Percent) {
					progress?.Invoke(new FtpProgress(100.0, upStream.Length, 0, TimeSpan.FromSeconds(0), localPath, remotePath, metaProgress));
				}

				long tot = upStream.Position;
				long ems = sw.ElapsedMilliseconds;
				string bps = ems == 0 ? "?" : (tot * 1000L / ems).FileSizeToString();
				string successText = "Uploaded " + tot + " bytes, " + sw.Elapsed.ToShortString() + ", " + bps + "/s";
				if (Config.Noop) {
					successText += ", " + Status.NoopDaemonAnyNoops + " NOOPs";
				}
				LogWithPrefix(FtpTraceLevel.Verbose, successText);

				FtpReply status = GetTransferReply((FtpDataStream)upStream);

				// Fix #353: if server sends 550 or 5xx the transfer was received but could not be confirmed by the server
				// Fix #509: if server sends 450 or 4xx the transfer was aborted or failed midway
				if (!status.Success) {
					return FtpStatus.Failed;
				}

				if (autoRestore) {
					if (pwdSave != GetWorkingDirectory()) {
						LogWithPrefix(FtpTraceLevel.Verbose, "AutoNavigate-restore to: \"" + pwdSave + "\"");
						SetWorkingDirectory(pwdSave);
					}
				}

				return FtpStatus.Success;
			}
			catch (Exception ex1) {
				CloseFailedTransfer(upStream as FtpDataStream, throwOnFailure: ex1 is AuthenticationException);
				if (ex1 is AuthenticationException) {
					throw;
				}

				LogWithPrefix(FtpTraceLevel.Verbose, "Error encountered uploading file");

				if (ex1 is IOException) {
					LogWithPrefix(FtpTraceLevel.Verbose, "IOException for file " + localPath, ex1);
					return FtpStatus.Failed;
				}

				// catch errors during upload
				throw new FtpException("Error while uploading the file to the server. See InnerException for more info.", ex1);
			}
			finally {
				OpeningDataStream = wasOpeningDataStream;
			}
		}

		/// <summary>
		/// Setup a resume on an upload failure
		/// </summary>
		protected bool ResumeUpload(string remotePath, ref Stream upStream, long remotePosition, IOException ex) {
			return ResumeUpload(remotePath, ref upStream, remotePosition, ex, size => size == remotePosition);
		}

		private bool ResumeUpload(string remotePath, ref Stream upStream, long remotePosition, IOException ex, Func<long, bool> prepareSource) {
			try {
				if (!ex.IsResumeAllowed() || Config.UploadDataType != FtpDataType.Binary || ServerHandler?.AlwaysReadToEnd(remotePath) == true) {
					return false;
				}

				// Collect the previous transfer reply before issuing SIZE.
				if (upStream is FtpDataStream data && !data.IsDisposed) {
					GetTransferReply(data, allowMissing: true);
				}

				SetDataType(FtpDataType.Binary);
				long size = GetFileSize(remotePath);
				if (size < 0 || !prepareSource(size)) {
					return false;
				}

				LogWithPrefix(FtpTraceLevel.Info, "Attempting upload resume at position " + size);
				// OpenAppend initializes the stream position. Pass -1 for a known empty
				// file because 0 would request a second SIZE.
				upStream = OpenAppendInternal(remotePath, Config.UploadDataType, size == 0 ? -1 : size, false);
				return true;
			}
			catch (Exception resumeEx) {
				throw new AggregateException("Additional error occured while trying to resume uploading the file '" + remotePath + "' at position " + remotePosition, new Exception[] { ex, resumeEx });
			}
		}


	}
}
