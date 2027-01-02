using System;
using System.IO;
using System.Linq;
using System.Text;
using FluentFTP.Exceptions;
using FluentFTP.Helpers;
using System.Text.RegularExpressions;
using FluentFTP.Client.Modules;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

namespace FluentFTP.Client.BaseClient {

	public partial class BaseFtpClient {

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		FtpReply IInternalFtpClient.GetReplyInternal(string command) {
			return ((IInternalFtpClient)this).GetReplyInternal(command, false, 0, true, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		FtpReply IInternalFtpClient.GetReplyInternal(string command, bool exhaustNoop) {
			return ((IInternalFtpClient)this).GetReplyInternal(command, exhaustNoop, 0, true, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <param name="timeOut">-1 non-blocking, no timeout, >0 exhaustNoop mode, timeOut in milliseconds</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		FtpReply IInternalFtpClient.GetReplyInternal(string command, bool exhaustNoop, int timeOut) {
			return ((IInternalFtpClient)this).GetReplyInternal(command, exhaustNoop, timeOut, true, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <param name="timeOut">-1 non-blocking, no timeout, >0 exhaustNoop mode, timeOut in milliseconds</param>
		/// <param name="useSema">Put a semaphore wait around the entire GetReply invocation</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		FtpReply IInternalFtpClient.GetReplyInternal(string command, bool exhaustNoop, int timeOut, bool useSema) {
			return ((IInternalFtpClient)this).GetReplyInternal(command, exhaustNoop, timeOut, useSema, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <param name="timeOut">-1 non-blocking, no timeout, >0 exhaustNoop mode, timeOut in milliseconds</param>
		/// <param name="useSema">Put a semaphore wait around the entire GetReply invocation</param>
		/// <param name="linesExpected">-1 normal operation, 0 accumulate until timeOut, >0 accumulate until n msgs received</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		FtpReply IInternalFtpClient.GetReplyInternal(string command, bool exhaustNoop, int timeOut, bool useSema, int linesExpected) {
			var reply = new FtpReply();

			if (string.IsNullOrEmpty(command)) {
				LogWithPrefix(FtpTraceLevel.Verbose, "Waiting for a response");
			}
			else {
				LogWithPrefix(FtpTraceLevel.Verbose, "Waiting for response to: " + LogMaskModule.MaskCommand(this, command));
			}

			Status.IgnoreStaleData = false;

			int lines = 0;

			string response;

			var sw = new Stopwatch();

			long elapsedTime;
			TransferReplies transfer = null;

			if (useSema) {
				m_daemonSemaphore.Wait();
			}

			try {
				if (useSema && !IsConnected) {
					throw new InvalidOperationException("No connection to the server exists.");
				}

				if (exhaustNoop) {
					transfer = GetTransferReplies(probe: true);
					LogWithPrefix(FtpTraceLevel.Verbose, "Sending NOOP (<-GetReply)");
					m_stream.WriteLine(Encoding, "NOOP");
					LastCommandTimestamp = DateTime.UtcNow;
					StartReplyTimeout(timeOut);
				}

				sw.Start();

				do {
					if (useSema && !IsConnected) {
						throw new InvalidOperationException("No connection to the server exists.");
					}

					elapsedTime = sw.ElapsedMilliseconds;

					response = null;

					if (exhaustNoop) {
						int count = m_stream.Read(transfer.Buffer, 0, transfer.Buffer.Length);
						if (transfer.Collect(m_stream, Encoding, count)) {
							break;
						}
						continue;
					}
					else {

						// If we are not exhausting NOOPs, i.e. doing a normal GetReply(...)

						if (elapsedTime > (timeOut > 0 ? timeOut : Config.ReadTimeout)) {
							if (linesExpected == 0) {
								break;
							}

							throw new TimeoutException();
						}

						// we normally need blocking reads apart from some special cases indicated
						// by parameter timeOut having been set to -1

						if (timeOut >= 0) {
							// BLOCKING read
							response = m_stream.ReadLine(Encoding);
						}
						else {
							// NON BLOCKING read
							if (m_stream.SocketDataAvailable > 0) {
								response = m_stream.ReadLine(Encoding);
							}
						}

					}

					if (string.IsNullOrEmpty(response)) {
						Thread.Sleep(100);
						continue;
					}

					if (DecodeStringToReply(response, ref reply)) {
						break;
					}

					reply.InfoMessages += response + "\n";
					lines++;

					if (linesExpected > 0 && lines >= linesExpected) {
						break;
					}

				} while (true);

				sw.Stop();

				if (exhaustNoop) {
					reply = transfer.GetResult();
					LogWithPrefix(FtpTraceLevel.Verbose, "GetReply(...) sequence: " + transfer.Sequence);
				}

			}
			catch (Exception ex) {
				if (m_stream != null) {
					m_stream.Close();
					m_stream = null;
				}
				LogWithPrefix(FtpTraceLevel.Verbose, "GetReply(...) failure: " + ex.Message);
				if (transfer == null || !(ex is IOException || ex.IsSocketTimeout())) {
					throw;
				}
				reply = transfer.GetResult(allowSuccess: ex.IsSocketTimeout());
			}
			finally {
				if (exhaustNoop && m_stream != null) {
					m_stream.ReadDeadline = null;
				}
				FinishReplyRead(reply, command, useSema);
			}

			reply = ProcessGetReply(reply, command);

			return reply;
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="token">The token that can be used to cancel the entire process.</param>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		async Task<FtpReply> IInternalFtpClient.GetReplyInternal(CancellationToken token, string command) {
			return await ((IInternalFtpClient)this).GetReplyInternal(token, command, false, 0, true, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="token">The token that can be used to cancel the entire process.</param>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		async Task<FtpReply> IInternalFtpClient.GetReplyInternal(CancellationToken token, string command, bool exhaustNoop) {
			return await ((IInternalFtpClient)this).GetReplyInternal(token, command, exhaustNoop, 0, true, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="token">The token that can be used to cancel the entire process.</param>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <param name="timeOut">-1 non-blocking, no timeout, >0 exhaustNoop mode, timeOut in milliseconds</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		async Task<FtpReply> IInternalFtpClient.GetReplyInternal(CancellationToken token, string command, bool exhaustNoop, int timeOut) {
			return await ((IInternalFtpClient)this).GetReplyInternal(token, command, exhaustNoop, timeOut, true, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="token">The token that can be used to cancel the entire process.</param>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <param name="timeOut">-1 non-blocking, no timeout, >0 exhaustNoop mode, timeOut in milliseconds</param>
		/// <param name="useSema">Put a semaphore wait around the entire GetReply invocation</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		async Task<FtpReply> IInternalFtpClient.GetReplyInternal(CancellationToken token, string command, bool exhaustNoop, int timeOut, bool useSema) {
			return await ((IInternalFtpClient)this).GetReplyInternal(token, command, exhaustNoop, timeOut, useSema, -1);
		}

		/// <summary>
		/// Retrieves a reply from the server.
		/// Support "normal" mode waiting for a command reply, subject to timeout exception
		/// and "exhaustNoop" mode, which collects the transfer reply and outstanding keepalive replies.
		/// </summary>
		/// <param name="token">The token that can be used to cancel the entire process.</param>
		/// <param name="command">We are waiting for the response to which command?</param>
		/// <param name="exhaustNoop">Set to true to select the NOOP devouring mode</param>
		/// <param name="timeOut">-1 non-blocking, no timeout, >0 exhaustNoop mode, timeOut in milliseconds</param>
		/// <param name="useSema">Put a semaphore wait around the entire GetReply invocation</param>
		/// <param name="linesExpected">-1 normal operation, 0 accumulate until timeOut, >0 accumulate until n msgs received</param>
		/// <returns>FtpReply representing the response from the server</returns>
		/// <exception cref="TimeoutException"></exception>
		/// <exception cref="InvalidOperationException"></exception>
		async Task<FtpReply> IInternalFtpClient.GetReplyInternal(CancellationToken token, string command, bool exhaustNoop, int timeOut, bool useSema, int linesExpected) {
			var reply = new FtpReply();

			if (string.IsNullOrEmpty(command)) {
				LogWithPrefix(FtpTraceLevel.Verbose, "Waiting for a response");
			}
			else {
				LogWithPrefix(FtpTraceLevel.Verbose, "Waiting for response to: " + LogMaskModule.MaskCommand(this, command));
			}

			Status.IgnoreStaleData = false;

			int lines = 0;

			string response;

			var sw = new Stopwatch();

			long elapsedTime;
			TransferReplies transfer = null;

			if (useSema) {
				await m_daemonSemaphore.WaitAsync(token);
			}

			try {
				if (useSema && !IsConnected) {
					throw new InvalidOperationException("No connection to the server exists.");
				}

				if (exhaustNoop) {
					transfer = GetTransferReplies(probe: true);
					LogWithPrefix(FtpTraceLevel.Verbose, "Sending NOOP (<-GetReply)");
					await m_stream.WriteLineAsync(Encoding, "NOOP", token);
					LastCommandTimestamp = DateTime.UtcNow;
					StartReplyTimeout(timeOut);
				}

				sw.Start();

				do {
					if (useSema && !IsConnected) {
						throw new InvalidOperationException("No connection to the server exists.");
					}

					elapsedTime = sw.ElapsedMilliseconds;

					response = null;

					if (exhaustNoop) {
						int count = await m_stream.ReadAsync(transfer.Buffer, 0, transfer.Buffer.Length, token);
						if (transfer.Collect(m_stream, Encoding, count)) {
							break;
						}
						continue;
					}
					else {

						// If we are not exhausting NOOPs, i.e. doing a normal GetReply(...)

						if (elapsedTime > (timeOut > 0 ? timeOut : Config.ReadTimeout)) {
							if (linesExpected == 0) {
								break;
							}

							throw new TimeoutException();
						}

						// we normally need blocking reads apart from some special cases indicated
						// by parameter timeOut having been set to -1

						if (timeOut >= 0) {
							// BLOCKING read
							response = await m_stream.ReadLineAsync(Encoding, token);
						}
						else {
							// NON BLOCKING read
							if (m_stream.SocketDataAvailable > 0) {
								response = await m_stream.ReadLineAsync(Encoding, token);
							}
						}

					}

					if (string.IsNullOrEmpty(response)) {
						await Task.Delay(100, token);
						continue;
					}

					if (DecodeStringToReply(response, ref reply)) {
						break;
					}

					reply.InfoMessages += response + "\n";
					lines++;

					if (linesExpected > 0 && lines >= linesExpected) {
						break;
					}

				} while (true);

				sw.Stop();

				if (exhaustNoop) {
					reply = transfer.GetResult();
					LogWithPrefix(FtpTraceLevel.Verbose, "GetReply(...) sequence: " + transfer.Sequence);
				}

			}
			catch (Exception ex) {
				LogWithPrefix(FtpTraceLevel.Verbose, "GetReply(...) failure: " + ex.Message);
				if (m_stream != null) {
					await m_stream.CloseAsync();
					m_stream = null;
				}
				if (transfer == null || !(ex is IOException || ex.IsSocketTimeout())) {
					throw;
				}
				reply = transfer.GetResult(allowSuccess: ex.IsSocketTimeout());
			}
			finally {
				if (exhaustNoop && m_stream != null) {
					m_stream.ReadDeadline = null;
				}
				FinishReplyRead(reply, command, useSema);
			}

			reply = ProcessGetReply(reply, command);

			return reply;
		}

		// A raw stream caller can consume part of the sequence before disposal.
		// Keep ambiguous replies until the remaining commands are accounted for.
		private TransferReplies m_transferReplies;
		internal bool LastTransferHadAmbiguousKeepalive { get; private set; }

		private TransferReplies GetTransferReplies(bool probe) {
			var replies = m_transferReplies ?? new TransferReplies();
			replies.ProbeSent |= probe;
			replies.Pending = Status.NoopDaemonAnyNoops + (probe ? 1 : 0);
			return replies;
		}

		private void FinishReplyRead(FtpReply reply, string command, bool useSema) {
			if (reply.Type == FtpResponseType.PositivePreliminary) {
				LastCommandTimestamp = DateTime.UtcNow;
			}
			if (useSema) {
				if (command == null && !Status.NoopDaemonCmdMode && reply.Code != null) {
					m_transferReplies = GetTransferReplies(probe: false);
					m_transferReplies.AddReply(reply);
					Status.NoopDaemonAnyNoops = Math.Max(0, m_transferReplies.Pending);
					if (m_transferReplies.Complete) {
						ResetTransferState();
					}
				}
				m_daemonSemaphore.Release();
			}
		}

		// An unread transfer reply must never reach the next command. A failed
		// handshake may already have disposed the stream and read its reply.
		internal void AbandonTransfer(FtpDataStream stream) {
			if (Status.NoopDaemonCmdMode && (stream == null || stream.IsDisposed)) {
				return;
			}
			m_daemonSemaphore.Wait();
			try {
				m_stream?.Close();
				m_stream = null;
				stream?.Dispose();
			}
			finally {
				FinishTransferReply();
			}
		}

		internal async Task AbandonTransferAsync(FtpDataStream stream, CancellationToken token = default) {
			if (Status.NoopDaemonCmdMode && (stream == null || stream.IsDisposed)) {
				return;
			}
			// Always finish cleanup, but let shutdown callbacks observe the caller's cancellation.
			await m_daemonSemaphore.WaitAsync();
			try {
				try {
					if (m_stream != null) {
						await m_stream.CloseAsync();
					}
				}
				finally {
					m_stream = null;
					if (stream != null) {
						await stream.DisposeAsync(token);
					}
				}
			}
			finally {
				FinishTransferReply();
			}
		}

		// A failed handshake can already have closed the stream and collected its reply.
		internal void CloseFailedTransfer(FtpDataStream stream, bool throwOnFailure) {
			if (stream == null || stream.IsDisposed) {
				return;
			}
			FtpReply reply;
			try {
				reply = GetTransferReply(stream);
			}
			catch {
				AbandonTransfer(stream);
				return;
			}
			if (throwOnFailure && reply.Code != null && !reply.Success) {
				throw new FtpCommandException(reply);
			}
		}

		internal async Task CloseFailedTransferAsync(FtpDataStream stream, CancellationToken token, bool throwOnFailure) {
			if (stream == null || stream.IsDisposed) {
				return;
			}
			FtpReply reply;
			try {
				reply = await GetTransferReplyAsync(stream, token);
			}
			catch {
				await AbandonTransferAsync(stream, token);
				return;
			}
			if (throwOnFailure && reply.Code != null && !reply.Success) {
				throw new FtpCommandException(reply);
			}
		}

		// Limit blocking reads (including buffered TLS and partial lines) to the
		// remaining drain time. Keep the old bound for an infinite read timeout.
		private void StartReplyTimeout(int timeOut) {
			if (timeOut <= 0) {
				timeOut = Config.ReadTimeout > 0 ? Config.ReadTimeout : 10000;
			}
			m_stream.ReadDeadline = unchecked(Environment.TickCount + timeOut);
		}

		// A single transfer reply also needs a deadline. In particular, older
		// NetworkStreams do not interrupt pending async reads on cancellation.
		// A counted drain starts its deadline after sending the final probe.
		private bool PrepareTransferReply() {
			if (Status.NoopDaemonAnyNoops > 0 || m_transferReplies?.HasAmbiguousReply == true) {
				return true;
			}
			if (Config.ReadTimeout > 0) {
				StartReplyTimeout(Config.ReadTimeout);
			}
			return false;
		}

		// A new control connection must read its greeting in command mode,
		// even if the previous connection was lost during a transfer.
		internal void ResetTransferState() {
			Status.IgnoreStaleData = false;
			Status.NoopDaemonCmdMode = true;
			Status.NoopDaemonAnyNoops = 0;
			m_transferReplies = null;
			PendingDataReply = false;
		}

		private void FinishTransferReply() {
			if (m_stream != null) {
				m_stream.ReadDeadline = null;
			}
			LastTransferHadAmbiguousKeepalive = m_transferReplies?.HadAmbiguousCommand == true;
			ResetTransferState();
			LastCommandTimestamp = DateTime.UtcNow;
			m_daemonSemaphore.Release();
		}

		// Keep transfer mode until the final reply is collected. The public
		// GetReply path can arrive here after the stream was already disposed.
		internal FtpReply GetTransferReply(FtpDataStream stream, string command = null, bool allowMissing = false) {
			m_daemonSemaphore.Wait();
			try {
				stream?.Dispose();
				command ??= LastCommandExecuted;
				if (!IsConnected) {
					return ProcessGetReply(default, command);
				}
				bool exhaustNoop = PrepareTransferReply();
				FtpReply reply;
				do {
					reply = ((IInternalFtpClient)this).GetReplyInternal(command, exhaustNoop, 0, false);
				} while (reply.Type == FtpResponseType.PositivePreliminary);
				return reply;
			}
			catch (Exception ex) when (allowMissing && m_stream == null && (ex is IOException || ex is TimeoutException)) {
				// GetReplyInternal closed the control connection. The next command can reconnect.
				return ProcessGetReply(default, command);
			}
			finally {
				FinishTransferReply();
			}
		}

		internal async Task<FtpReply> GetTransferReplyAsync(FtpDataStream stream, CancellationToken token, string command = null, bool allowMissing = false) {
			await m_daemonSemaphore.WaitAsync(token);
			FtpReply reply;
			try {
				if (stream != null) {
					await stream.DisposeAsync(token);
				}
				command ??= LastCommandExecuted;
				if (IsConnected) {
					bool exhaustNoop = PrepareTransferReply();
					do {
						reply = await ((IInternalFtpClient)this).GetReplyInternal(token, command, exhaustNoop, 0, false);
					} while (reply.Type == FtpResponseType.PositivePreliminary);
				}
				else {
					reply = ProcessGetReply(default, command);
				}
			}
			catch (Exception ex) when (allowMissing && m_stream == null && (ex is IOException || ex is TimeoutException)) {
				// GetReplyInternal closed the control connection. The next command can reconnect.
				reply = ProcessGetReply(default, command);
			}
			finally {
				FinishTransferReply();
			}

			// A lost connection can skip the cancellable read. Keep any explicit server verdict.
			if (reply.Code == null) {
				token.ThrowIfCancellationRequested();
			}
			return reply;
		}

		// Decode each complete reply separately so a multiline keepalive cannot
		// contribute text to the transfer result. A failure takes precedence.
		private sealed class TransferReplies {
			// Read a whole TLS record at a time. SslStream can otherwise hold
			// more decrypted replies even though Socket.Available is zero.
			private byte[] m_buffer;
			public byte[] Buffer => m_buffer ??= new byte[16384];
			private readonly List<byte> m_line = new List<byte>();
			private readonly StringBuilder m_sequence = new StringBuilder();
			public string Sequence => m_sequence.ToString();
			public int Pending;
			public bool ProbeSent;
			public int Custom;
			public int FileQueries;
			public bool HadAmbiguousCommand { get; private set; }
			private readonly List<char> m_commandOrder = new List<char>();
			public void RegisterFileQuery() {
				HadAmbiguousCommand = true;
				FileQueries++;
				m_commandOrder.Add('F');
			}
			public void RegisterCustom() {
				HadAmbiguousCommand = true;
				Custom++;
				m_commandOrder.Add('C');
			}
			private void ConsumeCommand(char kind) {
				m_commandOrder.Remove(kind);
			}
			private void TrimCommandOrder() {
				int custom = 0;
				int queries = 0;
				for (int i = 0; i < m_commandOrder.Count;) {
					if (m_commandOrder[i] == 'C' ? custom++ >= Custom : queries++ >= FileQueries) {
						m_commandOrder.RemoveAt(i);
					}
					else {
						i++;
					}
				}
			}
			private bool m_closing;
			private FtpReply m_current;
			private FtpReply m_possibleCompletion;
			private FtpReply m_possibleFailure;
			private bool m_ambiguousCustomRejection;
			private bool m_probeSeen;
			private bool m_ambiguousFileRejection;
			private FtpReply m_result;
			private bool HasPartialReply => m_line.Count > 0 || m_current.InfoMessages != null;

			// A rejected custom command can leave a transfer failure and a closing
			// completion before the separately arriving probe acknowledgement.
			public bool Complete => m_result.Code != null && Pending <= 0 &&
				!((m_ambiguousCustomRejection || m_ambiguousFileRejection) && m_result.Success &&
					m_possibleFailure.Code != null && Pending == 0 && !m_probeSeen);
			public bool HasAmbiguousReply => m_possibleCompletion.Code != null || m_possibleFailure.Code != null;

			// Preserve a known failure even on a reset or partial trailing reply.
			public FtpReply GetResult(bool allowSuccess = true) {
				if (m_result.Code == null) {
					// A rejected queued command is not a confirmed listing verdict.
					return default;
				}
				// A 250 may be the CWD reply after a failed transfer. Only a
				// distinct completion can clear this ambiguity.
				if (m_ambiguousCustomRejection && m_result.Code == "250") {
					return m_possibleFailure;
				}
				if ((m_ambiguousCustomRejection || m_ambiguousFileRejection) && m_result.Success &&
					m_possibleFailure.Code != null && Pending == 0 && !m_probeSeen) {
					return m_possibleFailure;
				}
				// A rejected file query can also be the transfer verdict. If a
				// keepalive reply never arrives, a probe acknowledgement alone
				// cannot prove that the transfer succeeded.
				if (m_possibleFailure.Code != null && m_result.Success && Pending > 0 && !(m_closing && m_result.Code == "226")) {
					return m_possibleFailure;
				}
				return m_result.Success && (!allowSuccess || HasPartialReply) ? default : m_result;
			}

			// Return true when there is nothing left to read. The stream enforces
			// one deadline across reads, including partial lines and TLS buffers.
			public bool Collect(FtpSocketStream stream, Encoding encoding, int count) {
				for (int i = 0; i < count; i++) {
					if (Buffer[i] != '\n') {
						m_line.Add(Buffer[i]);
						continue;
					}
					if (stream.IsEncrypted) {
						stream.SslSessionLength++;
					}
					var line = encoding.GetString(m_line.ToArray()).TrimEnd('\r');
					m_line.Clear();
					if (line.Length > 0) {
						if (m_sequence.Length > 0) {
							m_sequence.Append(',');
						}
						int sep = line.IndexOf(' ');
						m_sequence.Append(line, 0, sep < 0 ? line.Length : sep);
						AddLine(line);
					}
				}

				if (count == 0 || m_closing) {
					stream.ConnectionState = FtpConnectionState.PendingDisconnect;
					return true;
				}
				// Some servers send a second transfer reply (e.g. 426 then 226).
				return Complete && !HasPartialReply && stream.SocketDataAvailable == 0;
			}

			private void AddLine(string line) {
				if (!DecodeStringToReply(line, ref m_current)) {
					m_current.InfoMessages += line + "\n";
					return;
				}

				AddReply(m_current);
				m_current = default;
			}

			private bool CanRejectKeepalive(string code) =>
				code is "500" or "501" or "502" or "503" or "504" || ((code is "450" or "550") && FileQueries > 0);

			private static bool IsDistinctTransferReply(string code) =>
				code is "226" or "425" or "426" or "450" or "451" or "452" or "551" or "552" or "553";

			public void AddReply(FtpReply reply) {
				// A positive probe after the transfer accounts for the last pending
				// reply even if a queued command got a generic rejection.
				if (ProbeSent && Pending == 1 &&
					(((reply.Code is "200" or "202") &&
					  (m_result.Success || (Custom == 0 && FileQueries == 0))) ||
					 (Custom == 0 && FileQueries == 0 && m_result.Success &&
					  (reply.Code is "500" or "501" or "502" or "503" or "504")))) {
					m_probeSeen = true;
				}
				if (FileQueries > 0 && (reply.Code is "450" or "550")) {
					m_ambiguousFileRejection = true;
				}
				// A 550 can reject SIZE or CWD. Account for file queries first so a
				// later 250 can still be the CWD reply. Keep the failure if ambiguous.
				if (Custom > 0 && Pending > 0 &&
					((m_result.Code == "550" && IsDistinctTransferReply(reply.Code)) ||
					(reply.Code == "550" && FileQueries == 0 && (m_result.Code == "550" || IsDistinctTransferReply(m_result.Code))))) {
					Custom--;
					Pending--;
					ConsumeCommand('C');
					if (reply.Code == "550" && m_result.Success) {
						m_ambiguousCustomRejection = true;
					}
					if (reply.Success || m_result.Success) {
						m_possibleFailure = reply.Success ? m_result : reply;
					}
					if (reply.Code != "550") {
						m_result = reply;
					}
				}
				else if (reply.Code == "250" && Custom > 0 &&
					(Pending > 0 || (m_result.Code == null && m_possibleFailure.Code != null))) {
					// A custom keepalive may itself return 250. Require another
					// completion or enough other replies to account for every command.
					Custom--;
					Pending--;
					ConsumeCommand('C');
					m_possibleCompletion = reply;
				}
				else if (reply.Code == "550" && Custom > 0 &&
					(FileQueries == 0 || (m_commandOrder.Count > 0 && m_commandOrder[0] == 'C'))) {
					// CWD was queued before SIZE. Keep its rejection tentative until a
					// distinct transfer completion arrives.
					Custom--;
					Pending--;
					ConsumeCommand('C');
					m_ambiguousCustomRejection = true;
					if (m_possibleFailure.Code != "450") {
						m_possibleFailure = reply;
					}
				}
				else if (reply.Code is "226" or "250" or "421") {
					// A 421 closing the session after the probe cannot undo a prior completion.
					m_closing |= reply.Code == "421";
					if (m_result.Code == null) {
						m_result = reply;
					}
					else if (reply.Code == "250" && m_result.Success && m_possibleFailure.Code != null) {
						// The 250 accounts for the custom command. Its presumed rejection was the transfer failure.
						m_result = m_possibleFailure;
					}
				}
				else if (reply.Type == FtpResponseType.PositivePreliminary) {
					return;
				}
				else if (reply.Code is "212" or "213" && FileQueries == 0 && m_possibleFailure.Code is "450" or "550") {
					// The query has its own reply. Keep the probe outstanding and preserve any transfer failure.
					if (m_result.Code != null && Custom > 0) {
						Custom--;
						Pending--;
					}
					else if (m_result.Code == null || m_result.Success) {
						m_result = m_possibleFailure;
					}
				}
				else if (reply.Success || (CanRejectKeepalive(reply.Code) &&
					(Pending > 0 || (m_result.Code == null && m_possibleCompletion.Code != null)))) {
					// A rejected keepalive is tentative until we see a distinct transfer
					// reply or other replies account for all of the keepalives.
					if (FileQueries > 0 && reply.Code is "212" or "213" or "450" or "550") {
						FileQueries--;
						ConsumeCommand('F');
					}
					if (!reply.Success && (m_possibleFailure.Code == null || (reply.Code == "450" && m_possibleFailure.Code != "450") ||
						(reply.Code == "550" && (m_possibleFailure.Code is "500" or "501" or "502" or "503" or "504")))) {
						m_possibleFailure = reply;
					}
					Pending--;
				}
				else if (m_result.Code == null || m_result.Success) {
					// A 450 followed by 550 is ambiguous. Preserve the 450 because
					// listing callers can otherwise interpret the 550 as an empty folder.
					m_result = (m_result.Code == null && m_possibleFailure.Code == "450" && reply.Code == "550") ||
						m_result.Success && (m_possibleFailure.Code is "450" or "550") && CanRejectKeepalive(reply.Code)
						? m_possibleFailure : reply;
				}

				// A tentative reply can belong to the transfer. Otherwise the
				// remaining commands bound how many custom replies are still due.
				int outstanding = Math.Max(0, Pending + (m_result.Code == null && HasAmbiguousReply ? 1 : 0));
				Custom = Math.Min(Custom, outstanding);
				FileQueries = Math.Min(FileQueries, outstanding);
				TrimCommandOrder();

				// An extra acknowledgement can expose a transfer failure even after a 226.
				if (Pending < 0 && (m_result.Code == null || (m_result.Success && m_possibleFailure.Code != null))) {
					m_result = m_possibleFailure.Code != null ? m_possibleFailure : m_possibleCompletion;
				}
			}
		}

		/// <summary>
		/// Process the returned data after command was executed
		/// </summary>
		/// <param name="reply"></param>
		/// <param name="command"></param>
		/// <returns></returns>
		protected FtpReply ProcessGetReply(FtpReply reply, string command) {

			// log multiline response messages
			if (reply.InfoMessages != null) {
				reply.InfoMessages = reply.InfoMessages.Trim();
			}

			if (!string.IsNullOrEmpty(reply.InfoMessages)) {
				//this.LogLine(FtpTraceLevel.Verbose, "+---------------------------------------+");
				Log(FtpTraceLevel.Verbose, reply.InfoMessages.Split('\n').AddPrefix("Response: ", true).Join("\n"));

				//this.LogLine(FtpTraceLevel.Verbose, "-----------------------------------------");
			}

			// if reply received
			if (reply.Code != null) {

				// hide sensitive data from logs
				var maskedReply = reply.Message;
				if (command != null) {
					maskedReply = LogMaskModule.MaskReply(this, reply, reply.Message, command);
				}

				if (Config.LogDurations) {
					// log response code + message + duration
					TimeSpan duration = DateTime.UtcNow.Subtract(LastCommandTimestamp);
					Log(FtpTraceLevel.Info, "Response: " + reply.Code + " " + maskedReply + " [" + duration.ToShortString() + "]");
				}
				else {
					// log response code + message
					Log(FtpTraceLevel.Info, "Response: " + reply.Code + " " + maskedReply);
				}
			}

			reply.Command = string.IsNullOrEmpty(command) ? string.Empty : LogMaskModule.MaskCommand(this, command);

			if (LastReplies == null) {
				LastReplies = new List<FtpReply>(5) {
					reply
				};
			}
			else {
				if (LastReplies.Count > 0 && LastReplies.Count == LastReplies.Capacity) {
					LastReplies.RemoveAt(LastReplies.Count - 1);
				}
				LastReplies.Insert(0, reply);
			}

			return reply;
		}

		/// <summary>
		/// Decodes the given FTP response string into a FtpReply, separating the FTP return code and message.
		/// Returns true if the string was decoded correctly or false if it is not a standard format FTP response.
		/// </summary>
		protected static bool DecodeStringToReply(string text, ref FtpReply reply) {
			Match m = Regex.Match(text, "^(?<code>[0-9]{3}) (?<message>.*)$");
			if (m.Success) {
				reply.Code = m.Groups["code"].Value;
				reply.Message = m.Groups["message"].Value;
			}
			return m.Success;
		}

	}
}
