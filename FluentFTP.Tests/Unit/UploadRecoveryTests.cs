using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
	public class UploadRecoveryTests {
		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task ResumeProgressExcludesExistingBytesEvenWithoutReset(bool asynchronous) =>
			RunTest(asynchronous, new TestOptions {
				SizeResponse = 3,
				ExpectedUpload = Payload[3..],
				Replies = "226 Complete"
			}, async (client, progress, token) => {
				using var source = new MemoryStream(Payload);
				var status = client is AsyncFtpClient ac
					? await ac.UploadStream(source, "/file", FtpRemoteExists.Resume, progress: progress, token: token)
					: ((FtpClient)client).UploadStream(source, "/file", FtpRemoteExists.Resume, progress: progress.Report);
				Assert.Equal(FtpStatus.Success, status);
				Assert.Equal(100, progress.Reports[^1].Progress);
				Assert.Equal(Payload.Length - 3, progress.Reports[^1].TransferredBytes);
			});

		[Theory]
		[InlineData(false, FtpRemoteExists.NoCheck, 0)]
		[InlineData(true, FtpRemoteExists.NoCheck, 0)]
		[InlineData(false, FtpRemoteExists.NoCheck, 2)]
		[InlineData(true, FtpRemoteExists.NoCheck, 2)]
		[InlineData(false, FtpRemoteExists.Overwrite, 4)]
		[InlineData(true, FtpRemoteExists.Overwrite, 4)]
		[InlineData(false, FtpRemoteExists.ResumeNoCheck, 2)]
		[InlineData(true, FtpRemoteExists.ResumeNoCheck, 2)]
		[InlineData(false, FtpRemoteExists.AddToEndNoCheck, 2)]
		[InlineData(true, FtpRemoteExists.AddToEndNoCheck, 2)]
		[InlineData(false, FtpRemoteExists.Resume, 2)]
		[InlineData(true, FtpRemoteExists.Resume, 2)]
		[InlineData(false, FtpRemoteExists.AddToEnd, 2)]
		[InlineData(true, FtpRemoteExists.AddToEnd, 2)]
		public async Task AppendsOnlyMissingBytesAfterReset(bool asynchronous, FtpRemoteExists mode, int saved) {
			var prefix = mode is FtpRemoteExists.NoCheck or FtpRemoteExists.Overwrite ? Array.Empty<byte>() : Payload[..3];
			var expected = mode is FtpRemoteExists.AddToEndNoCheck or FtpRemoteExists.AddToEnd ? prefix.Concat(Payload).ToArray() : Payload;
			await CheckRecovery(asynchronous, mode, prefix, saved, prefix.Length + saved, expected);
		}

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task AbortedInPlaceOverwriteDoesNotAppendToOldFile(bool asynchronous) =>
			CheckRecovery(asynchronous, FtpRemoteExists.OverwriteInPlace, new byte[] { 9, 8, 7 }, 0, 3, null);

		[Theory]
		[InlineData(false, FtpRemoteExists.AddToEndNoCheck)]
		[InlineData(true, FtpRemoteExists.AddToEndNoCheck)]
		[InlineData(false, FtpRemoteExists.ResumeNoCheck)]
		[InlineData(true, FtpRemoteExists.ResumeNoCheck)]
		[InlineData(false, FtpRemoteExists.AddToEnd)]
		[InlineData(true, FtpRemoteExists.AddToEnd)]
		[InlineData(false, FtpRemoteExists.Resume)]
		[InlineData(true, FtpRemoteExists.Resume)]
		public Task CannotRecoverWithoutAnInitialAppendSize(bool asynchronous, FtpRemoteExists mode) =>
			CheckRecovery(asynchronous, mode, new byte[] { 9, 8, 7 }, 0, 3, null, Scenario.UnknownPrefix);

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task DrainsQueuedNoopBeforeRecovery(bool asynchronous) =>
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 2, 2, Payload, Scenario.Keepalive);

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task ReconnectsAfterBothChannelsClose(bool asynchronous) =>
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 2, 2, Payload, Scenario.Reconnect);

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task DoesNotConfirmFailedFinalWriteWithEmptyAppend(bool asynchronous) =>
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 4, 8, null, Scenario.FinalWrite);

		[Theory]
		[InlineData(false, null)]
		[InlineData(true, null)]
		[InlineData(false, 15)]
		[InlineData(true, 15)]
		public Task DoesNotAppendAtAnUnverifiedOffset(bool asynchronous, int? size) =>
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 2, size, null);

		[Theory]
		[InlineData(false, FtpRemoteExists.ResumeNoCheck)]
		[InlineData(true, FtpRemoteExists.ResumeNoCheck)]
		[InlineData(false, FtpRemoteExists.AddToEndNoCheck)]
		[InlineData(true, FtpRemoteExists.AddToEndNoCheck)]
		public Task RejectsSizeBelowOriginalPrefix(bool asynchronous, FtpRemoteExists mode) =>
			CheckRecovery(asynchronous, mode, Payload[..3], 2, 1, null);

		[Theory]
		[InlineData(false, true)]
		[InlineData(true, true)]
		[InlineData(false, false)]
		[InlineData(true, false)]
		public Task SkipsRecoveryForAsciiOrNonSeekableSource(bool asynchronous, bool ascii) =>
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 2, 2, null, ascii ? Scenario.Ascii : Scenario.NonSeekable);

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task StopsAfterSecondReset(bool asynchronous) =>
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 2, 2, null, Scenario.SecondReset);

		private enum Scenario { Reset, SecondReset, UnknownPrefix, Ascii, NonSeekable, Keepalive, Reconnect, FinalWrite }

		private static async Task CheckRecovery(bool asynchronous, FtpRemoteExists mode, byte[] prefix, int saved,
			int? recoverySize, byte[]? expected, Scenario scenario = Scenario.Reset) {
			int resets = scenario == Scenario.SecondReset ? 2 : 1;
			bool unknownPrefix = scenario == Scenario.UnknownPrefix;
			bool reconnect = scenario == Scenario.Reconnect;
			using var stored = new MemoryStream();
			stored.Write(prefix);
			using var reset = new SemaphoreSlim(0);
			var commands = new List<string>();
			int sizeQueries = 0;
			// Force FileExists to fall back to an ASCII NLST before the binary SIZE.
			bool listing = mode is FtpRemoteExists.Resume or FtpRemoteExists.AddToEnd;
			var options = new TestOptions {
				Keepalives = scenario == Scenario.Keepalive ? 1 : 0,
				ExpectReconnect = reconnect,
				CloseAfterTransfer = reconnect,
				CloseOnlyFirstTransfer = reconnect,
				AdvertiseSize = true,
				SizeResponse = listing || unknownPrefix ? null : reconnect ? recoverySize : prefix.Length,
				MissingSizeResponse = listing ? "502 Try listing" : "550 No size",
				AsciiSizeResponse = "213 4",
				OnSize = () => sizeQueries++,
				OnDownloadData = (data, _, _, _, token) => data.WriteAsync("file\r\n"u8.ToArray(), token).AsTask(),
				OnUploadData = async (command, data, socket, token) => {
					commands.Add(command);
					if (commands.Count <= resets) {
						// The client wrote four bytes, but the server may have persisted fewer.
						var chunk = new byte[4];
						await data.ReadExactlyAsync(chunk, token);
						stored.Write(chunk, 0, saved);
						socket.LingerState = new LingerOption(true, 0);
						if (reconnect) {
							socket.Close(0);
							reset.Release();
						}
					}
					else {
						await data.CopyToAsync(stored, token);
					}
				}
			};
			options.OnAfterData = async (writer, reader, token) => {
				if (commands.Count == 0) {
					options.SizeResponse = unknownPrefix ? null : prefix.Length;
					await writer.WriteLineAsync("226 Listed");
				}
				else if (commands.Count <= resets) {
					options.SizeResponse = recoverySize;
					if (scenario == Scenario.Keepalive) {
						Assert.Equal("NOOP", await reader.ReadLineAsync(token));
						await writer.WriteLineAsync("426 Aborted\r\n200 OK");
					}
					else {
						await writer.WriteLineAsync("426 Aborted");
					}
					reset.Release();
				}
				else {
					await writer.WriteLineAsync("226 Complete");
				}
			};
			await RunTest(asynchronous, options, async (client, _, token) => {
				// Start in ASCII mode, where SIZE reports a different prefix length.
				if (prefix.Length > 0) {
					if (client is AsyncFtpClient asyncClient) await asyncClient.Execute("TYPE A", token);
					else ((FtpClient)client).Execute("TYPE A");
				}
				client.Config.ListingDataType = FtpDataType.ASCII;
				client.Config.TransferChunkSize = 4;
				if (scenario == Scenario.Ascii) client.Config.UploadDataType = FtpDataType.ASCII;
				var bytes = scenario == Scenario.FinalWrite ? Payload[..8] : Payload;
				using var source = scenario == Scenario.NonSeekable ? new NonSeekableSource() : new MemoryStream(bytes);
				var progress = new WaitForReset(reset, resets, token);
				var status = client is AsyncFtpClient ac
					? await ac.UploadStream(source, "/file", mode, progress: progress, token: token)
					: ((FtpClient)client).UploadStream(source, "/file", mode, progress: progress.Report);
				Assert.Equal(expected == null ? FtpStatus.Failed : FtpStatus.Success, status);
				if (expected != null) {
					Assert.Equal("226", client.LastReply.Code);
					Assert.Equal(100, progress.Last!.Progress);
					bool resume = mode is FtpRemoteExists.Resume or FtpRemoteExists.ResumeNoCheck;
					Assert.Equal(resume ? Payload.Length - prefix.Length : Payload.Length, progress.Last.TransferredBytes);
				}
			});
			bool inPlace = mode == FtpRemoteExists.OverwriteInPlace;
			bool overwrite = prefix.Length == 0 || inPlace || (unknownPrefix && listing);
			Assert.Equal(overwrite ? "STOR /file" : "APPE /file", commands[0]);
			if (inPlace || unknownPrefix) Assert.Equal(prefix, stored.ToArray());
			Assert.Equal(expected != null || resets == 2 ? 2 : 1, commands.Count);
			if (commands.Count == 2) Assert.Equal("APPE /file", commands[1]);
			int initialQueries = mode switch {
				FtpRemoteExists.NoCheck or FtpRemoteExists.OverwriteInPlace => 0,
				FtpRemoteExists.Resume or FtpRemoteExists.AddToEnd => 2,
				_ => 1
			};
			if (unknownPrefix) initialQueries++; // OpenWrite and OpenAppend check a zero length again.
			bool skipSize = inPlace || unknownPrefix || scenario is Scenario.Ascii or Scenario.NonSeekable;
			Assert.Equal(initialQueries + (skipSize ? 0 : 1), sizeQueries);
			if (expected != null) Assert.Equal(expected, stored.ToArray());
		}

		private sealed class NonSeekableSource : MemoryStream {
			public NonSeekableSource() : base(Payload) { }
			public override bool CanSeek => false;
		}

		// Hold the next write until the peer has reset the socket and sent the transfer reply.
		private sealed class WaitForReset : IProgress<FtpProgress> {
			private readonly SemaphoreSlim m_reset;
			private readonly CancellationToken m_token;
			private int m_remaining;
			public FtpProgress? Last { get; private set; }

			public WaitForReset(SemaphoreSlim reset, int count, CancellationToken token) {
				m_reset = reset;
				m_remaining = count;
				m_token = token;
			}

			public void Report(FtpProgress value) {
				Last = value;
				if (m_remaining-- > 0) m_reset.Wait(m_token);
			}
		}
	}
}
