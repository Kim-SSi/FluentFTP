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
		[InlineData(false, FtpRemoteExists.NoCheck, 0)]
		[InlineData(true, FtpRemoteExists.NoCheck, 0)]
		[InlineData(false, FtpRemoteExists.NoCheck, 2)]
		[InlineData(true, FtpRemoteExists.NoCheck, 2)]
		[InlineData(false, FtpRemoteExists.ResumeNoCheck, 2)]
		[InlineData(true, FtpRemoteExists.ResumeNoCheck, 2)]
		[InlineData(false, FtpRemoteExists.AddToEndNoCheck, 2)]
		[InlineData(true, FtpRemoteExists.AddToEndNoCheck, 2)]
		[InlineData(false, FtpRemoteExists.Resume, 2)]
		[InlineData(true, FtpRemoteExists.Resume, 2)]
		[InlineData(false, FtpRemoteExists.AddToEnd, 2)]
		[InlineData(true, FtpRemoteExists.AddToEnd, 2)]
		public async Task AppendsOnlyMissingBytesAfterReset(bool asynchronous, FtpRemoteExists mode, int saved) {
			var prefix = mode == FtpRemoteExists.NoCheck ? Array.Empty<byte>() : Payload[..3];
			var expected = mode is FtpRemoteExists.AddToEndNoCheck or FtpRemoteExists.AddToEnd ? prefix.Concat(Payload).ToArray() : Payload;
			await CheckRecovery(asynchronous, mode, prefix, saved, prefix.Length + saved, expected);
		}

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task AbortedInPlaceOverwriteDoesNotAppendToOldFile(bool asynchronous) =>
			CheckRecovery(asynchronous, FtpRemoteExists.OverwriteInPlace, new byte[] { 9, 8, 7 }, 0, 3, null);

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
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 2, 2, null, ascii: ascii, seekable: ascii);

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task StopsAfterSecondReset(bool asynchronous) =>
			CheckRecovery(asynchronous, FtpRemoteExists.NoCheck, Array.Empty<byte>(), 2, 2, null, resets: 2);

		private static async Task CheckRecovery(bool asynchronous, FtpRemoteExists mode, byte[] prefix, int saved,
			int? recoverySize, byte[]? expected, int resets = 1, bool ascii = false, bool seekable = true) {
			using var stored = new MemoryStream();
			stored.Write(prefix);
			using var reset = new SemaphoreSlim(0);
			var commands = new List<string>();
			int sizeQueries = 0;
			var options = new TestOptions {
				SizeResponse = prefix.Length,
				AsciiSizeResponse = "213 4",
				OnSize = () => sizeQueries++,
				OnUploadData = async (command, data, socket, token) => {
					commands.Add(command);
					if (commands.Count <= resets) {
						// The client wrote four bytes, but the server may have persisted fewer.
						var chunk = new byte[4];
						await data.ReadExactlyAsync(chunk, token);
						stored.Write(chunk, 0, saved);
						socket.LingerState = new LingerOption(true, 0);
					}
					else {
						await data.CopyToAsync(stored, token);
					}
				}
			};
			options.OnAfterData = async (writer, _, _) => {
				if (commands.Count <= resets) {
					options.SizeResponse = recoverySize;
					await writer.WriteLineAsync("426 Aborted");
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
				client.Config.TransferChunkSize = 4;
				if (ascii) client.Config.UploadDataType = FtpDataType.ASCII;
				using var source = seekable ? new MemoryStream(Payload) : new NonSeekableSource();
				var progress = new WaitForReset(reset, resets, token);
				var status = client is AsyncFtpClient ac
					? await ac.UploadStream(source, "/file", mode, progress: progress, token: token)
					: ((FtpClient)client).UploadStream(source, "/file", mode, progress: progress.Report);
				Assert.Equal(expected == null ? FtpStatus.Failed : FtpStatus.Success, status);
				if (expected != null) {
					Assert.Equal("226", client.LastReply.Code);
					Assert.Equal(100, progress.Last!.Progress);
					Assert.Equal(Payload.Length, progress.Last.TransferredBytes);
				}
			});
			bool inPlace = mode == FtpRemoteExists.OverwriteInPlace;
			Assert.Equal(prefix.Length == 0 || inPlace ? "STOR /file" : "APPE /file", commands[0]);
			if (inPlace) Assert.Equal(prefix, stored.ToArray());
			Assert.Equal(expected != null || resets == 2 ? 2 : 1, commands.Count);
			if (commands.Count == 2) Assert.Equal("APPE /file", commands[1]);
			int initialQueries = mode switch {
				FtpRemoteExists.NoCheck or FtpRemoteExists.OverwriteInPlace => 0,
				FtpRemoteExists.Resume or FtpRemoteExists.AddToEnd => 2,
				_ => 1
			};
			Assert.Equal(initialQueries + (ascii || !seekable || inPlace ? 0 : 1), sizeQueries);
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
