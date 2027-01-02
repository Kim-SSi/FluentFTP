using System;
using System.Threading.Tasks;
using FluentFTP.Exceptions;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
	public class DownloadRangeTests {
		private sealed class EstimatedSizeServer : FluentFTP.Servers.FtpBaseServer {
			public override bool AlwaysReadToEnd(string remotePath) => true;
		}

		[Theory]
		[InlineData(false, false, 4)]
		[InlineData(true, false, 4)]
		[InlineData(false, false, null)]
		[InlineData(true, false, null)]
		[InlineData(false, true, 4)]
		[InlineData(true, true, 4)]
		public Task EstimatedProgressUsesActualLengthAtEof(bool asynchronous, bool estimated, int? size) =>
			RunTest(asynchronous, new TestOptions {
				AdvertiseSize = true, SizeResponse = size, Replies = "226 Complete"
			}, async (client, progress, token) => {
				if (estimated) client.ServerHandler = new EstimatedSizeServer();
				else client.Config.DownloadDataType = FtpDataType.ASCII;
				client.Config.TransferChunkSize = 4;
				Assert.Equal(Payload, await DownloadBytes(client, token, progress));
				Assert.True(progress.Reports.Count > 1);
				for (int i = 0; i < progress.Reports.Count - 1; i++) {
					Assert.Equal(-1, progress.Reports[i].Progress);
					Assert.Equal(TimeSpan.Zero, progress.Reports[i].ETA);
				}
				Assert.Equal(100.0, progress.Reports[^1].Progress);
			});

		[Theory]
		[InlineData(false, 4)]
		[InlineData(true, 4)]
		[InlineData(false, 16)]
		[InlineData(true, 16)]
		[InlineData(false, null)]
		[InlineData(true, null)]
		public async Task ExplicitStopCapsDataEvenWhenSizeIsUnderstatedOrUnknown(bool asynchronous, int? size) {
			bool queriedSize = false;
			await RunTest(asynchronous, new TestOptions {
				AdvertiseSize = true,
				SizeResponse = size,
				OnSize = () => queriedSize = true,
				Replies = "426 Aborted"
			}, async (client, progress, token) => {
				client.Config.TransferChunkSize = 4;
				Assert.Equal(Payload[..12], await DownloadBytes(client, token, progress, stopPosition: 12));
				Assert.True(progress.Reports.Count >= 3);
				Assert.All(progress.Reports, report => Assert.Equal(100.0 * report.TransferredBytes / 12, report.Progress, 6));
				Assert.Equal(100.0, progress.Reports[^1].Progress);
			});
			Assert.True(queriedSize);
		}

		[Theory]
		[InlineData(false, 8, "", true)]
		[InlineData(true, 8, "", true)]
		[InlineData(false, 8, "451 Error", false)]
		[InlineData(true, 8, "550 Denied", false)]
		[InlineData(false, 16, "226 Complete", true)]
		[InlineData(true, 16, "226 Complete", true)]
		[InlineData(false, 16, "426 Aborted", false)]
		[InlineData(true, 16, "426 Aborted", false)]
		[InlineData(false, 16, "", false)]
		[InlineData(true, 16, "", false)]
		[InlineData(false, 32, "226 Complete", true)]
		[InlineData(true, 32, "226 Complete", true)]
		[InlineData(false, 32, "426 Aborted", false)]
		[InlineData(true, 32, "426 Aborted", false)]
		public Task RangeChecksServerReply(bool asynchronous, int stop, string reply, bool success) =>
			RunTest(asynchronous, new TestOptions {
				SizeResponse = Payload.Length,
				Replies = reply,
				ExpectReconnect = reply == ""
			}, async (client, progress, token) => {
				if (asynchronous && reply == "" && !success) {
					var error = await Assert.ThrowsAsync<FtpException>(() => DownloadBytes(client, token, progress, stop));
					Assert.IsType<TimeoutException>(error.InnerException);
				}
				else {
					var expected = success ? Payload[..Math.Min(stop, Payload.Length)] : null;
					Assert.Equal(expected, await DownloadBytes(client, token, progress, stop));
				}
				Assert.Equal(100.0, progress.Reports[^1].Progress);
			});

		[Theory]
		[InlineData(false, "226 Complete", true)]
		[InlineData(true, "226 Complete", true)]
		[InlineData(false, "426 Aborted", false)]
		[InlineData(true, "426 Aborted", false)]
		public Task StopBeyondUnknownSizeChecksReplyAtEof(bool asynchronous, string reply, bool success) =>
			RunTest(asynchronous, new TestOptions { Replies = reply }, async (client, progress, token) => {
				Assert.Equal(success ? Payload : null, await DownloadBytes(client, token, progress, stopPosition: 32));
				Assert.Equal(100.0, progress.Reports[^1].Progress);
			});
	}
}
