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
		[InlineData(false, false)]
		[InlineData(true, false)]
		[InlineData(false, true)]
		[InlineData(true, true)]
		public async Task ProxyNegotiationDoesNotCountAsUploadedData(bool asynchronous, bool append) {
			Assert.Equal(0, await new LoopbackDownload().UploadPosition(asynchronous, append));
		}

		[Theory]
		[InlineData(false, FtpRemoteExists.Skip)]
		[InlineData(true, FtpRemoteExists.Skip)]
		[InlineData(false, FtpRemoteExists.Overwrite)]
		[InlineData(true, FtpRemoteExists.Overwrite)]
		public async Task BinaryUploadChecksExistingFileInBinaryMode(bool asynchronous, FtpRemoteExists mode) {
			bool ascii = false;
			bool? firstSizeInAscii = null;
			var options = new TestOptions {
				SizeResponse = 3,
				AsciiSizeResponse = "550 SIZE requires TYPE I",
				OnType = (command, _) => {
					ascii = command == "TYPE A";
					return Task.FromResult("200 OK");
				},
				OnSize = () => firstSizeInAscii ??= ascii,
				ExpectedUpload = Payload,
				Replies = "226 Complete"
			};
			await RunTest(asynchronous, options, async (client, _, token) => {
				if (client is AsyncFtpClient asyncClient) await asyncClient.Execute("TYPE A", token);
				else ((FtpClient)client).Execute("TYPE A");
				using var source = new MemoryStream(Payload);
				var status = client is AsyncFtpClient ac
					? await ac.UploadStream(source, "/file", mode, token: token)
					: ((FtpClient)client).UploadStream(source, "/file", mode);
				Assert.False(firstSizeInAscii);
				Assert.Equal(mode == FtpRemoteExists.Skip ? FtpStatus.Skipped : FtpStatus.Success, status);
			});
		}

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
	}
}
