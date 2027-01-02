using System.IO;
using System.Threading.Tasks;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
	public class DownloadTypeTests {
		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public Task ResumeUsesBinarySizeBeforeSkippingExistingFile(bool asynchronous) =>
			RunTest(asynchronous, new TestOptions {
				SizeResponse = Payload.Length, AsciiSizeResponse = "213 4", Replies = "226 Complete",
				OnRest = (offset, writer) => {
					Assert.Equal(4, offset);
					return writer.WriteLineAsync("350 Restarting");
				},
				OnDownloadData = (data, _, _, _, token) => data.WriteAsync(Payload, 4, Payload.Length - 4, token)
			}, async (client, _, token) => {
				var path = Path.GetTempFileName();
				try {
					File.WriteAllBytes(path, Payload[..4]);
					if (client is AsyncFtpClient ac) {
						await ac.Execute("TYPE A", token);
						Assert.Equal(FtpStatus.Success, await ac.DownloadFile(path, "/file", FtpLocalExists.Resume, token: token));
					}
					else {
						var sync = (FtpClient)client;
						sync.Execute("TYPE A");
						Assert.Equal(FtpStatus.Success, sync.DownloadFile(path, "/file", FtpLocalExists.Resume));
					}
					Assert.Equal(Payload, File.ReadAllBytes(path));
				}
				finally {
					File.Delete(path);
				}
			});

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public async Task BinaryDownloadSetsTypeBeforeSizeWithProgress(bool asynchronous) {
			bool queriedSize = false;
			await RunTest(asynchronous, new TestOptions {
				SizeResponse = Payload.Length,
				AsciiSizeResponse = "213 4",
				OnSize = () => queriedSize = true,
				Replies = "226 Complete"
			}, async (client, progress, token) => {
				if (client is AsyncFtpClient ac) await ac.Execute("TYPE A", token);
				else ((FtpClient)client).Execute("TYPE A");

				Assert.Equal(Payload, await DownloadBytes(client, token, progress));
			});
			Assert.True(queriedSize);
		}
	}
}
