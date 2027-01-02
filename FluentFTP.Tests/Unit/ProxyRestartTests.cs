using System.Threading.Tasks;
using Xunit;

namespace FluentFTP.Tests.Unit {
	public class ProxyRestartTests {
		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public async Task RejectedRestartClosesDataTunnel(bool asynchronous) {
			var server = new LoopbackDownload { RejectRestart = true };
			await server.Run(asynchronous, restart: 4);
			Assert.Contains("REST 4", server.Commands);
			Assert.DoesNotContain("RETR /file", server.Commands);
		}

		[Theory]
		[InlineData(false, null)]
		[InlineData(true, null)]
		[InlineData(false, 16)]
		[InlineData(true, 16)]
		public async Task RestartUsesRequestedOffsetWhenSizeIsUnavailableOrLarger(bool asynchronous, int? size) {
			var server = new LoopbackDownload { Size = size };
			var result = await server.Run(asynchronous, restart: 4);

			Assert.Contains("SIZE /file", server.Commands);
			Assert.Equal("REST 4", Assert.Single(server.Commands, cmd => cmd.StartsWith("REST ")));
			Assert.Equal(server.Payload[4..], result);
		}

		[Theory]
		[InlineData(false, 4)]
		[InlineData(true, 4)]
		[InlineData(false, 3)]
		[InlineData(true, 3)]
		public async Task RestartAtOrBeyondKnownEndOmitsRest(bool asynchronous, int size) {
			var server = new LoopbackDownload { Size = size };
			await server.Run(asynchronous, restart: 4);

			Assert.Contains("SIZE /file", server.Commands);
			Assert.DoesNotContain(server.Commands, cmd => cmd.StartsWith("REST "));
		}
	}
}
