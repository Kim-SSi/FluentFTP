using System.Threading.Tasks;
using Xunit;

namespace FluentFTP.Tests.Unit {
	public class ProxyRestartTests {
		[Theory]
		[InlineData(false, false)]
		[InlineData(true, false)]
		[InlineData(false, true)]
		[InlineData(true, true)]
		public async Task EstimatedSizeCannotSuppressProxyRestart(bool asynchronous, bool progress) {
			var server = new LoopbackDownload { Size = 4, EstimatedSize = true };
			var result = await server.Run(asynchronous, restart: 4, stop: 10, progress: progress);
			Assert.Contains("REST 4", server.Commands);
			Assert.Equal(server.Payload[4..10], result);
		}

		[Theory]
		[InlineData(false, 16)]
		[InlineData(true, 16)]
		[InlineData(false, 17)]
		[InlineData(true, 17)]
		public async Task RangeAtOrBeyondProxyEndCannotReplayFile(bool asynchronous, long restart) {
			var server = new LoopbackDownload { Size = 16 };
			Assert.Null(await server.Run(asynchronous, restart, stop: 32));
			Assert.Equal(0, server.SavedBytes);
			Assert.DoesNotContain("RETR /file", server.Commands);
			Assert.DoesNotContain(server.Commands, cmd => cmd.StartsWith("REST "));
		}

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
		[InlineData(false)]
		[InlineData(true)]
		public async Task ProxyResetAfterLastByteCannotReplayFile(bool asynchronous) {
			var server = new LoopbackDownload { Size = 16, ResetAfter = 16 };
			var result = await server.Run(asynchronous, restart: 0);
			Assert.Null(result);
			Assert.DoesNotContain("REST 16", server.Commands);
			Assert.Single(server.Commands, c => c == "RETR /file");
		}

		[Theory]
		[InlineData(false)]
		[InlineData(true)]
		public async Task ProxyRecoverySelectsBinaryBeforeSize(bool asynchronous) {
			var server = new LoopbackDownload { Size = 16, ResetAfter = 4, ChangeTypeDuringTransfer = true };
			Assert.Equal(server.Payload, await server.Run(asynchronous, restart: 0));
			Assert.Equal(2, server.Commands.FindAll(c => c == "SIZE /file").Count);
			Assert.Equal("REST 4", Assert.Single(server.Commands, c => c.StartsWith("REST ")));
		}

		[Theory]
		[InlineData(false, 16)]
		[InlineData(true, 16)]
		[InlineData(false, null)]
		[InlineData(true, null)]
		public async Task ProxyResetMidFileRestartsAtSavedOffset(bool asynchronous, int? size) {
			var server = new LoopbackDownload { Size = size, ResetAfter = 4 };
			Assert.Equal(server.Payload, await server.Run(asynchronous, restart: 0));
			// One initial lookup and one for recovery. A third SIZE could suppress REST.
			Assert.Equal(2, server.Commands.FindAll(c => c == "SIZE /file").Count);
			Assert.Equal("REST 4", Assert.Single(server.Commands, c => c.StartsWith("REST ")));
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
