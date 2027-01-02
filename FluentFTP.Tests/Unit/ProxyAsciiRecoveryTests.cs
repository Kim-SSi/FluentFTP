using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class ProxyAsciiRecoveryTests {
        private readonly ITestOutputHelper output;
        public ProxyAsciiRecoveryTests(ITestOutputHelper output) => this.output = output;

        [Theory]
        [InlineData(false, true, false)]
        [InlineData(true, true, false)]
        [InlineData(false, false, false)]
        [InlineData(true, false, false)]
        [InlineData(false, true, true)]
        [InlineData(true, true, true)]
        [InlineData(false, false, true)]
        [InlineData(true, false, true)]
        public async Task ProxyAsciiRecovery(bool asyncMode, bool refuseAsciiSize, bool abortReply) {
            var server = new ProxyProbe { Size = 15, AbortReply = abortReply, UseAscii = true, DenyAsciiSize = refuseAsciiSize, ResetAfter = 4 };
            var actual = await server.Run(asyncMode, 0);
            var trace = string.Join(" | ", server.Commands.Where(c => c.StartsWith("TYPE ") || c.StartsWith("SIZE ") || c.StartsWith("REST ") || c.StartsWith("RETR ")));
            output.WriteLine($"Trace {trace}, ASCII modes {string.Join(',',server.Types)}, result {actual?.Length} bytes");
            Assert.True(actual == null || actual.SequenceEqual(server.Payload), $"Successful but wrong content ({actual?.Length} bytes vs 16), {trace}");
            Assert.NotNull(actual);
            Assert.Equal(new[] {true, true}, server.Types);
        }

    }
}
