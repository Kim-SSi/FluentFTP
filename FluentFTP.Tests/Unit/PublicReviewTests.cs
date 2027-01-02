using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class PublicReviewTests {
        private readonly ITestOutputHelper output;
        public PublicReviewTests(ITestOutputHelper output) => this.output = output;

        [Theory]
        [InlineData(false,0)]
        [InlineData(true,0)]
        public Task SizeKeepalive(bool asyncMode,int order) {
            var replies=new[]{"450 File busy\r\n226 Complete","226 Complete\r\n450 File busy","450 Transfer unavailable\r\n213 16","213 16\r\n450 Transfer unavailable"};
            var probe=false;
            return RunTest(asyncMode,new TestOptions{
                Keepalives=1, KeepaliveCommand="SIZE /busy", Replies=replies[order], ReadTimeoutMs=2500,
                OnNoop=(w,_)=>{probe=true;return w.WriteLineAsync("200 NOOP OK");}
            }, async (client,_,token)=>{
                var actual=await DownloadBytes(client,token);
                output.WriteLine($"probe {probe}, returned {actual?.Length} bytes, reply {client.LastReply.Code}, connected {client.IsConnected}");
                Assert.True(probe);
                if(order<2) { Assert.Equal(Payload,actual); }
                else { Assert.Null(actual); }
                Assert.True(client.IsConnected);
            });
        }

        [Fact]
        public async Task CancellationIdentity(){
            using var source=new CancellationTokenSource();
            bool probe=false;
            await RunTest(true,new TestOptions {
                Keepalives=1, ExpectReconnect=true, ReadTimeoutMs=3500,
                OnNoop=(_,_)=>{probe=true;source.CancelAfter(150);return Task.CompletedTask;}
            },async(client,_,token)=>{
                var error=await Assert.ThrowsAnyAsync<OperationCanceledException>(()=>DownloadBytes(client,source.Token));
                output.WriteLine($"probe {probe}, caller cancelled {source.IsCancellationRequested}, exception token cancellable {error.CancellationToken.CanBeCanceled}, identity match {source.Token==error.CancellationToken}, message {error.Message}");
                Assert.True(probe && source.IsCancellationRequested);
                Assert.Equal(source.Token,error.CancellationToken);
            });
        }
    }
}
