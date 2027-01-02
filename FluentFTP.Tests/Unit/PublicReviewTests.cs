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
