using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class ShortRestartReviewTests {
        private readonly ITestOutputHelper output;
        public ShortRestartReviewTests(ITestOutputHelper output) => this.output = output;

        [Theory]
        [InlineData(false,false,false)]
        [InlineData(true,false,false)]
        [InlineData(false,true,false)]
        [InlineData(true,true,false)]
        [InlineData(false,false,true)]
        [InlineData(true,false,true)]
        [InlineData(false,true,true)]
        [InlineData(true,true,true)]
        public Task ShortResume(bool asyncMode, bool bytes, bool complete) {
            int sizes=0;
            return RunTest(asyncMode,new TestOptions{
                SizeResponse=Payload.Length, OnSize=()=>sizes++,
                Replies="226 Complete",
                OnRest=(pos,w)=>{Assert.Equal(4,pos);return w.WriteLineAsync("350 Restarting");},
                OnDownloadData=(s,_,_,_,ct)=>s.WriteAsync(Payload,4,complete?12:4,ct)
            }, async (client,_,token)=>{
                using var sink=new MemoryStream();
                byte[]? actual;
                if (client is AsyncFtpClient ac) {
                    if (bytes) actual=await ac.DownloadBytes("/file",4,token:token);
                    else actual=await ac.DownloadStream(sink,"/file",4,token:token) ? sink.ToArray() : null;
                }
                else {
                    var sc=(FtpClient)client;
                    if (bytes) actual=sc.DownloadBytes(out byte[] data,"/file",4) ? data : null;
                    else actual=sc.DownloadStream(sink,"/file",4) ? sink.ToArray() : null;
                }
                output.WriteLine($"SIZE requests {sizes}, returned length {actual?.Length}, last reply {client.LastReply.Code}");
                Assert.Equal(1,sizes);
                if(complete) Assert.Equal(Payload[4..],actual);
                else Assert.Null(actual);
            });
        }

    }
}
