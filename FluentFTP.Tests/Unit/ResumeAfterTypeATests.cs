using System;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class ResumeAfterTypeATests {
        private readonly ITestOutputHelper output;
        public ResumeAfterTypeATests(ITestOutputHelper output) => this.output = output;
        [Theory]
        [InlineData(false, true)]
        [InlineData(true, true)]
        [InlineData(false, false)]
        [InlineData(true, false)]
        public Task ResumeAfterTypeA(bool asyncMode, bool asciiFirst) =>
            RunTest(asyncMode, new TestOptions {
                SizeResponse = Payload.Length,
                AsciiSizeResponse = "213 20",
                OnDownloadData = (stream,_,_,_,ct) => stream.WriteAsync(Payload,4,Payload.Length-4,ct),
                Replies = "226 Complete"
            },async (client,_,token) => {
                var path = Path.GetTempFileName();
                try {
                    File.WriteAllBytes(path,Payload[..4]);
                    if (asciiFirst) {
                        if (client is AsyncFtpClient a) await a.Execute("TYPE A",token);
                        else ((FtpClient)client).Execute("TYPE A");
                    }
                    var status = client is AsyncFtpClient ac
                        ? await ac.DownloadFile(path,"/file", FtpLocalExists.Resume,token:token)
                        : ((FtpClient)client).DownloadFile(path,"/file", FtpLocalExists.Resume);
                    Assert.Equal(Payload, File.ReadAllBytes(path));
                    Assert.True(status==FtpStatus.Success,$"Saved all 16 bytes, status {status}");
                }
                finally { File.Delete(path); }
            });

    }
}
