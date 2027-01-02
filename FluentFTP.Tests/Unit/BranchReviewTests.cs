using System;
using System.IO;
using System.Net.Sockets;
using System.Text;
using System.Threading.Tasks;
using Xunit;
using Xunit.Abstractions;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
    public class BranchReviewTests {
        [Theory]
        [InlineData(false)]
        [InlineData(true)]
        public Task CompletedListingIsNotReplayedOnControlReset(bool asyncMode) {
            int transfers = 0;
            return RunTest(asyncMode, new TestOptions {
                ExpectReconnect = true, CloseAfterTransfer = true, CloseOnlyFirstTransfer = true,
                Replies = "226 Complete",
                OnDownloadData = async (data, socket, reader, writer, token) => {
                    transfers++;
                    await data.WriteAsync(Encoding.ASCII.GetBytes("-rw-r--r-- 1 user user 16 Jan 10 2026 file\r\n"), token);
                    if (transfers == 1) {
                        // Finish the listing normally, then reset control instead of sending 226.
                        socket.Shutdown(SocketShutdown.Send);
                        await Task.Delay(100, token);
                        ((NetworkStream)writer.BaseStream).Socket.Close(0);
                    }
                }
            }, async (client, _, token) => {
                if (client is AsyncFtpClient ac) {
                    await Assert.ThrowsAnyAsync<IOException>(() => ac.GetListing("/", FtpListOption.ForceList, token));
                }
                else {
                    Assert.ThrowsAny<IOException>(() => ((FtpClient)client).GetListing("/", FtpListOption.ForceList));
                }
                Assert.Equal(1, transfers);
            });
        }

        private readonly ITestOutputHelper output;
        public BranchReviewTests(ITestOutputHelper output) => this.output = output;
        [Theory]
        [InlineData(false,false)]
        [InlineData(true,false)]
        [InlineData(false,true)]
        [InlineData(true,true)]
        public Task RetryListingAfterBothSocketsReset(bool asyncMode,bool text) {
            int transfers=0;
            var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return RunTest(asyncMode, new TestOptions {
                Keepalives = 1, CloseAfterTransfer = true, CloseOnlyFirstTransfer = true,
                ExpectReconnect = true, Replies="226 Transfer complete",
                OnDownloadData = async (data,socket,reader,writer,token) => {
                    transfers++;
                    if (transfers == 1) {
                        Assert.Equal("NOOP", await reader.ReadLineAsync(token));
                        ((NetworkStream)writer.BaseStream).Socket.Close(0);
                        await lost.Task.WaitAsync(TimeSpan.FromSeconds(7),token);
                        await Task.Delay(60,token);
                        socket.LingerState=new LingerOption(true,0);
                        socket.Close(0);
                    }
                    else {
                        await data.WriteAsync(Encoding.ASCII.GetBytes("-rw-r--r-- 1 user user 16 Jan 10 2026 final.txt\r\n"),token);
                    }
                }
            },async(client,_,token) => {
                client.LegacyLogger = (_,message) => {
                    if (message.Contains("Indicating connection lost (NoopDaemon)")) lost.TrySetResult();
                    if (message.Contains("Retry") || message.Contains("connection lost")) output.WriteLine(message);
                };
                try {
                    if (text) {
                        var lines = client is AsyncFtpClient ac ? await ac.ExecuteDownloadText("LIST /",token) : ((FtpClient)client).ExecuteDownloadText("LIST /");
                        Assert.Single(lines, line => line.EndsWith("final.txt"));
                    }
                    else {
                        var result = client is AsyncFtpClient ac ? await ac.GetListing("/",FtpListOption.ForceList,token) : ((FtpClient)client).GetListing("/",FtpListOption.ForceList);
                        Assert.Equal("final.txt",Assert.Single(result).Name);
                    }
                    Assert.Equal(2,transfers);
                }
                finally {output.WriteLine($"Listing attempts {transfers}, control lost {lost.Task.IsCompleted}");}
            });
        }
    }
}
