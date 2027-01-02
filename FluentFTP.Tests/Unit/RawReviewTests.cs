using System.Linq;
using System.Threading.Tasks;
using Xunit;
namespace FluentFTP.Tests.Unit {
    public class RawReviewTests {
        [Theory]
        [InlineData(false,3)]
        [InlineData(true,3)]
        [InlineData(false,4)]
        [InlineData(true,4)]
        public async Task OpenReadRetainsRestSuppression(bool asyncMode,int reported) {
            var server=new RawProbe { Size=reported };
            var actual=await server.Run(asyncMode,4);
            Assert.DoesNotContain(server.Commands,x=>x.StartsWith("REST "));
            Assert.Equal(1,server.Commands.Count(x=>x=="RETR /file"));
            Assert.Equal(server.Payload,actual);
        }
    }
}
