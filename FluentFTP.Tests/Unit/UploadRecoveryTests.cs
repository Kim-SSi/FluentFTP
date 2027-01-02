using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;
using static FluentFTP.Tests.Unit.LoopbackTransfer;

namespace FluentFTP.Tests.Unit {
	public class UploadRecoveryTests {
		[Theory]
		[InlineData(false, false)]
		[InlineData(true, false)]
		[InlineData(false, true)]
		[InlineData(true, true)]
		public async Task ProxyNegotiationDoesNotCountAsUploadedData(bool asynchronous, bool append) {
			Assert.Equal(0, await new LoopbackDownload().UploadPosition(asynchronous, append));
		}
	}
}
