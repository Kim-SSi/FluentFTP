using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Xunit;

namespace FluentFTP.Tests.Unit {
	public class TimeoutTests : IAsyncLifetime {

		private const int TimeoutMillis = 500;
		private readonly TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
		private readonly List<TcpClient> connections = new List<TcpClient>();
		private int Port => ((IPEndPoint)listener.LocalEndpoint).Port;

		public async Task InitializeAsync() {
			try {
				await FillQueueAsync();
			}
			catch {
				await DisposeAsync();
				throw;
			}
		}

		private async Task FillQueueAsync() {
			// Fill the accept queue so the next TCP connect stays pending.
			// The effective backlog varies by OS.
			listener.Start(1);
			for (int i = 0; i < 8; i++) {
				var connection = new TcpClient();
				connections.Add(connection);
				using var probe = new CancellationTokenSource(200);
				try {
					await connection.ConnectAsync(IPAddress.Loopback, Port, probe.Token);
				}
				catch (OperationCanceledException) when (i > 0 && probe.IsCancellationRequested) {
					return;
				}
			}

			Assert.Fail("Could not fill the loopback listener's accept queue.");
		}

		public Task DisposeAsync() {
			listener.Stop();
			foreach (var connection in connections) {
				connection.Dispose();
			}
			return Task.CompletedTask;
		}

		[Fact]
		public void ConnectTimeout() {
			using var client = new FtpClient("127.0.0.1", Port);
			client.Config.ConnectTimeout = TimeoutMillis;
			var timer = Stopwatch.StartNew();
			Assert.Throws<TimeoutException>(() => client.Connect());
			Assert.InRange(timer.ElapsedMilliseconds, TimeoutMillis - 50, TimeoutMillis + 2500);
		}

		[Fact]
		public async Task ConnectTimeoutAsync() {
			await using var client = new AsyncFtpClient("127.0.0.1", Port);
			client.Config.ConnectTimeout = TimeoutMillis;
			var timer = Stopwatch.StartNew();
			await Assert.ThrowsAsync<TimeoutException>(() => client.Connect());
			Assert.InRange(timer.ElapsedMilliseconds, TimeoutMillis - 50, TimeoutMillis + 2500);
		}

		[Fact]
		public async Task ConnectTimeoutAsyncCancel() {
			await using var client = new AsyncFtpClient("127.0.0.1", Port);
			client.Config.ConnectTimeout = TimeoutMillis;
			using var cancel = new CancellationTokenSource(100);
			var error = await Assert.ThrowsAnyAsync<OperationCanceledException>(() => client.Connect(cancel.Token));
			Assert.True(cancel.IsCancellationRequested);
			Assert.Equal(cancel.Token, error.CancellationToken);
		}
	}
}
