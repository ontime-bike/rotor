using System.Collections.Concurrent;
using System.Net;
using Grpc.Core;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Server.Kestrel.Core;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Rotor.Core.Cluster;
using Rotor.Transport.Grpc;
using Rotor.Transport.Grpc.Cluster.V1;

namespace Rotor.Integration.Tests;

public sealed class PeerGrantTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(10);

    [Fact]
    public async Task AGrantArrivingJustBeforeAPeerIsAskedAgainIsUsed()
    {
        var peer = new FakePeer();
        var port = TestHost.FreePort();
        var builder = WebApplication.CreateBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
            kestrel.Listen(IPAddress.Loopback, port, listen => listen.Protocols = HttpProtocols.Http2));
        builder.Services.AddGrpc();
        builder.Services.AddSingleton(peer);
        await using var server = builder.Build();
        server.MapGrpcService<FakePeer>();
        await server.StartAsync();

        // The second look at the peers is the one that comes before asking them again.
        var locator = new HookedLocator($"http://127.0.0.1:{port}", peer.GrantFirstRequest);
        using var local = new GrpcTaskDispatcher(TimeProvider.System);
        using var dispatcher = new ClusterTaskDispatcher(local, locator, TimeProvider.System);
        using var cancellation = new CancellationTokenSource(Timeout);

        Assert.Equal(5, await dispatcher.ReserveAsync(QueueDefaults.Queue, 10, cancellation.Token));
        Assert.Single(peer.Wanted);
    }

    private sealed class HookedLocator(string peer, Action secondLook) : IPartitionLocator
    {
        private int _looks;

        public IReadOnlyList<string> Peers
        {
            get
            {
                if (++_looks == 2)
                {
                    secondLook();
                }

                return [peer];
            }
        }

        public string? AddressOf(int partitionId) => null;

        public Task RefreshAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class FakePeer : RotorCluster.RotorClusterBase
    {
        private readonly TaskCompletionSource _givenBack = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private IServerStreamWriter<CapacityGrant>? _grants;

        public ConcurrentQueue<CapacityRequest> Wanted { get; } = new();

        /// <summary>Returns once the caller has read the grant.</summary>
        public void GrantFirstRequest()
        {
            Assert.True(Wanted.TryPeek(out var want));
            _grants!.WriteAsync(new CapacityGrant { Id = want.Id, Count = 5 }).GetAwaiter().GetResult();

            // Grants are read in order and an unknown one is given back, which shows the first has been read.
            _grants.WriteAsync(new CapacityGrant { Id = -1, Count = 1 }).GetAwaiter().GetResult();
            Assert.True(_givenBack.Task.Wait(Timeout));
        }

        public override async Task Relay(
            IAsyncStreamReader<RelayRequest> requestStream,
            IServerStreamWriter<CapacityGrant> responseStream,
            ServerCallContext context)
        {
            _grants = responseStream;
            await foreach (var request in requestStream.ReadAllAsync(context.CancellationToken))
            {
                if (request.MessageCase == RelayRequest.MessageOneofCase.Want)
                {
                    Wanted.Enqueue(request.Want);
                }
                else if (request.MessageCase == RelayRequest.MessageOneofCase.GiveBack)
                {
                    _givenBack.TrySetResult();
                }
            }
        }
    }
}
