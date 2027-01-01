using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using k8s;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Rotor.Cluster.Distributed;

namespace Rotor.Integration.Tests;

public sealed class KubernetesClusterStoreTests : IAsyncLifetime
{
    private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(15);
    private static readonly ClusterNode A = new("node-a", "http://a:8082");
    private static readonly ClusterNode B = new("node_B.Host", "http://b:8082");

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero));
    private FakeLeaseApi _api = null!;

    public async Task InitializeAsync() => _api = await FakeLeaseApi.StartAsync();

    public async Task DisposeAsync() => await _api.DisposeAsync();

    [Fact]
    public async Task AHeldLeaseCannotBeAcquiredAndIsListedWithItsOwner()
    {
        var first = Store();
        var second = Store();

        var lease = await first.TryAcquireAsync(3, A, Ttl, default);

        Assert.NotNull(lease);
        Assert.Null(await second.TryAcquireAsync(3, B, Ttl, default));
        Assert.Equal(A, Assert.Single(await second.GetOwnersAsync(default), o => o.Key == 3).Value);
    }

    [Fact]
    public async Task ALeaseExpiresOnlyAfterItWasSeenUnchangedForItsDuration()
    {
        var first = Store();
        var second = Store();
        var lease = (await first.TryAcquireAsync(0, A, Ttl, default))!;
        Assert.Single(await second.GetOwnersAsync(default));

        _time.Advance(Ttl - TimeSpan.FromSeconds(1));
        Assert.True(await lease.RenewAsync(default));
        Assert.Single(await second.GetOwnersAsync(default));
        _time.Advance(Ttl);
        Assert.Null(await second.TryAcquireAsync(0, B, Ttl, default));

        _time.Advance(TimeSpan.FromSeconds(1));
        Assert.Empty(await second.GetOwnersAsync(default));
        var taken = await second.TryAcquireAsync(0, B, Ttl, default);

        Assert.Equal(lease.Epoch + 1, taken!.Epoch);
        Assert.False(await lease.RenewAsync(default));
        await lease.ReleaseAsync(default);
        Assert.Equal(B, (await first.GetOwnersAsync(default))[0]);
    }

    [Fact]
    public async Task AReleasedLeaseIsFreeAtOnceAndALateRenewalDoesNotTakeItBack()
    {
        var first = Store();
        var second = Store();
        var lease = (await first.TryAcquireAsync(0, A, Ttl, default))!;

        await lease.ReleaseAsync(default);

        Assert.False(await lease.RenewAsync(default));
        Assert.Empty(await second.GetOwnersAsync(default));
        Assert.Equal(lease.Epoch + 1, (await second.TryAcquireAsync(0, B, Ttl, default))!.Epoch);
    }

    [Fact]
    public async Task TheFirstEpochStaysAboveThoseOfDeletedLeases()
    {
        var store = Store();
        var before = (await store.TryAcquireAsync(0, A, Ttl, default))!.Epoch;

        _api.Leases.Clear();
        _time.Advance(Ttl);

        Assert.True((await store.TryAcquireAsync(0, A, Ttl, default))!.Epoch > before + 1);
    }

    [Theory]
    [InlineData("POST")]
    [InlineData("PUT")]
    public async Task ALostRaceForALeaseYieldsNothing(string method)
    {
        var store = Store();
        if (method == "PUT")
        {
            await (await store.TryAcquireAsync(0, A, Ttl, default))!.ReleaseAsync(default);
        }

        var rival = Store();
        IPartitionLease? won = null;
        _api.Before(method, async () => won = await rival.TryAcquireAsync(0, B, Ttl, default));

        Assert.Null(await store.TryAcquireAsync(0, A, Ttl, default));
        Assert.NotNull(won);
        Assert.Equal(B, (await store.GetOwnersAsync(default))[0]);
    }

    [Fact]
    public async Task ARenewalThatOvertakesAReleaseDoesNotKeepTheLeaseHeld()
    {
        var store = Store();
        var lease = (await store.TryAcquireAsync(0, A, Ttl, default))!;
        _api.Before("PUT", async () => Assert.True(await lease.RenewAsync(default)));

        await lease.ReleaseAsync(default);

        Assert.Empty(await store.GetOwnersAsync(default));
    }

    [Fact]
    public async Task NodesAreListedUntilTheyExpireOrLeave()
    {
        var first = Store();
        var second = Store();

        Assert.Equal([A], await first.HeartbeatAsync(A, Ttl, default));
        Assert.Equal([A, B], (await second.HeartbeatAsync(B, Ttl, default)).OrderBy(n => n.Id, StringComparer.Ordinal));
        _time.Advance(Ttl + TimeSpan.FromSeconds(1));
        Assert.Equal([B], await second.HeartbeatAsync(B, Ttl, default));

        await first.HeartbeatAsync(A, Ttl, default);
        Assert.Equal(2, (await second.HeartbeatAsync(B, Ttl, default)).Count);
        await first.RemoveNodeAsync(A.Id, default);
        await first.RemoveNodeAsync(A.Id, default);
        Assert.Equal([B], await second.HeartbeatAsync(B, Ttl, default));
    }

    [Fact]
    public async Task LongDeadNodesAreDeletedAndOtherClustersAreNotSeen()
    {
        var store = Store();
        await store.HeartbeatAsync(A, Ttl, default);
        await Store("other").HeartbeatAsync(B, Ttl, default);

        Assert.Equal([A], await store.HeartbeatAsync(A, Ttl, default));
        await store.HeartbeatAsync(B, Ttl, default);
        _time.Advance(TimeSpan.FromMinutes(11));
        await store.HeartbeatAsync(A, Ttl, default);

        Assert.Equal(["other", "rotor"], _api.Leases.Values
            .Select(l => (string)l["metadata"]!["labels"]!["rotor.io/cluster"]!).Order());
    }

    private KubernetesClusterStore Store(string prefix = "rotor") =>
        new(new Kubernetes(new KubernetesClientConfiguration { Host = _api.Url }), "test", prefix, _time);

    /// <summary>The Lease endpoints of the API server, with its resourceVersion checks.</summary>
    private sealed class FakeLeaseApi(WebApplication app) : IAsyncDisposable
    {
        private const string Route = "/apis/coordination.k8s.io/v1/namespaces/test/leases";

        private readonly Lock _gate = new();
        private long _version;
        private (string Method, Func<Task> Action)? _before;

        public ConcurrentDictionary<string, JsonNode> Leases { get; } = new();

        public string Url => app.Services.GetRequiredService<IServer>()
            .Features.Get<IServerAddressesFeature>()!.Addresses.Single();

        /// <summary>Runs <paramref name="action"/> ahead of the next request with this method.</summary>
        public void Before(string method, Func<Task> action) => _before = (method, action);

        public static async Task<FakeLeaseApi> StartAsync()
        {
            var builder = WebApplication.CreateSlimBuilder();
            builder.Configuration.Sources.Clear();
            builder.Logging.ClearProviders();
            var app = builder.Build();
            app.Urls.Add("http://127.0.0.1:0");
            var api = new FakeLeaseApi(app);
            app.Use(async (context, next) =>
            {
                if (api._before is { } before && before.Method == context.Request.Method)
                {
                    api._before = null;
                    await before.Action();
                }

                await next(context);
            });
            app.MapGet(Route, api.List);
            app.MapGet(Route + "/{name}", (string name) =>
                api.Leases.TryGetValue(name, out var lease) ? Json(lease) : Results.StatusCode(404));
            app.MapPost(Route, async (HttpRequest request) => api.Create(await ReadAsync(request)));
            app.MapPut(Route + "/{name}", async (string name, HttpRequest request) =>
                api.Replace(name, await ReadAsync(request)));
            app.MapPatch(Route + "/{name}", async (string name, HttpRequest request) =>
                api.Patch(name, await ReadAsync(request)));
            app.MapDelete(Route + "/{name}", (string name) =>
                api.Leases.TryRemove(name, out _) ? Json(new JsonObject()) : Results.StatusCode(404));
            await app.StartAsync();
            return api;
        }

        public async ValueTask DisposeAsync() => await app.DisposeAsync();

        private static async Task<JsonNode> ReadAsync(HttpRequest request) =>
            (await JsonNode.ParseAsync(request.Body))!;

        private static IResult Json(JsonNode node) => Results.Text(node.ToJsonString(), "application/json");

        private IResult List(string labelSelector)
        {
            var wanted = labelSelector.Split(',').Select(p => p.Split('='));
            var items = Leases.Values
                .Where(l => wanted.All(w => (string?)l["metadata"]!["labels"]?[w[0]] == w[1]))
                .Select(l => l.DeepClone());
            return Json(new JsonObject { ["items"] = new JsonArray(items.ToArray()) });
        }

        private IResult Create(JsonNode lease)
        {
            lock (_gate)
            {
                var name = (string)lease["metadata"]!["name"]!;
                return Leases.ContainsKey(name) ? Results.StatusCode(409) : Store(name, lease);
            }
        }

        private IResult Replace(string name, JsonNode lease)
        {
            lock (_gate)
            {
                if (!Leases.TryGetValue(name, out var current))
                {
                    return Results.StatusCode(404);
                }

                return (string?)lease["metadata"]!["resourceVersion"] == (string?)current["metadata"]!["resourceVersion"]
                    ? Store(name, lease)
                    : Results.StatusCode(409);
            }
        }

        // The store only patches with whole sections, so replacing them is what a merge patch does.
        private IResult Patch(string name, JsonNode patch)
        {
            lock (_gate)
            {
                return Leases.ContainsKey(name) ? Store(name, patch) : Results.StatusCode(404);
            }
        }

        private IResult Store(string name, JsonNode lease)
        {
            lease["metadata"]!["resourceVersion"] = (++_version).ToString();
            Leases[name] = lease;
            return Json(lease);
        }
    }
}
