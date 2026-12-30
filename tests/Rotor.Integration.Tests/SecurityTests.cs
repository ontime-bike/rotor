using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.DependencyInjection;
using Rotor.Client;
using Rotor.Cluster.Distributed;
using Rotor.Core.Cluster;
using Rotor.Core.Storage;
using Rotor.Transport.Grpc;
using Rotor.Transport.Grpc.V1;
using GrpcClient = Rotor.Transport.Grpc.V1.Rotor.RotorClient;
using ClusterClient = Rotor.Transport.Grpc.Cluster.V1.RotorCluster.RotorClusterClient;

namespace Rotor.Integration.Tests;

public sealed class SecurityTests : IDisposable
{
    private const string ClientToken = "client-token";
    private const string ClusterToken = "cluster-token";

    private readonly string _directory = Directory.CreateTempSubdirectory("rotor-certs-").FullName;
    private readonly SharedStorage _storage = new();
    private readonly InMemoryClusterStore _cluster = new(TimeProvider.System);

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Fact]
    public async Task EachListenerServesOnlyItsOwnService()
    {
        var (node, internalAddress) = await StartNodeAsync("a", "http");
        await using var _ = node;
        using var internalChannel = GrpcChannel.ForAddress(internalAddress);

        await ExpectAsync(StatusCode.Unimplemented, () => AckAsync(new ClusterClient(node.Channel)));
        await ExpectAsync(StatusCode.Unimplemented, () => EnqueueAsync(new GrpcClient(internalChannel), "task"));
        await AckAsync(new ClusterClient(internalChannel));
    }

    [Fact]
    public async Task ClientCallsNeedTheClientToken()
    {
        await using var host = await TestHost.StartAsync($"--Rotor:Security:Client:Token={ClientToken}");

        foreach (var token in new[] { null, "wrong", ClusterToken })
        {
            using var channel = Connect(host.Address, new ClusterCredentials { Token = token });
            var client = new GrpcClient(channel);
            await ExpectAsync(StatusCode.Unauthenticated, () => EnqueueAsync(client, "task"));
            await ExpectAsync(StatusCode.Unauthenticated, async () =>
            {
                using var call = client.Consume();
                await call.ResponseStream.MoveNext(default);
            });
        }

        using var authorized = Connect(host.Address, new ClusterCredentials { Token = ClientToken });
        await EnqueueAsync(new GrpcClient(authorized), "task");
    }

    [Theory]
    [InlineData("Bearer client-token", true)]
    [InlineData("bearer client-token", true)]
    [InlineData("BEARER    client-token", true)]
    [InlineData("Bearerclient-token", false)]
    [InlineData("Bearer Client-Token", false)]
    [InlineData("Bearer client-token extra", false)]
    [InlineData("Basic client-token", false)]
    [InlineData("client-token", false)]
    [InlineData("Bearer ", false)]
    public async Task TheBearerSchemeFollowsHttpRules(string authorization, bool accepted)
    {
        await using var host = await TestHost.StartAsync($"--Rotor:Security:Client:Token={ClientToken}");

        async Task CallAsync() => await host.Client.EnqueueAsync(
            new EnqueueRequest { Queue = QueueDefaults.Queue, Tasks = { new NewTask { TaskId = "task" } } },
            new Metadata { { "authorization", authorization } });

        if (accepted)
        {
            await CallAsync();
        }
        else
        {
            await ExpectAsync(StatusCode.Unauthenticated, CallAsync);
        }
    }

    [Fact]
    public async Task ClusterCallsNeedTheClusterToken()
    {
        var (node, internalAddress) = await StartNodeAsync("a", "http",
            $"--Rotor:Security:Client:Token={ClientToken}", $"--Rotor:Security:Cluster:Token={ClusterToken}");
        await using var _ = node;

        foreach (var token in new[] { null, "wrong", ClientToken })
        {
            using var channel = Connect(internalAddress, new ClusterCredentials { Token = token });
            var client = new ClusterClient(channel);
            await ExpectAsync(StatusCode.Unauthenticated, () => AckAsync(client));
            await ExpectAsync(StatusCode.Unauthenticated, async () =>
            {
                using var call = client.Relay();
                await call.ResponseStream.MoveNext(default);
            });
        }

        using var authorized = Connect(internalAddress, new ClusterCredentials { Token = ClusterToken });
        await AckAsync(new ClusterClient(authorized));
    }

    [Fact]
    public async Task NodesForwardAndRelayOverMutualTlsWithTokens()
    {
        var ca = CreateAuthority("ca");
        var server = Issue(ca, "node");
        var stranger = Issue(CreateAuthority("other-ca"), "stranger");
        var caPath = Path.Combine(_directory, "ca.crt");
        string[] settings =
        [
            $"--Kestrel:Endpoints:Grpc:Certificate:Path={server.Certificate}",
            $"--Kestrel:Endpoints:Grpc:Certificate:KeyPath={server.Key}",
            $"--Kestrel:Endpoints:Internal:Certificate:Path={server.Certificate}",
            $"--Kestrel:Endpoints:Internal:Certificate:KeyPath={server.Key}",
            $"--Rotor:Security:Client:Token={ClientToken}",
            $"--Rotor:Security:Client:ClientCaPath={caPath}",
            $"--Rotor:Security:Cluster:Token={ClusterToken}",
            $"--Rotor:Security:Cluster:CaPath={caPath}",
            $"--Rotor:Security:Cluster:CertificatePath={server.Certificate}",
            $"--Rotor:Security:Cluster:KeyPath={server.Key}",
            "--Rotor:Security:Cluster:RequireClientCertificate=true"
        ];
        var (a, aInternal) = await StartNodeAsync("a", "https", settings);
        await using var _ = a;
        var (b, _) = await StartNodeAsync("b", "https", settings);
        await using var __ = b;
        await EventuallyAsync(() => a.Node.OwnedPartitions.Count == 2 && b.Node.OwnedPartitions.Count == 2);

        var credentials = new ClusterCredentials
        {
            Token = ClientToken,
            CaPath = caPath,
            CertificatePath = server.Certificate,
            KeyPath = server.Key
        };
        using var channel = Connect(a.Address.Replace("http:", "https:"), credentials);
        var client = new GrpcClient(channel);
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        using var consumer = client.Consume(cancellationToken: deadline.Token);
        await consumer.RequestStream.WriteAsync(new ConsumeRequest
        {
            Subscribe = new Subscribe { Queue = QueueDefaults.Queue, Consumer = "test", MaxInFlight = 1 }
        });

        // The task is forwarded to its owner, relayed back to the consumer, and its ack forwarded again.
        var id = Enumerable.Range(0, 1000).Select(i => $"task-{i}").First(b.Node.Owns);
        await EnqueueAsync(client, id);
        Assert.True(await consumer.ResponseStream.MoveNext(default));
        var task = Assert.Single(consumer.ResponseStream.Current.Tasks);
        Assert.Equal(id, task.TaskId);
        await consumer.RequestStream.WriteAsync(new ConsumeRequest
        {
            Acks = new AckBatch { Acks = { TestConsumer.Complete(task) } }
        });
        Assert.True(await consumer.ResponseStream.MoveNext(default));
        Assert.Equal(AckStatus.Accepted, Assert.Single(consumer.ResponseStream.Current.Results).Status);

        foreach (var (certificate, key) in new[] { (default(string), default(string)), (stranger.Certificate, stranger.Key) })
        {
            using var rejected = Connect(aInternal, new ClusterCredentials
            {
                Token = ClusterToken,
                CaPath = caPath,
                CertificatePath = certificate,
                KeyPath = key
            });
            await ExpectRefusedAsync(() => AckAsync(new ClusterClient(rejected)));

            using var rejectedClient = Connect(a.Address.Replace("http:", "https:"), new ClusterCredentials
            {
                Token = ClientToken,
                CaPath = caPath,
                CertificatePath = certificate,
                KeyPath = key
            });
            await ExpectRefusedAsync(() => EnqueueAsync(new GrpcClient(rejectedClient), "task"));
        }
    }

    [Fact]
    public async Task ClientCertificatesAreSentWithTheirIntermediates()
    {
        // Names of their own keep the intermediate from being found in a certificate store.
        var root = CreateAuthority("ca");
        using var intermediate = CreateIntermediate(root, $"intermediate-{Guid.NewGuid():N}");
        var server = Issue(root, "node");
        var client = Issue(intermediate, "client");
        File.AppendAllText(client.Certificate, "\n" + intermediate.ExportCertificatePem());
        var (node, internalAddress) = await StartNodeAsync("a", "https", MutualTls(server));
        await using var _ = node;

        using var channel = Connect(internalAddress, new ClusterCredentials
        {
            CaPath = Path.Combine(_directory, "ca.crt"),
            CertificatePath = client.Certificate,
            KeyPath = client.Key
        });

        await AckAsync(new ClusterClient(channel));
    }

    [Theory]
    [InlineData("--Rotor:Security:Client:ClientCaPath=")]
    [InlineData("--Rotor:Security:Cluster:CaPath=")]
    public async Task CertificatesAreRefusedOnPlaintext(string setting)
    {
        using var ca = CreateAuthority("ca");
        var path = Path.Combine(_directory, "ca.crt");

        await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            var (node, _) = await StartNodeAsync("a", "http", setting + path);
            await node.DisposeAsync();
        });
    }

    [Theory]
    [InlineData("Grpc", "AllowCertificate")]
    [InlineData("Grpc", "NoCertificate")]
    [InlineData("Internal", "AllowCertificate")]
    [InlineData("Internal", "delaycertificate")]
    public async Task ServerNamesCannotMakeCertificatesOptional(string endpoint, string mode)
    {
        var ca = CreateAuthority("ca");
        var server = Issue(ca, "node");

        var exception = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
        {
            var (node, _) = await StartNodeAsync("a", "https",
                [.. MutualTls(server), $"--Kestrel:Endpoints:{endpoint}:Sni:*:ClientCertificateMode={mode}"]);
            await node.DisposeAsync();
        });

        Assert.Contains($"{endpoint}:Sni:*:ClientCertificateMode", exception.Message);
    }

    [Fact]
    public async Task ServerNamesKeepRequiringCertificates()
    {
        var ca = CreateAuthority("ca");
        var server = Issue(ca, "node");
        var (node, internalAddress) = await StartNodeAsync("a", "https",
        [
            .. MutualTls(server),
            $"--Kestrel:Endpoints:Internal:Sni:*:Certificate:Path={server.Certificate}",
            $"--Kestrel:Endpoints:Internal:Sni:*:Certificate:KeyPath={server.Key}",
            "--Kestrel:Endpoints:Internal:Sni:*:ClientCertificateMode=RequireCertificate"
        ]);
        await using var _ = node;
        var caPath = Path.Combine(_directory, "ca.crt");

        using var anonymous = Connect(internalAddress, new ClusterCredentials { CaPath = caPath });
        await ExpectRefusedAsync(() => AckAsync(new ClusterClient(anonymous)));

        using var known = Connect(internalAddress, new ClusterCredentials
        {
            CaPath = caPath,
            CertificatePath = server.Certificate,
            KeyPath = server.Key
        });
        await AckAsync(new ClusterClient(known));
    }

    [Fact]
    public async Task TheClientSdkAuthenticatesOverMutualTls()
    {
        var ca = CreateAuthority("ca");
        var server = Issue(ca, "node");
        var caPath = Path.Combine(_directory, "ca.crt");
        var port = TestHost.FreePort();
        await using var host = await TestHost.StartAsync(
            null,
            port,
            $"--Kestrel:Endpoints:Grpc:Url=https://127.0.0.1:{port}",
            $"--Kestrel:Endpoints:Grpc:Certificate:Path={server.Certificate}",
            $"--Kestrel:Endpoints:Grpc:Certificate:KeyPath={server.Key}",
            $"--Rotor:Security:Client:Token={ClientToken}",
            $"--Rotor:Security:Client:ClientCaPath={caPath}");

        RotorClient Sdk(string token) => new(new RotorClientOptions
        {
            Address = $"https://127.0.0.1:{port}",
            Token = token,
            CaPath = caPath,
            CertificatePath = server.Certificate,
            KeyPath = server.Key
        });

        using var client = Sdk(ClientToken);
        Assert.True(await client.EnqueueAsync(QueueDefaults.Queue, "a", "payload"u8.ToArray()));
        using var stop = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        await client.ConsumeAsync(
            QueueDefaults.Queue,
            (_, _) =>
            {
                stop.Cancel();
                return Task.FromResult(TaskResult.Complete());
            },
            cancellationToken: stop.Token);
        Assert.Null(await host.Node.GetAsync("a"));

        using var intruder = Sdk("wrong");
        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        var exception = await Assert.ThrowsAsync<RpcException>(() => intruder.ConsumeAsync(
            QueueDefaults.Queue,
            (_, _) => Task.FromResult(TaskResult.Complete()), cancellationToken: deadline.Token));
        Assert.Equal(StatusCode.Unauthenticated, exception.StatusCode);
    }

    private string[] MutualTls((string Certificate, string Key) server)
    {
        var caPath = Path.Combine(_directory, "ca.crt");
        return
        [
            $"--Kestrel:Endpoints:Grpc:Certificate:Path={server.Certificate}",
            $"--Kestrel:Endpoints:Grpc:Certificate:KeyPath={server.Key}",
            $"--Kestrel:Endpoints:Internal:Certificate:Path={server.Certificate}",
            $"--Kestrel:Endpoints:Internal:Certificate:KeyPath={server.Key}",
            $"--Rotor:Security:Client:ClientCaPath={caPath}",
            $"--Rotor:Security:Cluster:CaPath={caPath}",
            $"--Rotor:Security:Cluster:CertificatePath={server.Certificate}",
            $"--Rotor:Security:Cluster:KeyPath={server.Key}",
            "--Rotor:Security:Cluster:RequireClientCertificate=true"
        ];
    }

    private static GrpcChannel Connect(string address, ClusterCredentials credentials) =>
        new ClusterConnector(credentials).Connect(address);

    private static async Task EnqueueAsync(GrpcClient client, string id) =>
        await client.EnqueueAsync(
            new EnqueueRequest
            {
                Queue = QueueDefaults.Queue,
                Tasks = { new NewTask { TaskId = id, Payload = ByteString.CopyFromUtf8("payload") } }
            },
            deadline: DateTime.UtcNow.AddSeconds(10));

    private static async Task AckAsync(ClusterClient client) =>
        await client.AcknowledgeAsync(new Rotor.Transport.Grpc.Cluster.V1.ClusterAck { Queue = QueueDefaults.Queue, Ack = new Ack() },
            deadline: DateTime.UtcNow.AddSeconds(10));

    private static async Task ExpectAsync(StatusCode status, Func<Task> call) =>
        Assert.Equal(status, (await Assert.ThrowsAsync<RpcException>(call)).StatusCode);

    // The status of a refused certificate depends on when the alert arrives.
    private static async Task ExpectRefusedAsync(Func<Task> call) =>
        Assert.Contains(
            (await Assert.ThrowsAsync<RpcException>(call)).StatusCode,
            new[] { StatusCode.Unavailable, StatusCode.Internal });

    private static async Task EventuallyAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(30);
        while (!condition())
        {
            Assert.True(DateTime.UtcNow < deadline, "The cluster did not reach the expected state.");
            await Task.Delay(20);
        }
    }

    private async Task<(TestHost Host, string Internal)> StartNodeAsync(
        string nodeId, string scheme, params string[] settings)
    {
        var port = TestHost.FreePort();
        var address = $"{scheme}://127.0.0.1:{TestHost.FreePort()}";
        var host = await TestHost.StartAsync(
            services =>
            {
                services.AddSingleton<IRotorStorage>(_storage);
                services.AddSingleton<IClusterStore>(_cluster);
                services.AddSingleton(new DistributedOptions
                {
                    Node = new ClusterNode(nodeId, address),
                    LeaseDuration = TimeSpan.FromSeconds(2),
                    Interval = TimeSpan.FromMilliseconds(100)
                });
            },
            port,
            [
                "--Rotor:Cluster:Mode=Distributed",
                $"--Rotor:Cluster:AdvertisedAddress={address}",
                $"--Kestrel:Endpoints:Internal:Url={address}",
                $"--Kestrel:Endpoints:Grpc:Url={scheme}://127.0.0.1:{port}",
                "--Rotor:Storage:Provider=AzureBlob",
                "--Rotor:Durability:Mode=Immediate",
                .. settings
            ]);
        return (host, address);
    }

    private X509Certificate2 CreateAuthority(string name)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        var authority = request.CreateSelfSigned(DateTimeOffset.UtcNow.AddDays(-1), DateTimeOffset.UtcNow.AddDays(1));
        File.WriteAllText(Path.Combine(_directory, $"{name}.crt"), authority.ExportCertificatePem());
        return authority;
    }

    private static X509Certificate2 CreateIntermediate(X509Certificate2 authority, string name)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256);
        request.CertificateExtensions.Add(new X509BasicConstraintsExtension(true, false, 0, true));
        using var certificate = request.Create(
            authority, DateTimeOffset.UtcNow.AddHours(-2), DateTimeOffset.UtcNow.AddHours(2), [5, 6, 7, 8]);
        return certificate.CopyWithPrivateKey(key);
    }

    // Valid for the loopback address, as a server and as a client.
    private (string Certificate, string Key) Issue(X509Certificate2 authority, string name)
    {
        using var key = ECDsa.Create(ECCurve.NamedCurves.nistP256);
        var request = new CertificateRequest($"CN={name}", key, HashAlgorithmName.SHA256);
        var names = new SubjectAlternativeNameBuilder();
        names.AddIpAddress(System.Net.IPAddress.Loopback);
        request.CertificateExtensions.Add(names.Build());
        request.CertificateExtensions.Add(new X509EnhancedKeyUsageExtension(
            [new Oid("1.3.6.1.5.5.7.3.1"), new Oid("1.3.6.1.5.5.7.3.2")], false));
        using var certificate = request.Create(
            authority, DateTimeOffset.UtcNow.AddHours(-1), DateTimeOffset.UtcNow.AddHours(1), [1, 2, 3, 4]);
        var paths = (Path.Combine(_directory, $"{name}.crt"), Path.Combine(_directory, $"{name}.key"));
        File.WriteAllText(paths.Item1, certificate.ExportCertificatePem());
        File.WriteAllText(paths.Item2, key.ExportPkcs8PrivateKeyPem());
        return paths;
    }
}
