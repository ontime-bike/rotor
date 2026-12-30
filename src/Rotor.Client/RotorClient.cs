using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Google.Protobuf;
using Grpc.Core;
using Grpc.Net.Client;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Proto = Rotor.Transport.Grpc.V1;

namespace Rotor.Client;

/// <summary>A connection to Rotor. Thread safe; keep one for the life of the application.</summary>
public sealed class RotorClient : IDisposable
{
    private const int MaxBatchTasks = 500;
    private const int MaxBatchBytes = 2 * 1024 * 1024;

    private readonly GrpcChannel _channel;
    private readonly Proto.Rotor.RotorClient _client;
    private readonly Metadata _headers = [];
    private readonly ILogger _logger;
    private readonly List<X509Certificate2> _certificates = [];

    public RotorClient(RotorClientOptions options)
    {
        if ((options.CaPath ?? options.CertificatePath) is not null
            && !options.Address.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            throw new ArgumentException("Certificates require an https address.", nameof(options));
        }

        if (options.Token is { Length: > 0 } token)
        {
            _headers.Add("authorization", $"Bearer {token}");
        }

        _logger = options.LoggerFactory?.CreateLogger<RotorClient>() ?? (ILogger)NullLogger.Instance;
        _channel = GrpcChannel.ForAddress(options.Address, new GrpcChannelOptions
        {
            // Pings notice a server that vanished without closing the connection.
            HttpHandler = new SocketsHttpHandler
            {
                KeepAlivePingDelay = TimeSpan.FromSeconds(30),
                KeepAlivePingTimeout = TimeSpan.FromSeconds(10),
                ConnectTimeout = TimeSpan.FromSeconds(10),
                EnableMultipleHttp2Connections = true,
                SslOptions = Tls(options)
            },
            DisposeHttpClient = true
        });
        _client = new Proto.Rotor.RotorClient(_channel);
    }

    /// <summary>
    /// Creates a queue, which tasks need before they can be added or consumed. Returns false if it already exists.
    /// A name has 1 to 100 ASCII letters, digits, '.', '_' or '-'.
    /// </summary>
    public async Task<bool> CreateQueueAsync(string queue, CancellationToken cancellationToken = default)
    {
        var request = new Proto.CreateQueueRequest { Queue = queue };
        return (await _client.CreateQueueAsync(request, _headers, cancellationToken: cancellationToken)).Created;
    }

    /// <summary>Deletes a queue and its tasks, and stops its consumers. Returns false if it does not exist.</summary>
    public async Task<bool> DeleteQueueAsync(string queue, CancellationToken cancellationToken = default)
    {
        var request = new Proto.DeleteQueueRequest { Queue = queue };
        return (await _client.DeleteQueueAsync(request, _headers, cancellationToken: cancellationToken)).Deleted;
    }

    public async Task<IReadOnlyList<string>> ListQueuesAsync(CancellationToken cancellationToken = default) =>
        (await _client.ListQueuesAsync(
            new Proto.ListQueuesRequest(), _headers, cancellationToken: cancellationToken)).Queues;

    /// <summary>
    /// Returns false if the queue already has a task with the ID, which is then left untouched. Throws an
    /// <see cref="RpcException"/> with <see cref="StatusCode.NotFound"/> if the queue does not exist.
    /// </summary>
    public async Task<bool> EnqueueAsync(
        string queue,
        string taskId,
        ReadOnlyMemory<byte> payload,
        DateTimeOffset? scheduleAt = null,
        CancellationToken cancellationToken = default) =>
        (await EnqueueAsync(queue, [new NewRotorTask(taskId, payload, scheduleAt)], cancellationToken))[0];

    /// <summary>
    /// Returns one entry per task, false where the ID already existed. Large lists are sent in several requests,
    /// so a failure can leave some of the tasks created.
    /// </summary>
    public async Task<IReadOnlyList<bool>> EnqueueAsync(
        string queue, IEnumerable<NewRotorTask> tasks, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(queue);
        var created = new List<bool>();
        var request = new Proto.EnqueueRequest { Queue = queue };
        var bytes = 0;
        foreach (var task in tasks)
        {
            var next = new Proto.NewTask
            {
                TaskId = task.Id,
                Payload = ByteString.CopyFrom(task.Payload.Span),
                ScheduleAtUnixMs = (task.ScheduleAt ?? DateTimeOffset.UtcNow).ToUnixTimeMilliseconds()
            };
            var size = 1 + CodedOutputStream.ComputeMessageSize(next);
            if (request.Tasks.Count == MaxBatchTasks || (bytes > 0 && bytes + size > MaxBatchBytes))
            {
                await SendAsync();
            }

            request.Tasks.Add(next);
            bytes += size;
        }

        if (request.Tasks.Count > 0)
        {
            await SendAsync();
        }

        return created;

        async Task SendAsync()
        {
            var response = await _client.EnqueueAsync(request, _headers, cancellationToken: cancellationToken);
            created.AddRange(response.Created);
            request = new Proto.EnqueueRequest { Queue = queue };
            bytes = 0;
        }
    }

    /// <summary>Returns false if the task does not exist or is at another version. A new task is at version 1.</summary>
    public async Task<bool> DeleteAsync(
        string queue, string taskId, long version, CancellationToken cancellationToken = default)
    {
        var request = new Proto.DeleteRequest { Queue = queue, TaskId = taskId, Version = version };
        return (await _client.DeleteAsync(request, _headers, cancellationToken: cancellationToken)).Deleted;
    }

    /// <summary>
    /// Runs the handler for each task delivered from the queue, renewing its lease until it returns, and reconnects whenever
    /// the stream breaks. Delivery is at least once. A task whose handler throws is delivered again when its lease
    /// expires. The handler's token is cancelled if the lease is lost or runs out, or the drain timeout passes.
    /// <para>
    /// Cancelling <paramref name="cancellationToken"/> stops the consumer: running handlers finish and are
    /// acknowledged, and the method returns. It throws only if the server refuses the consumer, as it does when
    /// the queue does not exist or is deleted.
    /// </para>
    /// </summary>
    public Task ConsumeAsync(
        string queue,
        Func<RotorTask, CancellationToken, Task<TaskResult>> handler,
        ConsumeOptions? options = null,
        CancellationToken cancellationToken = default)
    {
        options ??= new ConsumeOptions();
        ArgumentException.ThrowIfNullOrEmpty(queue);
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(options.MaxInFlight);
        return new Consumer(_client, _headers, _logger, queue, handler, options).RunAsync(cancellationToken);
    }

    public void Dispose()
    {
        _channel.Dispose();
        _certificates.ForEach(certificate => certificate.Dispose());
    }

    private SslClientAuthenticationOptions Tls(RotorClientOptions options)
    {
        var tls = new SslClientAuthenticationOptions();
        if (options.CaPath is { } ca)
        {
            var policy = new X509ChainPolicy
            {
                TrustMode = X509ChainTrustMode.CustomRootTrust,
                RevocationMode = X509RevocationMode.NoCheck
            };
            policy.CustomTrustStore.ImportFromPemFile(ca);
            tls.CertificateChainPolicy = policy.CustomTrustStore.Count > 0
                ? policy
                : throw new ArgumentException($"'{ca}' holds no certificate.", nameof(options));
        }

        if (options.CertificatePath is { } path)
        {
            // Windows cannot use the key of a PEM file as loaded for TLS.
            using var pem = X509Certificate2.CreateFromPemFile(path, options.KeyPath ?? path);
            var certificate = X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
            var chain = new X509Certificate2Collection();
            chain.ImportFromPemFile(path);
            _certificates.Add(certificate);
            tls.ClientCertificateContext = SslStreamCertificateContext.Create(
                certificate, [.. chain.Skip(1)], offline: true);
        }

        return tls;
    }
}
