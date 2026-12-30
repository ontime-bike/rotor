using Microsoft.Extensions.Logging;

namespace Rotor.Client;

public sealed class RotorClientOptions
{
    /// <summary>The server or load balancer, such as <c>https://rotor:8080</c>.</summary>
    public required string Address { get; init; }

    /// <summary>Sent as a bearer token. Without TLS it can be read on the network.</summary>
    public string? Token { get; init; }

    /// <summary>PEM file of the authorities that sign server certificates. The system's are used when unset.</summary>
    public string? CaPath { get; init; }

    /// <summary>PEM file of the client certificate and its intermediates, for mutual TLS.</summary>
    public string? CertificatePath { get; init; }

    /// <summary>PEM file of the certificate's key, unless it is in <see cref="CertificatePath"/>.</summary>
    public string? KeyPath { get; init; }

    public ILoggerFactory? LoggerFactory { get; init; }
}

public sealed class ConsumeOptions
{
    /// <summary>Name of the consuming application, used as a metric label.</summary>
    public string Consumer { get; init; } = "rotor-client";

    /// <summary>Tasks handled at once, and unacknowledged tasks the server may send ahead.</summary>
    public int MaxInFlight { get; init; } = 100;

    /// <summary>How often leases are renewed. By default a third of the lease, at most every 10 seconds.</summary>
    public TimeSpan? HeartbeatInterval { get; init; }

    public TimeSpan MinReconnectDelay { get; init; } = TimeSpan.FromMilliseconds(100);

    public TimeSpan MaxReconnectDelay { get; init; } = TimeSpan.FromSeconds(10);

    /// <summary>How long a stopping consumer waits for running handlers and their acknowledgments.</summary>
    public TimeSpan DrainTimeout { get; init; } = TimeSpan.FromSeconds(30);

    /// <summary>Told what the server did with each acknowledgment.</summary>
    public Action<Acknowledgment>? OnAcknowledged { get; init; }
}
