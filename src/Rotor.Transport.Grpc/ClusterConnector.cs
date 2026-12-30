using System.Net.Http.Headers;
using System.Net.Security;
using System.Security.Cryptography.X509Certificates;
using Grpc.Net.Client;

namespace Rotor.Transport.Grpc;

/// <summary>What this node presents to other nodes, and whom it trusts among them.</summary>
public sealed class ClusterCredentials
{
    public string? Token { get; init; }

    /// <summary>PEM file of the authorities that sign node certificates. The system's are used when unset.</summary>
    public string? CaPath { get; init; }

    public string? CertificatePath { get; init; }

    public string? KeyPath { get; init; }
}

/// <summary>Opens the channels to other nodes.</summary>
public sealed class ClusterConnector
{
    private readonly AuthenticationHeaderValue? _authorization;
    private readonly SslClientAuthenticationOptions _tls = new();

    public ClusterConnector(ClusterCredentials? credentials = null)
    {
        if (credentials?.Token is { Length: > 0 } token)
        {
            _authorization = new AuthenticationHeaderValue("Bearer", token);
        }

        if (credentials?.CaPath is { Length: > 0 } ca)
        {
            _tls.CertificateChainPolicy = PemCertificates.TrustOnly(ca);
        }

        if (credentials?.CertificatePath is { Length: > 0 } certificate)
        {
            var key = credentials.KeyPath is { Length: > 0 } path ? path : certificate;
            // Peers trust the authority, not the intermediates, which are sent from the same file.
            var chain = new X509Certificate2Collection();
            chain.ImportFromPemFile(certificate);
            _tls.ClientCertificateContext = SslStreamCertificateContext.Create(
                PemCertificates.LoadWithKey(certificate, key), [.. chain.Skip(1)], offline: true);
        }
    }

    public GrpcChannel Connect(string address)
    {
        // Pings notice a node that vanished without closing the connection.
        var sockets = new SocketsHttpHandler
        {
            KeepAlivePingDelay = TimeSpan.FromSeconds(10),
            KeepAlivePingTimeout = TimeSpan.FromSeconds(10),
            SslOptions = _tls
        };
        return GrpcChannel.ForAddress(address, new GrpcChannelOptions
        {
            HttpHandler = _authorization is null ? sockets : new AuthorizationHandler(_authorization, sockets),
            DisposeHttpClient = true
        });
    }

    // Call credentials are refused on plaintext channels, which a private network may use.
    private sealed class AuthorizationHandler(AuthenticationHeaderValue authorization, HttpMessageHandler inner)
        : DelegatingHandler(inner)
    {
        protected override Task<HttpResponseMessage> SendAsync(
            HttpRequestMessage request, CancellationToken cancellationToken)
        {
            request.Headers.Authorization = authorization;
            return base.SendAsync(request, cancellationToken);
        }
    }
}
