using System.Security.Cryptography.X509Certificates;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Rotor.Transport.Grpc;

namespace Rotor.Host;

/// <summary>Who may call each gRPC listener: clients the public one, and only other nodes the internal one.</summary>
internal static class RotorSecurity
{
    private const string PublicEndpoint = "Grpc";
    private const string InternalEndpoint = "Internal";

    public static void Configure(WebApplicationBuilder builder, bool distributed)
    {
        var configuration = builder.Configuration;
        var clientCa = Value(configuration, "Client:ClientCaPath") is { } path ? PemCertificates.TrustOnly(path) : null;
        if (clientCa is not null)
        {
            RequireHttps(configuration[$"Kestrel:Endpoints:{PublicEndpoint}:Url"], "Client:ClientCaPath");
            RefuseOptionalCertificates(configuration, PublicEndpoint);
        }

        X509ChainPolicy? nodeCa = null;
        if (distributed)
        {
            configuration[$"Kestrel:Endpoints:{InternalEndpoint}:Url"] ??= "http://0.0.0.0:8082";
            configuration[$"Kestrel:Endpoints:{InternalEndpoint}:Protocols"] ??= "Http2";
            AdvertiseMachineName(configuration);
            nodeCa = ConfigureCluster(builder);
        }

        builder.WebHost.ConfigureKestrel((context, kestrel) =>
        {
            kestrel.AllowAlternateSchemes = context.Configuration.GetValue("Kestrel:AllowAlternateSchemes", kestrel.AllowAlternateSchemes);
            var loader = kestrel.Configure(context.Configuration.GetSection("Kestrel"))
                .Endpoint(PublicEndpoint, endpoint => RequireCertificate(endpoint.HttpsOptions, clientCa));
            if (distributed)
            {
                loader.Endpoint(InternalEndpoint, endpoint =>
                {
                    endpoint.ListenOptions.Use(next => connection =>
                    {
                        connection.Features.Set(InternalConnection.Instance);
                        return next(connection);
                    });
                    RequireCertificate(endpoint.HttpsOptions, nodeCa);
                });
            }
        });
    }

    /// <summary>Serves the cluster service on the internal listener and everything else off it.</summary>
    public static void IsolateClusterService(WebApplication app)
    {
        var cluster = $"/{Transport.Grpc.Cluster.V1.RotorCluster.Descriptor.FullName}";
        app.Use((context, next) =>
        {
            var internalConnection = context.Features.Get<InternalConnection>() is not null;
            if (context.Request.Path.StartsWithSegments(cluster) == internalConnection)
            {
                return next(context);
            }

            context.Response.StatusCode = StatusCodes.Status404NotFound;
            return Task.CompletedTask;
        });
    }

    public static string? ClientToken(IConfiguration configuration) => Value(configuration, "Client:Token");

    public static string? ClusterToken(IConfiguration configuration) => Value(configuration, "Cluster:Token");

    public static bool AuthenticatesNodes(IConfiguration configuration) =>
        ClusterToken(configuration) is not null || RequiresNodeCertificate(configuration);

    private static void AdvertiseMachineName(IConfiguration configuration)
    {
        if (!string.IsNullOrEmpty(configuration["Rotor:Cluster:AdvertisedAddress"]))
        {
            return;
        }

        var url = configuration[$"Kestrel:Endpoints:{InternalEndpoint}:Url"]!;
        var internalAddress = BindingAddress.Parse(url);
        configuration["Rotor:Cluster:AdvertisedAddress"] = internalAddress.Port > 0
            ? $"{internalAddress.Scheme}://{Environment.MachineName}:{internalAddress.Port}"
            : throw new InvalidOperationException(
                $"Rotor:Cluster:AdvertisedAddress must be set, as '{url}' has no fixed port.");
    }

    private static X509ChainPolicy? ConfigureCluster(WebApplicationBuilder builder)
    {
        var configuration = builder.Configuration;
        var credentials = new ClusterCredentials
        {
            Token = ClusterToken(configuration),
            CaPath = Value(configuration, "Cluster:CaPath"),
            CertificatePath = Value(configuration, "Cluster:CertificatePath"),
            KeyPath = Value(configuration, "Cluster:KeyPath")
        };
        if (credentials.CaPath is not null || credentials.CertificatePath is not null)
        {
            RequireHttps(configuration["Rotor:Cluster:AdvertisedAddress"], "Cluster certificates");
        }

        // Loaded now, so that a bad file stops the start.
        builder.Services.AddSingleton(new ClusterConnector(credentials));
        if (!RequiresNodeCertificate(configuration))
        {
            return null;
        }

        RequireHttps(configuration[$"Kestrel:Endpoints:{InternalEndpoint}:Url"], "Cluster:RequireClientCertificate");
        RefuseOptionalCertificates(configuration, InternalEndpoint);
        return credentials is { CaPath: { } ca, CertificatePath: not null }
            ? PemCertificates.TrustOnly(ca)
            : throw new InvalidOperationException(
                "Rotor:Security:Cluster:RequireClientCertificate needs CaPath and CertificatePath.");
    }

    private static void RequireCertificate(HttpsConnectionAdapterOptions https, X509ChainPolicy? authorities)
    {
        if (authorities is null)
        {
            return;
        }

        https.ClientCertificateMode = ClientCertificateMode.RequireCertificate;
        https.OnAuthenticate = (_, tls) => tls.CertificateChainPolicy = authorities;
    }

    // Kestrel lets a server name's own mode replace the endpoint's.
    private static void RefuseOptionalCertificates(IConfiguration configuration, string endpoint)
    {
        foreach (var name in configuration.GetSection($"Kestrel:Endpoints:{endpoint}:Sni").GetChildren())
        {
            if (name.GetValue<ClientCertificateMode?>("ClientCertificateMode")
                is not (null or ClientCertificateMode.RequireCertificate))
            {
                throw new InvalidOperationException(
                    $"{name.Path}:ClientCertificateMode must be RequireCertificate or unset, as Rotor:Security requires certificates.");
            }
        }
    }

    // Plaintext would silently leave the certificates unused.
    private static void RequireHttps(string? url, string setting)
    {
        if (url?.StartsWith("https://", StringComparison.OrdinalIgnoreCase) != true)
        {
            throw new InvalidOperationException($"Rotor:Security:{setting} requires an https URL, not '{url}'.");
        }
    }

    private static bool RequiresNodeCertificate(IConfiguration configuration) =>
        configuration.GetValue<bool>("Rotor:Security:Cluster:RequireClientCertificate");

    private static string? Value(IConfiguration configuration, string key) =>
        configuration[$"Rotor:Security:{key}"] is { Length: > 0 } value ? value : null;

    private sealed class InternalConnection
    {
        public static readonly InternalConnection Instance = new();
    }
}
