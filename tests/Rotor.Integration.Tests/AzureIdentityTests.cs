using Azure.Core;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Rotor.Cluster.Distributed;
using Rotor.Core.Storage;
using Rotor.Host;

namespace Rotor.Integration.Tests;

public sealed class AzureIdentityTests
{
    private const string Account = "https://account.blob.core.windows.net";

    // Nothing listens there, and the credential fails before anything is sent.
    private const string Unreachable = "https://127.0.0.1:1/account";

    [Fact]
    public async Task ServiceUriAuthenticatesStorageAndClusterWithTheCredential()
    {
        var credential = new RefusingCredential();
        await using var app = RotorHost.Build(
            [
                "--Rotor:Cluster:Mode=Distributed",
                "--Rotor:Storage:Provider=AzureBlob",
                $"--Rotor:Storage:ServiceUri={Unreachable}"
            ],
            services => services.AddSingleton<TokenCredential>(credential));

        var storage = app.Services.GetRequiredService<IRotorStorage>();
        await Assert.ThrowsAsync<CredentialUsedException>(
            async () => await storage.ListQueuesAsync(CancellationToken.None));
        var store = app.Services.GetRequiredService<IClusterStore>();
        await Assert.ThrowsAsync<CredentialUsedException>(
            async () => await store.GetOwnersAsync(CancellationToken.None));
        Assert.Contains("https://storage.azure.com/.default", credential.Scopes);
    }

    [Fact]
    public void ServiceUriNamesTheContainerAndCanDifferForTheCluster()
    {
        var rotor = Settings(
            ("Storage:ServiceUri", Account),
            ("Storage:ConnectionString", "./data/rotor"),
            ("Storage:Container", "tasks"),
            ("Cluster:ServiceUri", "https://leases.blob.core.windows.net/"));

        var storage = RotorHost.StorageContainer(rotor.GetSection("Storage"), Credential);
        var cluster = RotorHost.ClusterContainer(rotor.GetSection("Cluster"), rotor.GetSection("Storage"), Credential);

        Assert.Equal($"{Account}/tasks", storage.Uri.ToString());
        Assert.Equal("https://leases.blob.core.windows.net/tasks", cluster.Uri.ToString());
    }

    [Fact]
    public void ClusterConnectionStringWinsAndNeedsNoCredential()
    {
        var rotor = Settings(
            ("Storage:ServiceUri", Account),
            ("Cluster:ConnectionString", "UseDevelopmentStorage=true"));

        var cluster = RotorHost.ClusterContainer(
            rotor.GetSection("Cluster"), rotor.GetSection("Storage"), () => throw new CredentialUsedException());

        Assert.Equal("http://127.0.0.1:10000/devstoreaccount1/rotor", cluster.Uri.ToString());
    }

    [Theory]
    [InlineData("Storage:ServiceUri", "http://account.blob.core.windows.net")]
    [InlineData("Storage:ServiceUri", "account")]
    [InlineData("Storage:ConnectionString", "./data/rotor")]
    public void RefusesStorageWithoutAnHttpsServiceUriOrAConnectionString(string key, string value)
    {
        var rotor = Settings((key, value));

        Assert.Throws<InvalidOperationException>(
            () => RotorHost.StorageContainer(rotor.GetSection("Storage"), Credential));
    }

    private static TokenCredential Credential() => new RefusingCredential();

    private static IConfigurationSection Settings(params (string Key, string Value)[] settings) =>
        new ConfigurationBuilder()
            .AddInMemoryCollection(settings.ToDictionary(s => $"Rotor:{s.Key}", s => (string?)s.Value))
            .Build()
            .GetSection("Rotor");

    private sealed class CredentialUsedException : Exception;

    private sealed class RefusingCredential : TokenCredential
    {
        public List<string> Scopes { get; } = [];

        public override AccessToken GetToken(TokenRequestContext requestContext, CancellationToken cancellationToken)
        {
            Scopes.AddRange(requestContext.Scopes);
            throw new CredentialUsedException();
        }

        public override ValueTask<AccessToken> GetTokenAsync(
            TokenRequestContext requestContext, CancellationToken cancellationToken) =>
            new(GetToken(requestContext, cancellationToken));
    }
}
