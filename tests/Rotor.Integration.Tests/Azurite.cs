using System.Diagnostics;
using System.Security.Cryptography;
using Azure.Storage.Blobs;

namespace Rotor.Integration.Tests;

/// <summary>
/// Uses ROTOR_TEST_AZURITE (a connection string) or starts Azurite in Docker. Without either the tests are skipped.
/// </summary>
internal static class Azurite
{
    private const string Image = "mcr.microsoft.com/azure-storage/azurite";

    private static readonly Lazy<string?> Connection = new(Start);

    public static string ConnectionString => Connection.Value!;

    public static bool IsAvailable => Connection.Value is not null;

    private static string? Start()
    {
        if (Environment.GetEnvironmentVariable("ROTOR_TEST_AZURITE") is { Length: > 0 } configured)
        {
            return configured;
        }

        var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(64));
        if (Docker($"run -d --rm -p 127.0.0.1::10000 -e AZURITE_ACCOUNTS=rotor:{key} {Image} "
                + "azurite-blob --blobHost 0.0.0.0 --skipApiVersionCheck")
            is not { } id)
        {
            return null;
        }

        AppDomain.CurrentDomain.ProcessExit += (_, _) => Docker($"rm -f {id}");
        var port = Docker($"port {id} 10000")!.Split(':')[^1];

        var connection = $"DefaultEndpointsProtocol=http;AccountName=rotor;AccountKey={key};"
            + $"BlobEndpoint=http://127.0.0.1:{port}/rotor;";
        for (var attempt = 0; attempt < 100; attempt++)
        {
            try
            {
                new BlobServiceClient(connection).GetProperties();
                return connection;
            }
            catch (Exception)
            {
                Thread.Sleep(200);
            }
        }

        throw new InvalidOperationException("Azurite started but does not answer.");
    }

    private static string? Docker(string arguments)
    {
        try
        {
            using var process = Process.Start(new ProcessStartInfo("docker", arguments)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true
            })!;
            var errors = process.StandardError.ReadToEndAsync();
            var output = process.StandardOutput.ReadToEnd();
            process.WaitForExit();
            _ = errors.Result;
            return process.ExitCode == 0 ? output.Trim().Split('\n')[0] : null;
        }
        catch (System.ComponentModel.Win32Exception)
        {
            return null;
        }
    }
}

internal sealed class AzuriteFactAttribute : FactAttribute
{
    public AzuriteFactAttribute()
    {
        if (!Azurite.IsAvailable)
        {
            Skip = "Needs Docker or ROTOR_TEST_AZURITE.";
        }
    }
}
