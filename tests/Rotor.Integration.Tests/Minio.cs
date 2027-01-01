using System.Diagnostics;
using System.Security.Cryptography;
using Amazon.Runtime;
using Amazon.S3;

namespace Rotor.Integration.Tests;

/// <summary>
/// Uses ROTOR_TEST_MINIO (http://access-key:secret-key@host:port) or starts MinIO in Docker. Without either the tests
/// are skipped.
/// </summary>
internal static class Minio
{
    // Built from the MinIO sources, whose own images can no longer be pulled.
    private const string Image =
        "cgr.dev/chainguard/minio@sha256:474964d16792c39330e2c0abbf52ed515c3e4ac0fcdec977705ee1eae4e63e60";

    private static readonly Lazy<Uri?> Server = new(Start);

    public static bool IsAvailable => Server.Value is not null;

    public static string ServiceUrl => Server.Value!.GetLeftPart(UriPartial.Authority);

    public static string AccessKey => Server.Value!.UserInfo.Split(':')[0];

    public static string SecretKey => Uri.UnescapeDataString(Server.Value!.UserInfo.Split(':')[1]);

    public static AmazonS3Client Client() => new(
        new BasicAWSCredentials(AccessKey, SecretKey),
        new AmazonS3Config
        {
            ServiceURL = ServiceUrl,
            ForcePathStyle = true,
            AuthenticationRegion = "us-east-1",
            RequestChecksumCalculation = RequestChecksumCalculation.WHEN_REQUIRED,
            ResponseChecksumValidation = ResponseChecksumValidation.WHEN_REQUIRED
        });

    /// <summary>Settings that point a host section, such as Rotor:Storage, at this server.</summary>
    public static string[] Settings(string section, string bucket) =>
    [
        $"--{section}:ServiceUrl={ServiceUrl}",
        $"--{section}:AccessKey={AccessKey}",
        $"--{section}:SecretKey={SecretKey}",
        $"--{section}:ForcePathStyle=true",
        $"--{section}:Bucket={bucket}"
    ];

    private static Uri? Start()
    {
        if (Environment.GetEnvironmentVariable("ROTOR_TEST_MINIO") is { Length: > 0 } configured)
        {
            return new Uri(configured);
        }

        var secret = Convert.ToHexString(RandomNumberGenerator.GetBytes(20));
        if (Docker($"run -d --rm -p 127.0.0.1::9000 -e MINIO_ROOT_USER=rotor -e MINIO_ROOT_PASSWORD={secret} "
                + $"{Image} server /data")
            is not { } id)
        {
            return null;
        }

        AppDomain.CurrentDomain.ProcessExit += (_, _) => Docker($"rm -f {id}");
        var port = Docker($"port {id} 9000")!.Split(':')[^1];
        var server = new Uri($"http://rotor:{secret}@127.0.0.1:{port}");

        using var http = new HttpClient { Timeout = TimeSpan.FromSeconds(2) };
        for (var attempt = 0; attempt < 100; attempt++)
        {
            try
            {
                using var response = http.Send(new HttpRequestMessage(
                    HttpMethod.Get, $"http://127.0.0.1:{port}/minio/health/ready"));
                if (response.IsSuccessStatusCode)
                {
                    return server;
                }
            }
            catch (Exception)
            {
            }

            Thread.Sleep(200);
        }

        throw new InvalidOperationException("MinIO started but does not answer.");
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

internal sealed class MinioFactAttribute : FactAttribute
{
    public MinioFactAttribute()
    {
        if (!Minio.IsAvailable)
        {
            Skip = "Needs Docker or ROTOR_TEST_MINIO.";
        }
    }
}
