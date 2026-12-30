using System.Security.Cryptography.X509Certificates;

namespace Rotor.Transport.Grpc;

public static class PemCertificates
{
    /// <summary>Trusts the certificates issued by the authorities in the file, and no others.</summary>
    public static X509ChainPolicy TrustOnly(string caPath)
    {
        var policy = new X509ChainPolicy
        {
            TrustMode = X509ChainTrustMode.CustomRootTrust,
            RevocationMode = X509RevocationMode.NoCheck
        };
        policy.CustomTrustStore.ImportFromPemFile(caPath);
        return policy.CustomTrustStore.Count > 0
            ? policy
            : throw new InvalidOperationException($"'{caPath}' holds no certificate.");
    }

    public static X509Certificate2 LoadWithKey(string certificatePath, string keyPath)
    {
        // Windows cannot use the key of a PEM file as loaded for TLS.
        using var pem = X509Certificate2.CreateFromPemFile(certificatePath, keyPath);
        return X509CertificateLoader.LoadPkcs12(pem.Export(X509ContentType.Pkcs12), null);
    }
}
