using System.Security.Cryptography.X509Certificates;

namespace MiniInflux.Net10;

internal static class HealthProbe
{
    public static async Task<bool> CheckAsync(MiniInfluxOptions options)
    {
        if (!options.Http.Enabled) return false;

        try
        {
            using var handler = new HttpClientHandler { UseProxy = false, AllowAutoRedirect = false };
            using var certificate = options.Tls.Enabled
                ? X509CertificateLoader.LoadPkcs12FromFile(options.Tls.CertPath!, options.Tls.Password,
                    X509KeyStorageFlags.EphemeralKeySet)
                : null;
            if (certificate != null)
            {
                // Probe the local service with the configured certificate, including self-signed TLS.
                var fingerprint = certificate.GetCertHashString(System.Security.Cryptography.HashAlgorithmName.SHA256);
                handler.ServerCertificateCustomValidationCallback = (_, presented, _, _) =>
                    presented?.GetCertHashString(System.Security.Cryptography.HashAlgorithmName.SHA256) == fingerprint;
            }

            using var client = new HttpClient(handler) { Timeout = TimeSpan.FromSeconds(3) };
            var address = options.Tls.Enabled
                ? new Uri($"https://127.0.0.1:{options.Tls.Port}")
                : LocalHttpAddress(options.Urls);
            if (address == null) return false;
            using var response = await client.GetAsync(new Uri(address, "/health"));
            return response.IsSuccessStatusCode;
        }
        catch (Exception ex) when (ex is HttpRequestException or OperationCanceledException
            or System.Security.Cryptography.CryptographicException or IOException or ArgumentException)
        {
            Console.Error.WriteLine($"Health probe failed: {ex.Message}");
            return false;
        }
    }

    private static Uri? LocalHttpAddress(string urls)
    {
        foreach (var binding in urls.Split(';', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries))
        {
            var normalized = binding.Replace("://*:", "://127.0.0.1:").Replace("://+:", "://127.0.0.1:");
            if (!Uri.TryCreate(normalized, UriKind.Absolute, out var address) || address.Scheme != "http")
                continue;
            if (address.HostNameType == UriHostNameType.Dns && !address.IsLoopback
                || address.Host is "0.0.0.0" or "[::]")
                address = new UriBuilder(address) { Host = address.Host == "[::]" ? "[::1]" : "127.0.0.1" }.Uri;
            return address;
        }
        return null;
    }
}
