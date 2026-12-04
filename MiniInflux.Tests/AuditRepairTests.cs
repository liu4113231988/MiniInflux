using System.IO.Compression;
using System.Net;
using System.Text;
using System.Text.Json;
using InfluxdbDataSync;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Protocol;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class AuditRepairTests : IClassFixture<MiniInfluxAppFactory>, IDisposable
{
    private const long Ts = 1764762000000000123;
    private readonly string _root = Path.Combine(Path.GetTempPath(), "miniinflux-audit-" + Guid.NewGuid().ToString("N"));
    private readonly MiniInfluxAppFactory _factory;

    public AuditRepairTests(MiniInfluxAppFactory factory)
    {
        _factory = factory;
        Directory.CreateDirectory(_root);
    }

    [Theory]
    [InlineData("SELECT meen(value) FROM m", "unsupported SELECT function: meen")]
    [InlineData("SELECT mean() FROM m", "requires a field argument")]
    public async Task Query_InvalidFunctions_ReportStructuredErrors(string query, string reason)
    {
        using var client = _factory.CreateClient();
        using var response = await client.GetAsync("/query?db=audit_invalid&epoch=ns&q=" + Uri.EscapeDataString(query));
        using var body = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
        var root = body.RootElement;
        var error = root.TryGetProperty("error", out var top) ? top.GetString() : root.GetProperty("results")[0].GetProperty("error").GetString();
        Assert.Contains(reason, error);
    }

    [Fact]
    public void Restore_WithInterruptedSwap_RecoversOriginalBeforeValidatingPending()
    {
        var instance = Path.Combine(_root, "instance");
        var previous = Directory.CreateDirectory(instance + ".restore-previous");
        File.WriteAllText(Path.Combine(previous.FullName, "keep"), "old");
        Directory.CreateDirectory(instance + ".restore-pending");
        using var dataLock = DataDirectoryLock.Acquire(instance);
        Assert.False(Directory.Exists(instance));
        Assert.Throws<InvalidDataException>(() => BackupManager.ApplyPendingRestore(instance + Path.DirectorySeparatorChar));
        Assert.Equal("old", File.ReadAllText(Path.Combine(instance, "keep")));
        Assert.False(Directory.Exists(previous.FullName));
    }

    [Fact]
    public void Restore_WhenVolumeParentMustStayInPlace_SwapsOnlyChild()
    {
        var source = Directory.CreateDirectory(Path.Combine(_root, "source")).FullName;
        File.WriteAllText(Path.Combine(source, "contents"), "restored");
        var backup = Path.Combine(_root, "backup");
        BackupManager.CreateBackup(source, backup);
        var parent = Directory.CreateDirectory(Path.Combine(_root, "volume")).FullName;
        var data = Directory.CreateDirectory(Path.Combine(parent, "instance")).FullName;
        using var dataLock = DataDirectoryLock.Acquire(data);
        using var marker = File.Create(Path.Combine(parent, "volume-marker"));
        File.WriteAllText(Path.Combine(data, "contents"), "live");
        BackupManager.PrepareRestore(backup, data + Path.DirectorySeparatorChar);
        BackupManager.ApplyPendingRestore(data);
        Assert.Equal("restored", File.ReadAllText(Path.Combine(data, "contents")));
        Assert.True(File.Exists(marker.Name));
        Assert.False(Directory.Exists(data + ".restore-previous"));
    }

    [Fact]
    public void Wal_SyncOnWrite_AppendIsVisibleInFileBeforeClose()
    {
        var walDir = Path.Combine(_root, "wal");
        using var wal = new WalManager(walDir, fsync: false, fsyncIntervalMs: 0, syncOnWrite: true);
        var point = Assert.Single(LineProtocolParser.ParseMany($"m,host=a v=7i {Ts}", new TimestampPrecision(1)));
        wal.AppendBatch("audit", "autogen", [point]);
        using var reader = new FileStream(Path.Combine(walDir, "000001.wal"), FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        Assert.Equal(wal.CurrentPosition.Offset, reader.Length);
        Assert.True(reader.Length > 8);
    }

    private const string Fields = """
        {"results":[{"series":[{"columns":["fieldKey","fieldType"],"values":[["whole","integer"],["decimal","float"],["label","string"],["ok","boolean"]]}]}]}
        """;
    private const string Rows = """
        {"results":[{"series":[{"tags":{"tag":"test","host":"pump 1"},"columns":["time","whole","decimal","label","ok"],"values":[[1764762000000000123,9007199254740993,2,"2026-12-03T01:02:03Z",true],[1764762000000000124,7,3,null,false]]}]}]}
        """;

    [Fact]
    public async Task Migration_ExportThenImport_PreservesPrecisionTypesAndAllTags()
    {
        var archive = Path.Combine(_root, "current.gz");
        var handler = new ReplyHandler(request =>
        {
            var uri = Uri.UnescapeDataString(request.RequestUri!.Query);
            if (request.Method == HttpMethod.Post)
            {
                Assert.Contains("precision=n", uri);
                return new HttpResponseMessage(HttpStatusCode.NoContent);
            }
            Assert.Contains("epoch=ns", uri);
            if (uri.Contains("SHOW FIELD KEYS")) return JsonResponse(Fields);
            Assert.Contains("GROUP BY *", uri);
            Assert.Contains("db=a&b", uri);
            return JsonResponse(Rows);
        });
        using var service = new InfluxDBService("localhost", 8086, "a&b", "", "", 1, new HttpClient(handler));
        var time = DateTime.UnixEpoch.AddSeconds(1764762000);
        await service.ExportToCompressedFileAsync("m", "test", time, time.AddSeconds(1), archive, _ => { });
        await service.ImportFromCompressedFileAsync(archive, _ => { });
        var points = LineProtocolParser.ParseMany(string.Join("", handler.Writes), new TimestampPrecision(1));
        Assert.Equal(new[] { Ts, Ts + 1 }, points.Select(p => p.TimestampNs));
        Assert.Equal("pump 1", points[0].Tags["host"]);
        Assert.Equal("test", points[0].Tags["tag"]);
        Assert.Equal(9007199254740993L, points[0].Fields["whole"].ToObject());
        Assert.Equal(FieldKind.Float, points[0].Fields["decimal"].Kind);
        Assert.Equal("2026-12-03T01:02:03Z", points[0].Fields["label"].ToObject());
        Assert.Equal(true, points[0].Fields["ok"].ToObject());
    }

    [Fact]
    public async Task Migration_LegacyArchive_UsesMilliseconds()
    {
        var archive = Path.Combine(_root, "legacy.gz");
        using (var fs = File.Create(archive))
        using (var gzip = new GZipStream(fs, CompressionLevel.Fastest))
        using (var writer = new StreamWriter(gzip, Encoding.UTF8))
            await writer.WriteLineAsync("m v=2 1764762000000");
        var handler = new ReplyHandler(request =>
        {
            Assert.Contains("precision=ms", request.RequestUri!.Query);
            return new HttpResponseMessage(HttpStatusCode.NoContent);
        });
        using var service = new InfluxDBService("localhost", 8086, "db", "", "", 1, new HttpClient(handler));
        await service.ImportFromCompressedFileAsync(archive, _ => { });
        Assert.Contains("1764762000000", Assert.Single(handler.Writes));
    }

    [Fact]
    public async Task Migration_QueryErrorAfterFirstWindow_DoesNotReplaceExistingArchive()
    {
        var archive = Path.Combine(_root, "current.gz");
        await File.WriteAllTextAsync(archive, "old");
        int reads = 0;
        var handler = new ReplyHandler(request =>
        {
            if (Uri.UnescapeDataString(request.RequestUri!.Query).Contains("SHOW FIELD KEYS")) return JsonResponse(Fields);
            return JsonResponse(++reads == 1 ? Rows : """{"results":[{"statement_id":0},{"error":"shard unavailable"}]}""");
        });
        using var service = new InfluxDBService("localhost", 8086, "db", "", "", 10, new HttpClient(handler));
        var time = DateTime.UnixEpoch.AddSeconds(1764762000);
        var error = await Assert.ThrowsAsync<InvalidDataException>(() => service.ExportToCompressedFileAsync(
            "m", "test", time, time.AddHours(7), archive, _ => {}));
        Assert.Contains("shard unavailable", error.Message);
        Assert.Equal("old", await File.ReadAllTextAsync(archive));
        Assert.Empty(Directory.GetFiles(_root, "*.tmp"));
    }

    private static HttpResponseMessage JsonResponse(string content) =>
        new(HttpStatusCode.OK) { Content = new StringContent(content, Encoding.UTF8, "application/json") };

    private sealed class ReplyHandler(Func<HttpRequestMessage, HttpResponseMessage> reply) : HttpMessageHandler
    {
        public List<string> Writes { get; } = [];
        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            if (request.Content != null) Writes.Add(await request.Content.ReadAsStringAsync(cancellationToken));
            return reply(request);
        }
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
