using System.Net;
using System.Text;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Protocol;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class ReleaseAuditTests : IClassFixture<MiniInfluxAppFactory>
{
    private readonly MiniInfluxAppFactory _factory;

    public ReleaseAuditTests(MiniInfluxAppFactory factory) => _factory = factory;

    [Fact]
    public async Task DelimitedTags_StayDistinctAcrossFlushReopenAndTagQueries()
    {
        var path = Path.Combine(Path.GetTempPath(), $"miniinflux_audit_{Guid.NewGuid():N}");
        const string write = "pump,host=b\\,zone\\=e count=18i 1764762000000000125\n"
            + "pump,host=b,zone=e count=3i 1764762000000000125\n"
            + "pump,host\\=id=x count=9i 1764762000000000125";
        try
        {
            using (var engine = new TsdbEngine(path, rpCheckIntervalMs: 0))
            {
                engine.Write("plant", "autogen", LineProtocolParser.ParseMany(Encoding.UTF8.GetBytes(write), new(1)));
                Assert.Equal(3, engine.ListSeries("plant", "pump").Count);
                engine.FlushAll();
            }

            using var reopened = new TsdbEngine(path, rpCheckIntervalMs: 0);
            reopened.Recover();
            Assert.Equal(3, reopened.ReadAllPoints("plant", "autogen", "pump", null, null).Count);
            var query = new QueryExecutor();
            var result = await query.ExecuteAsync(reopened, "plant", "SELECT count FROM pump WHERE host = 'b,zone=e' GROUP BY *");
            var series = Assert.Single(Assert.Single(result.Results).Series!);
            Assert.Equal("b,zone=e", series.Tags!["host"]);
            Assert.Equal(18L, Assert.Single(series.Values)[1]);
            Assert.Contains("host=id", reopened.ListTagKeys("plant", "pump"));
        }
        finally { Directory.Delete(path, recursive: true); }
    }

    [Fact]
    public void CreateBackup_SourceMatchesOldStagingName_PreservesSource()
    {
        var parent = Directory.CreateTempSubdirectory("mini-backup-audit-");
        try
        {
            var target = Path.Combine(parent.FullName, "snapshot");
            var source = Directory.CreateDirectory(target + ".staging");
            File.WriteAllText(Path.Combine(source.FullName, "keep.txt"), "live");
            BackupManager.CreateBackup(source.FullName, target);
            BackupManager.ValidateBackup(target);
            Assert.Equal("live", File.ReadAllText(Path.Combine(source.FullName, "keep.txt")));
            Assert.Equal("live", File.ReadAllText(Path.Combine(target, "keep.txt")));
        }
        finally { parent.Delete(recursive: true); }
    }

    [Theory]
    [InlineData("pump  123")]
    [InlineData("pump,host=a,host=b v=2i 123")]
    [InlineData("pump,host=a,host=b v=\"ok\" 123")]
    public void BothParsers_RejectMalformedWrites(string text)
    {
        Assert.Throws<FormatException>(() => LineProtocolParser.ParseMany(text, new(1)));
        Assert.Throws<FormatException>(() => LineProtocolParser.ParseMany(Encoding.UTF8.GetBytes(text), new(1)));
    }

    [Fact]
    public async Task OversizedWalString_IsRejectedAndFollowingWriteStillWorks()
    {
        using var client = _factory.CreateClient();
        const string url = "/write?db=audit_wal&precision=ns";
        using var oversized = new StringContent($"pump bad=\"{new string('中', 21846)}\" 111", Encoding.UTF8);
        using (var error = await client.PostAsync(url, oversized))
        {
            Assert.Equal(HttpStatusCode.BadRequest, error.StatusCode);
            Assert.Contains("65535 UTF-8 bytes", await error.Content.ReadAsStringAsync());
        }
        using var valid = new StringContent("pump v=12i 222", Encoding.UTF8);
        using var accepted = await client.PostAsync(url, valid);
        Assert.Equal(HttpStatusCode.NoContent, accepted.StatusCode);
        using var read = await client.GetAsync("/query?db=audit_wal&epoch=ns&q=SELECT%20v%20FROM%20pump");
        Assert.Contains("[222,12]", await read.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task V1Write_WithoutRp_UsesDatabaseDefault()
    {
        using var client = _factory.CreateClient();
        const string db = "audit_rp";
        foreach (var stmt in new[] { $"CREATE DATABASE {db}", $"CREATE RETENTION POLICY cold ON {db} DURATION INF REPLICATION 1 DEFAULT" })
        {
            using var response = await client.PostAsync("/query?q=" + Uri.EscapeDataString(stmt), null);
            Assert.True(response.IsSuccessStatusCode);
            Assert.DoesNotContain("error", await response.Content.ReadAsStringAsync());
        }
        using var points = new StringContent("pump v=12i 222", Encoding.UTF8);
        using var write = await client.PostAsync($"/write?db={db}&precision=ns", points);
        Assert.Equal(HttpStatusCode.NoContent, write.StatusCode);
        using var read = await client.GetAsync($"/query?db={db}&epoch=ns&q=SELECT%20v%20FROM%20pump");
        Assert.Contains("[222,12]", await read.Content.ReadAsStringAsync());
    }
}
