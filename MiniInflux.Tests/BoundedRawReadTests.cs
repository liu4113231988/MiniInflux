using System.Text.Json;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class BoundedRawReadTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"mini-bounded-raw-{Guid.NewGuid():N}");
    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    private TsdbEngine Engine() => new(_root, flushThreshold: 100000, rpCheckIntervalMs: 0,
        flushIntervalMs: 0, compactionIntervalMs: 0, compactionBlockPoints: 256);

    private static Point P(long ts, long value, string host = "a", bool other = false) => new()
    {
        Measurement = "cpu", TimestampNs = ts, Tags = new() { ["host"] = host },
        Fields = other
            ? new() { ["other"] = FieldValue.FromInteger(value) }
            : new() { ["value"] = FieldValue.FromInteger(value) }
    };

    [Fact]
    public void RawLimit_MultipleBlocksAndLateBuffer_ReturnsNewestWithinRange()
    {
        using var engine = Engine();
        for (var i = 0; i < 6; i++)
        {
            engine.Write("db", "autogen", Enumerable.Range(i * 200 + 1, 200).Select(n => P(n, n)).ToList());
            engine.FlushAll();
            Thread.Sleep(2);
        }
        engine.CompactImportSegments("db", "autogen", true);
        var metas = Directory.GetFiles(_root, "*.seg", SearchOption.AllDirectories).SelectMany(SegmentReader.ReadMetadata).ToList();
        Assert.True(metas.Count > 1);
        Assert.All(metas, m => Assert.InRange(m.PointCount, 1, 256));
        var executor = new QueryExecutor();
        const string desc = "SELECT value FROM cpu WHERE host='a' AND time >= 499 AND time <= 777 ORDER BY time DESC LIMIT 3";
        // Multiple chronological blocks in a single segment must not stop on
        // the oldest column or yield timestamps outside the requested window.
        Assert.Equal(new long[] {777, 776, 775}, ReadJson(executor, engine, desc).Select(r => r[0].GetInt64()));
        engine.Write("db", "autogen", [P(100, 9000), P(777, 12345)]);
        var after = ReadJson(executor, engine, desc);
        Assert.Equal(new long[] {777, 776, 775}, after.Select(r => r[0].GetInt64()));
        Assert.Equal(12345, after[0][1].GetInt64());
        // A buffered row older than the newest on-disk value is not the latest.
        Assert.Equal(1200, ReadJson(executor, engine, "SELECT value FROM cpu WHERE host='a' ORDER BY time DESC LIMIT 1")[0][0].GetInt64());

        var asc = executor.ExecuteWithReport(engine, "db",
            "SELECT value FROM cpu WHERE host='a' AND time >= 499 AND time <= 777 ORDER BY time ASC LIMIT 3",
            preserveEpochNanoseconds: true);
        Assert.Null(asc.Response.Results[0].Error);
        Assert.Equal(new long[] {499, 500, 501}, asc.Response.Results[0].Series![0].Values.Select(row => (long)row[0]!));
    }

    [Fact]
    public void RawLimit_OverlappingSegments_UsesWritePrecedenceAndBoundaryFields()
    {
        using var engine = Engine();
        engine.Write("db", "autogen", [P(10, 1), P(20, 2), P(30, 3), P(30, 40, other: true)]);
        engine.FlushAll();
        Thread.Sleep(2);
        engine.Write("db", "autogen", [P(20, 200), P(30, 300)]);
        engine.FlushAll();
        Thread.Sleep(2);
        // Older start/end but later write, and a field on the LIMIT boundary.
        engine.Write("db", "autogen", [P(20, 201), P(20, 700, other: true)]);
        engine.FlushAll();

        var executor = new QueryExecutor();
        var rows = ReadJson(executor, engine,
            "SELECT value,other FROM cpu WHERE host='a' AND time <= 20 ORDER BY time DESC LIMIT 1");
        Assert.Single(rows);
        Assert.Equal(20, rows[0][0].GetInt64());
        Assert.Equal(201, rows[0][1].GetInt64());
        Assert.Equal(700, rows[0][2].GetInt64());
        rows = ReadJson(executor, engine,
            "SELECT value,other FROM cpu WHERE host='a' ORDER BY time DESC LIMIT 1");
        Assert.Equal(30, rows[0][0].GetInt64());
        Assert.Equal(300, rows[0][1].GetInt64());
        Assert.Equal(40, rows[0][2].GetInt64());
        var asc = executor.ExecuteWithReport(engine, "db",
            "SELECT value,other FROM cpu WHERE time >= 20 AND time < 30 LIMIT 1", preserveEpochNanoseconds: true);
        Assert.Null(asc.Response.Results[0].Error);
        var row = Assert.Single(asc.Response.Results[0].Series![0].Values);
        Assert.Equal(20L, row[0]);
        Assert.Equal(201L, row[^2]);
        Assert.Equal(700L, row[^1]);
    }

    [Fact]
    public void GlobalLimit_EqualTimestampAcrossSegments_KeepsCanonicalTieOrder()
    {
        using var engine = Engine();
        engine.Write("db", "autogen", [P(10, 2, "b")]);
        engine.FlushAll();
        Thread.Sleep(2);
        engine.Write("db", "autogen", [P(10, 1, "a")]);
        engine.FlushAll();
        var result = engine.TryReadGlobalDescending("db", "autogen", "cpu", null, null,
            new HashSet<string> { "value" }, null, 1, CancellationToken.None);
        Assert.Equal("a", Assert.Single(result!.Points).Tags["host"]);
        result = engine.TryReadGlobalAscending("db", "autogen", "cpu", null, null,
            new HashSet<string> { "value" }, null, 1, CancellationToken.None);
        Assert.Equal("a", Assert.Single(result!.Points).Tags["host"]);
    }

    private static JsonElement[] ReadJson(QueryExecutor executor, TsdbEngine engine, string sql)
    {
        var outcome = executor.TryExecuteBufferedRawDescendingJson(engine, "db", sql, "ns");
        Assert.NotNull(outcome);
        Assert.Null(outcome.Report.Error);
        using var parsed = JsonDocument.Parse(outcome.Json);
        return parsed.RootElement.GetProperty("results")[0].GetProperty("series")[0].GetProperty("values")
            .EnumerateArray().Select(row => row.Clone()).ToArray();
    }
}
