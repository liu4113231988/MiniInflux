using MiniInflux.Net10.Model;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class LargeHistoryBudgetTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"mini-large-budget-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    private static Point P(int sensor, long time) => new()
    {
        Measurement = "cpu", TimestampNs = time,
        Tags = new() { ["host"] = $"s{sensor}" },
        Fields = new() { ["value"] = FieldValue.FromDouble(time) }
    };

    [Fact]
    public async Task CountFallback_LargeOverlappingClustersBatchWithinQueryMemory()
    {
        const long budget = 300 * 1024;
        using var engine = new TsdbEngine(_root, flushThreshold: 100000, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0, maxQueryMemoryBytes: budget);
        for (var batch = 0; batch < 2; batch++)
        {
            await engine.WriteAsync("db", "autogen", Enumerable.Range(0, 8)
                .SelectMany(sensor => Enumerable.Range(batch * 500 + 1, 1000).Select(t => P(sensor, t))).ToList());
            engine.FlushAll();
        }
        await engine.WriteAsync("db", "autogen", Enumerable.Range(0, 8)
            .SelectMany(sensor => new[] { P(sensor, 700), P(sensor, 1501) }).ToList());
        var fields = new HashSet<string> { "value" };
        var count = engine.CountPointsByField("db", "autogen", "cpu", null, null, fields, null, CancellationToken.None);
        Assert.NotNull(count);
        Assert.Equal(8L * 1501, count.FieldCounts["value"]);
        Assert.Equal(1501, count.MaxTimestampNs);
        Assert.InRange(count.PeakEstimatedBytes, 1, budget);
        engine.DeleteFromMeasurement("db", "autogen", "cpu", 600, 699);
        var afterDelete = engine.CountPointsByField("db", "autogen", "cpu", null, null, fields, null, CancellationToken.None);
        Assert.NotNull(afterDelete);
        Assert.Equal(8L * 1401, afterDelete.FieldCounts["value"]);
        var outcome = new QueryExecutor(maxQueryMemoryBytes: budget).ExecuteWithReport(engine, "db", "SELECT count(value) FROM cpu");
        Assert.Null(outcome.Report.Error);
        Assert.Equal(8L * 1401, Convert.ToInt64(Assert.Single(Assert.Single(outcome.Response.Results[0].Series!).Values)[1]));
        Assert.InRange(outcome.Report.PeakEstimatedMemoryBytes, 1, budget);
    }

    [Fact]
    public async Task CountFallback_OversizedSingleClusterFailsClearlyRatherThanAllocatingUnboundedSet()
    {
        using var engine = new TsdbEngine(_root, flushThreshold: 100000, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0, maxQueryMemoryBytes: 64 * 1024);
        for (var batch = 0; batch < 2; batch++)
        {
            await engine.WriteAsync("db", "autogen", Enumerable.Range(1, 1000).Select(t => P(0, t)).ToList());
            engine.FlushAll();
        }
        var ex = Assert.Throws<InvalidOperationException>(() =>
            engine.CountPointsByField("db", "autogen", "cpu", null, null, new() { "value" }, null, CancellationToken.None));
        Assert.Contains("query memory limit exceeded", ex.Message);
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(4096L)]
    public async Task MetadataAdmissionCap_RecoveryAndMultiSeriesReadsNeverOmitUncachedFiles(long budget)
    {
        using (var engine = new TsdbEngine(_root, flushThreshold: 100000, rpCheckIntervalMs: 0,
                   flushIntervalMs: 0, compactionIntervalMs: 0, maxSegmentMetadataCacheBytes: budget))
        {
            for (var batch = 1; batch <= 12; batch++)
            {
                await engine.WriteAsync("db", "autogen", [P(0, batch), P(1, batch)]);
                engine.FlushAll();
            }
            Verify(engine, budget);
            engine.CompactNow();
            Verify(engine, budget);
        }
        using var reopened = new TsdbEngine(_root, rpCheckIntervalMs: 0, flushIntervalMs: 0,
            compactionIntervalMs: 0, maxSegmentMetadataCacheBytes: budget);
        reopened.Recover();
        Verify(reopened, budget);
    }

    [Fact]
    public async Task EmptyResolvedSeriesFilter_NeverCountsBufferedPointsFromOtherSeries()
    {
        using var engine = new TsdbEngine(_root, flushThreshold: 100000, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0);
        await engine.WriteAsync("db", "autogen", [P(0, 1), P(1, 2)]);
        Assert.Empty(engine.ReadBufferedPoints("db", "autogen", "cpu", null, null, null, new HashSet<string>()));
        Assert.Null(engine.CountPointsByField("db", "autogen", "cpu", null, null,
            new HashSet<string> { "value" }, new HashSet<string>(), CancellationToken.None));
        var result = new QueryExecutor().ExecuteWithReport(engine, "db",
            "SELECT count(value) FROM cpu WHERE host='s0' AND host='s1'");
        Assert.Null(result.Report.Error);
        Assert.All(result.Response.Results[0].Series ?? [], series =>
            Assert.All(series.Values, row => Assert.True(row[1] == null || Convert.ToInt64(row[1]) == 0)));
    }

    private static void Verify(TsdbEngine engine, long budget)
    {
        var stats = engine.GetMetadataCacheBudgetStats();
        Assert.True(stats.EstimatedBytes <= budget);
        Assert.Equal(budget, stats.LimitBytes);
        Assert.Equal(2, engine.GetSeriesCardinality("db"));
        var query = new QueryExecutor();
        var aggregate = query.ExecuteWithReport(engine, "db", "SELECT count(value),sum(value) FROM cpu WHERE host =~ /^s[01]$/");
        Assert.Null(aggregate.Report.Error);
        var row = Assert.Single(Assert.Single(aggregate.Response.Results[0].Series!).Values);
        Assert.Equal(24L, Convert.ToInt64(row[1]));
        Assert.Equal(156d, row[2]);
        var raw = query.ExecuteWithReport(engine, "db", "SELECT value FROM cpu WHERE host='s1' ORDER BY time DESC LIMIT 4");
        Assert.Null(raw.Report.Error);
        var rawSeries = Assert.Single(raw.Response.Results[0].Series!);
        var valueColumn = rawSeries.Columns.IndexOf("value");
        Assert.True(valueColumn >= 0);
        Assert.Equal(new[] { 12d, 11d, 10d, 9d }, rawSeries.Values
            .Select(r => Convert.ToDouble(r[valueColumn])));
        stats = engine.GetMetadataCacheBudgetStats();
        Assert.True(stats.EstimatedBytes <= budget);
    }
}
