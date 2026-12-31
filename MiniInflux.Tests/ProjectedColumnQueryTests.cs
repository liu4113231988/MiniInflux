using MiniInflux.Net10.Model;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class ProjectedColumnQueryTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"mini_projected_{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    private TsdbEngine Engine(string name) => new(Path.Combine(_root, name), flushThreshold: 100000,
        rpCheckIntervalMs: 0, flushIntervalMs: 0, compactionIntervalMs: 0);
    private static Point P(string host, long time, double value) => new()
    {
        Measurement = "cpu", TimestampNs = time,
        Tags = new() { ["host"] = host, ["site"] = "east" },
        Fields = new() { ["value"] = FieldValue.FromDouble(value) }
    };
    private static QueryExecutionOutcome Q(TsdbEngine engine, string sql) =>
        new QueryExecutor().ExecuteWithReport(engine, "db", sql);
    private static void Same(QueryExecutionOutcome expected, QueryExecutionOutcome actual)
    {
        Assert.Null(expected.Response.Results[0].Error);
        Assert.Null(actual.Response.Results[0].Error);
        var x = expected.Response.Results[0].Series!;
        var y = actual.Response.Results[0].Series!;
        Assert.Equal(x.Count, y.Count);
        for (var i = 0; i < x.Count; i++)
        {
            Assert.Equal(x[i].Name, y[i].Name);
            Assert.Equal(x[i].Tags, y[i].Tags);
            Assert.Equal(x[i].Columns, y[i].Columns);
            Assert.Equal(x[i].Values.Count, y[i].Values.Count);
            for (var j = 0; j < x[i].Values.Count; j++) Assert.Equal(x[i].Values[j], y[i].Values[j]);
        }
    }

    [Fact]
    public async Task SingleSeriesRaw_ProjectedHistory_MatchesPointMerge()
    {
        using var disk = Engine("disk");
        using var mem = Engine("mem");
        var points = Enumerable.Range(1, 150).Select(i => P("a", i, i / 3.0)).ToList();
        await disk.WriteAsync("db", "autogen", points.Take(70).ToList());
        disk.FlushAll();
        await disk.WriteAsync("db", "autogen", points.Skip(70).ToList());
        disk.FlushAll();
        await mem.WriteAsync("db", "autogen", points);
        var query = "SELECT value AS v FROM cpu WHERE host='a' AND time >= 20 AND time < 139 ORDER BY time ASC OFFSET 3";
        var actual = Q(disk, query);
        Assert.True(actual.Report.UsedProjectedColumnScan);
        Assert.Equal(0, actual.Report.PointsMaterialized);
        Same(Q(mem, query), actual);
    }

    [Theory]
    [InlineData("host")]
    [InlineData("site")]
    [InlineData("*")]
    public async Task GroupByTime_ProjectedColumns_PreservesChronologicalSumsAndWindows(string group)
    {
        using var disk = Engine("disk");
        using var mem = Engine("mem");
        // Ill-conditioned sums make accidental changes in arithmetic order visible.
        var points = Enumerable.Range(1, 80).SelectMany(i => new[]
        {
            P("a", i, i % 3 == 0 ? 1e16 : 1),
            P("b", i, i % 3 == 0 ? -1e16 : 2)
        }).ToList();
        await disk.WriteAsync("db", "autogen", points.Take(70).ToList());
        disk.FlushAll();
        await disk.WriteAsync("db", "autogen", points.Skip(70).ToList());
        disk.FlushAll();
        await mem.WriteAsync("db", "autogen", points);
        var query = $"SELECT sum(value),mean(value),min(value),max(value),count(value) FROM cpu WHERE time >= 2 AND time <= 79 GROUP BY time(10ns,3ns),{group} fill(none) ORDER BY time DESC LIMIT 5 OFFSET 1";
        var actual = Q(disk, query);
        Assert.True(actual.Report.UsedProjectedColumnScan);
        Same(Q(mem, query), actual);
    }

    [Fact]
    public async Task ExplainAnalyze_ReportsRequestLocalProjectionPhases()
    {
        using var disk = Engine("profile");
        await disk.WriteAsync("db", "autogen", Enumerable.Range(1, 80)
            .SelectMany(i => new[] { P("a", i, i), P("b", i, -i) }).ToList());
        disk.FlushAll();
        const string sql = "SELECT sum(value),count(value) FROM cpu GROUP BY time(10ns),site";
        Dictionary<string, object?> Rows(string command)
        {
            var response = Q(disk, command).Response.Results[0];
            Assert.Null(response.Error);
            return Assert.Single(response.Series!).Values.ToDictionary(row => (string)row[0]!, row => row[1]);
        }

        var plans = await Task.WhenAll(Enumerable.Range(0, 4)
            .Select(_ => Task.Run(() => Rows("EXPLAIN ANALYZE " + sql))));
        foreach (var plan in plans)
        {
            Assert.Equal(true, plan["used_projected_column_scan"]);
            Assert.Equal(1L, plan["projected_read_calls"]);
            Assert.Equal(1L, plan["projected_aggregate_calls"]);
            Assert.True((long)plan["column_decode_calls"]! > 0);
            Assert.True((double)plan["projected_read_ms"]! >= 0);
            Assert.True((double)plan["column_decode_ms"]! >= 0);
        }

        var explain = Rows("EXPLAIN " + sql);
        Assert.False(explain.ContainsKey("projected_read_ms"));
        Assert.Equal(0L, explain["scanned_points"]);
        Assert.Null(Q(disk, sql).Response.Results[0].Error);
    }

    [Fact]
    public async Task OverlappingAndBufferedWrites_UseMergeAndPreserveLatestValue()
    {
        using var disk = Engine("disk");
        await disk.WriteAsync("db", "autogen", [P("a", 1, 1), P("a", 2, 2)]);
        disk.FlushAll();
        await disk.WriteAsync("db", "autogen", [P("a", 1, 20)]);
        var query = "SELECT count(value),sum(value) FROM cpu GROUP BY time(10ns),host";
        var buffered = Q(disk, query);
        Assert.False(buffered.Report.UsedProjectedColumnScan);
        Assert.Equal(22d, buffered.Response.Results[0].Series![0].Values[0][2]);
        disk.FlushAll();
        var overlap = Q(disk, query);
        Assert.False(overlap.Report.UsedProjectedColumnScan);
        Same(buffered, overlap);
        disk.DeleteFromMeasurement("db", "autogen", "cpu", 2, 2);
        var deleted = Q(disk, query);
        Assert.False(deleted.Report.UsedProjectedColumnScan);
        Assert.Equal(20d, deleted.Response.Results[0].Series![0].Values[0][2]);
    }
}
