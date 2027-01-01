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
    public async Task MetadataAggregate_MultipleSeriesOneFile_LateWritesAndDeletesRemainExact()
    {
        using var engine = Engine("metadata-multi-series");
        await engine.WriteAsync("db", "autogen", [P("a", 1, 1), P("b", 2, 2), P("a", 3, 3), P("b", 4, 4)]);
        engine.FlushAll();
        const string sum = "SELECT sum(value),count(value) FROM cpu WHERE host =~ /^(a|b)$/";
        var initial = Q(engine, sum);
        Assert.True(initial.Report.UsedAggregatePushdown);
        var row = Assert.Single(Assert.Single(initial.Response.Results[0].Series!).Values);
        Assert.Equal(10d, row[1]);
        Assert.Equal(4L, Convert.ToInt64(row[2]));
        await engine.WriteAsync("db", "autogen", [P("a", 5, 5), P("b", 6, 6)]);
        var disjoint = Q(engine, sum);
        Assert.True(disjoint.Report.UsedAggregatePushdown);
        row = Assert.Single(Assert.Single(disjoint.Response.Results[0].Series!).Values);
        Assert.Equal(21d, row[1]);
        Assert.Equal(6L, Convert.ToInt64(row[2]));
        // A late replacement overlaps a block. Metadata cannot count or sum it twice.
        await engine.WriteAsync("db", "autogen", [P("a", 3, 300)]);
        var overlap = Q(engine, sum);
        row = Assert.Single(Assert.Single(overlap.Response.Results[0].Series!).Values);
        Assert.Equal(318d, row[1]);
        Assert.Equal(6L, Convert.ToInt64(row[2]));
        engine.DeleteFromMeasurement("db", "autogen", "cpu", 3, 3);
        var deleted = Q(engine, sum);
        row = Assert.Single(Assert.Single(deleted.Response.Results[0].Series!).Values);
        Assert.Equal(18d, row[1]);
        Assert.Equal(5L, Convert.ToInt64(row[2]));
        var countOnly = Q(engine, "SELECT count(value) FROM cpu WHERE host =~ /^(a|b)$/");
        Assert.Equal(5L, Convert.ToInt64(Assert.Single(Assert.Single(countOnly.Response.Results[0].Series!).Values)[1]));
    }

    [Fact]
    public async Task StreamingAggregates_ShareOnlyIdenticalFieldStateAndPreserveAliases()
    {
        using var engine = Engine("shared-aggregate");
        var points = new List<Point>
        {
            P("a", 1, 1), P("b", 2, 2), P("a", 3, 3), P("b", 4, 4)
        };
        points[0].Fields["other"] = FieldValue.FromDouble(10);
        points[2].Fields["other"] = FieldValue.FromDouble(30);
        await engine.WriteAsync("db", "autogen", points);
        const string sql = "SELECT sum(value) AS s,mean(value) AS a,count(other) AS oc,max(value) AS mx,"
            + "min(other) AS omin,sum(other) AS os,count(value) AS c,sum(value) AS again FROM cpu GROUP BY time(10ns)";
        var before = Q(engine, sql);
        Assert.True(before.Report.UsedStreamingAggregate);
        Assert.False(before.Report.UsedProjectedColumnScan);
        var row = Assert.Single(Assert.Single(before.Response.Results[0].Series!).Values);
        Assert.Equal(new object?[] { 10d, 2.5d, 2L, 4d, 10d, 40d, 4L, 10d }, row.Skip(1).ToArray());
        engine.FlushAll();
        Same(before, Q(engine, sql));
    }

    [Fact]
    public async Task HistoricalWindowSkipsOnlyDisjointBufferGenerations()
    {
        using var disk = Engine("buffer-range");
        await disk.WriteAsync("db", "autogen", [P("a", 1, 1), P("a", 2, 2)]);
        disk.FlushAll();
        await disk.WriteAsync("db", "autogen", [P("a", 1000, 10), P("b", 2000, 20)]);
        const string history = "SELECT count(value),sum(value) FROM cpu WHERE time >= 1 AND time <= 2 GROUP BY time(10ns)";
        var historical = Q(disk, history);
        Assert.True(historical.Report.UsedProjectedColumnScan);
        Assert.Equal(3d, Assert.Single(Assert.Single(historical.Response.Results[0].Series!).Values)[2]);
        // Out-of-order duplicate widens the active range and must force LWW merge.
        await disk.WriteAsync("db", "autogen", [P("a", 2, 100)]);
        var updated = Q(disk, history);
        Assert.False(updated.Report.UsedProjectedColumnScan);
        Assert.Equal(101d, Assert.Single(Assert.Single(updated.Response.Results[0].Series!).Values)[2]);
        var recent = Q(disk, "SELECT value FROM cpu WHERE time >= 1000 AND time <= 2000 ORDER BY time ASC");
        Assert.Equal(2, recent.Response.Results[0].Series!.Sum(s => s.Values.Count));
        disk.FlushAll();
        // A new generation must not inherit the previous range, including at exact boundaries.
        await disk.WriteAsync("db", "autogen", [P("a", 2, 200)]);
        var afterFlush = Q(disk, history);
        Assert.Equal(201d, Assert.Single(Assert.Single(afterFlush.Response.Results[0].Series!).Values)[2]);
    }

    [Fact]
    public async Task ReplayedAndFlushingBuffersKeepLateWritesVisible()
    {
        var path = Path.Combine(_root, "replay-range");
        using (var disk = new TsdbEngine(path, flushThreshold: 100000, rpCheckIntervalMs: 0,
                   flushIntervalMs: 0, compactionIntervalMs: 0, walSyncOnWrite: true))
        {
            await disk.WriteAsync("db", "autogen", [P("a", 1, 1)]);
            disk.FlushAll();
        }
        // Emulate a crash with a durable but not yet checkpointed WAL append.
        using (var wal = new WalManager(Path.Combine(path, "wal"), syncOnWrite: true))
            wal.AppendBatch("db", "autogen", [P("a", 9000, 9), P("a", 1, 10)]);
        using var reopened = new TsdbEngine(path, flushThreshold: 4096, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0);
        reopened.Recover();
        Assert.True(reopened.GetBufferedPointCount() >= 2);
        const string sql = "SELECT count(value),sum(value) FROM cpu WHERE time >= 1 AND time <= 1 GROUP BY time(10ns)";
        Assert.Equal(10d, Assert.Single(Assert.Single(Q(reopened, sql).Response.Results[0].Series!).Values)[2]);
        await reopened.WriteAsync("db", "autogen", Enumerable.Range(0, 4200)
            .Select(i => P("a", 10000 + i, i)).ToList());
        await reopened.WriteAsync("db", "autogen", [P("a", 1, 15)]);
        for (var i = 0; i < 5; i++)
            Assert.Equal(15d, Assert.Single(Assert.Single(Q(reopened, sql).Response.Results[0].Series!).Values)[2]);
        reopened.FlushAll();
        Assert.Equal(15d, Assert.Single(Assert.Single(Q(reopened, sql).Response.Results[0].Series!).Values)[2]);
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
