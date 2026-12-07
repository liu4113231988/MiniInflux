using MiniInflux.Net10.Model;
using MiniInflux.Net10.Protocol;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;
using System.Text;

namespace MiniInflux.Tests;

public class MediumPriorityFixTests : IDisposable
{
    private readonly string _testDir;

    public MediumPriorityFixTests()
    {
        _testDir = Path.Combine(Path.GetTempPath(), $"miniinflux_medium_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_testDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_testDir))
            Directory.Delete(_testDir, true);
    }

    [Fact]
    public void Parser_ParsesShowSeriesAndOffset()
    {
        var show = InfluxQlParser.Parse("SHOW SERIES FROM cpu");
        Assert.Equal(QueryKind.ShowSeries, show.Kind);
        Assert.Equal("cpu", show.Measurement);

        var select = InfluxQlParser.Parse("SELECT value FROM cpu OFFSET 2 LIMIT 5");
        Assert.Equal(2, select.Offset);
        Assert.Equal(5, select.Limit);
    }

    [Fact]
    public async Task ShowSeriesAndCardinality_ReturnExpectedValues()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server02", 2),
            Point("mem", "used", 3, "server01", 3)
        ]);
        var executor = new QueryExecutor();

        var series = await executor.ExecuteAsync(engine, "testdb", "SHOW SERIES FROM cpu");
        Assert.Equal(2, series.Results[0].Series![0].Values.Count);

        var cardinality = await executor.ExecuteAsync(engine, "testdb", "SHOW SERIES CARDINALITY FROM cpu");
        Assert.Equal(2, cardinality.Results[0].Series![0].Values[0][0]);

        var measurements = await executor.ExecuteAsync(engine, "testdb", "SHOW MEASUREMENT CARDINALITY");
        Assert.Equal(2, measurements.Results[0].Series![0].Values[0][0]);
    }

    [Fact]
    public async Task Offset_SkipsRows()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2),
            Point("cpu", "value", 3, "server01", 3)
        ]);

        var response = await new QueryExecutor().ExecuteAsync(engine, "testdb", "SELECT value FROM cpu OFFSET 1 LIMIT 1");

        var row = Assert.Single(response.Results[0].Series![0].Values);
        Assert.Equal(2.0, row[^1]);
    }

    [Fact]
    public async Task RawDescLimit_ReadsBufferedSeriesDescending()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2),
            Point("cpu", "value", 3, "server01", 3)
        ]);

        var response = await new QueryExecutor().ExecuteAsync(engine, "testdb",
            "SELECT * FROM cpu WHERE host='server01' ORDER BY time DESC LIMIT 2");

        var rows = response.Results[0].Series![0].Values;
        Assert.Equal(2, rows.Count);
        Assert.Equal(3.0, rows[0][^1]);
        Assert.Equal(2.0, rows[1][^1]);
    }

    [Fact]
    public async Task RawDescLimit_WithMultipleSeries_UsesLimitPushdown()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 2);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("INDEX", "value", 1, "series01", 1),
            Point("INDEX", "value", 2, "series02", 2),
            Point("INDEX", "value", 3, "series01", 3),
            Point("INDEX", "value", 4, "series02", 4)
        ]);
        engine.FlushAll();

        var outcome = new QueryExecutor().ExecuteWithReport(engine, "testdb", "SELECT * FROM \"INDEX\" ORDER BY time DESC LIMIT 2");

        var rows = Assert.Single(outcome.Response.Results[0].Series!).Values;
        Assert.True(outcome.Report.UsedStreamingRawSelect);
        Assert.Equal(0, outcome.Report.PointsMaterialized);
        Assert.Equal(2, rows.Count);
        Assert.Equal(4.0, rows[0][^1]);
        Assert.Equal(3.0, rows[1][^1]);
    }

    [Fact]
    public async Task RawDescLimit_LargeSegments_PrunesColumnsAndMergesRowsAtCutoff()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 100_000, walFsync: false,
            flushIntervalMs: 0, compactionIntervalMs: 0, maxQueryMemoryBytes: 64 * 1024);
        List<Point> historical =
        [
            Point("INDEX", "quality", 10, "a", 2000),
            Point("INDEX", "quality", 20, "b", 2000),
            Point("INDEX", "value", 1, "a", 2000),
            Point("INDEX", "value", 2, "b", 2000),
        ];
        for (var series = 0; series < 240; series++)
            for (var time = 1; time <= 128; time++)
                historical.Add(Point("INDEX", "value", time, $"old{series:000}", time));
        await engine.WriteAsync("testdb", "autogen", historical);
        engine.FlushAll();

        await engine.WriteAsync("testdb", "autogen",
        [
            Point("INDEX", "value", 22, "b", 2000),
            Point("INDEX", "value", 30, "z", 2000),
            Point("INDEX", "value", 99, "a", 2001),
        ]);
        engine.FlushAll();
        engine.DeleteFromMeasurement("testdb", "autogen", "INDEX", 2_001_000_000_000, 2_001_000_000_000);
        await engine.WriteAsync("testdb", "autogen", [Point("INDEX", "value", 11, "a", 2000)]);

        var executor = new QueryExecutor();
        var outcome = executor.ExecuteWithReport(engine, "testdb", "SELECT * FROM \"INDEX\" ORDER BY time DESC LIMIT 2");
        Assert.Null(outcome.Response.Results[0].Error);
        Assert.InRange(outcome.Report.SegmentColumnsRead, 1, 8);
        var seriesResult = Assert.Single(outcome.Response.Results[0].Series!);
        var host = seriesResult.Columns.IndexOf("host");
        var quality = seriesResult.Columns.IndexOf("quality");
        var value = seriesResult.Columns.IndexOf("value");
        Assert.Collection(seriesResult.Values,
            row => Assert.Equal(("a", 10.0, 11.0), (row[host], row[quality], row[value])),
            row => Assert.Equal(("b", 20.0, 22.0), (row[host], row[quality], row[value])));

        var bounded = executor.ExecuteWithReport(engine, "testdb",
            "SELECT * FROM \"INDEX\" WHERE time > 126s AND time < 2000s ORDER BY time DESC LIMIT 1 OFFSET 1");
        Assert.Null(bounded.Response.Results[0].Error);
        var row = Assert.Single(Assert.Single(bounded.Response.Results[0].Series!).Values);
        Assert.Equal("old001", row[host]);
        Assert.Equal(128.0, row[value]);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RawDescLimit_FilteredAndGroupedRows_UseBoundedPages(bool flush)
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 100_000, walFsync: false,
            flushIntervalMs: 0, compactionIntervalMs: 0, maxQueryMemoryBytes: 64 * 1024);
        var points = new List<Point>();
        for (var i = 0; i < 2000; i++)
        {
            var point = Point("INDEX", "value", i, i < 1000 ? "a" : "b", 2000);
            point.Tags["source"] = $"{i:0000}";
            point.Fields["keep"] = FieldValue.FromInteger(i % 43 == 0 ? 1 : 0);
            points.Add(point);
        }
        await engine.WriteAsync("testdb", "autogen", points);
        if (flush) engine.FlushAll();

        // Override a matching field without rewriting the selected field.
        var update = Point("INDEX", "keep", 0, "a", 2000);
        update.Tags["source"] = "0043";
        update.Fields["keep"] = FieldValue.FromInteger(0);
        await engine.WriteAsync("testdb", "autogen", [update]);

        var executor = new QueryExecutor(maxQueryMemoryBytes: 64 * 1024);
        var grouped = executor.ExecuteWithReport(engine, "testdb",
            "SELECT value FROM \"INDEX\" WHERE keep > 0 GROUP BY host ORDER BY time DESC LIMIT 2 OFFSET 1");
        Assert.Null(grouped.Response.Results[0].Error);
        Assert.Collection(grouped.Response.Results[0].Series!,
            first =>
            {
                Assert.Equal("a", first.Tags!["host"]);
                Assert.Equal([86.0, 129.0], first.Values.Select(row => (double)row[^1]!));
            },
            second =>
            {
                Assert.Equal("b", second.Tags!["host"]);
                Assert.Equal([1075.0, 1118.0], second.Values.Select(row => (double)row[^1]!));
            });
        Assert.InRange(grouped.Report.ScannedPoints, 100, 500);

        var filtered = executor.ExecuteWithReport(engine, "testdb",
            "SELECT value FROM \"INDEX\" WHERE keep > 0 ORDER BY time DESC LIMIT 2 OFFSET 1");
        Assert.Null(filtered.Response.Results[0].Error);
        Assert.Equal([86.0, 129.0], Assert.Single(filtered.Response.Results[0].Series!).Values.Select(row => (double)row[^1]!));
    }

    [Fact]
    public async Task RawDescLimit_GlobalRead_ReturnsNewestAcrossSeriesAndSegments()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 3);
        var points = new List<Point>();
        for (var s = 1; s <= 4; s++)
            for (var i = 1; i <= 3; i++)
                points.Add(Point("INDEX", "value", (i * 4 + s) * 10, $"server{s:00}", i * 4 + s));
        await engine.WriteAsync("testdb", "autogen", points);
        engine.FlushAll();

        var outcome = new QueryExecutor().ExecuteWithReport(engine, "testdb",
            "SELECT * FROM \"INDEX\" ORDER BY time DESC LIMIT 4");

        var rows = Assert.Single(outcome.Response.Results[0].Series!).Values;
        Assert.Equal(4, rows.Count);
        Assert.Equal(160.0, rows[0][^1]);
        Assert.Equal(150.0, rows[1][^1]);
        Assert.Equal(140.0, rows[2][^1]);
        Assert.Equal(130.0, rows[3][^1]);
        Assert.True(outcome.Report.UsedStreamingRawSelect);
        Assert.Equal(0, outcome.Report.PointsMaterialized);
        Assert.True(outcome.Report.SegmentColumnsRead > 0);
    }

    [Fact]
    public async Task RawAscLimit_GlobalRead_ReturnsOldestAcrossSeriesAndSegments()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 3);
        var points = new List<Point>();
        for (var s = 1; s <= 4; s++)
            for (var i = 1; i <= 3; i++)
                points.Add(Point("INDEX", "value", (i * 4 + s) * 10, $"server{s:00}", i * 4 + s));
        await engine.WriteAsync("testdb", "autogen", points);
        engine.FlushAll();

        var outcome = new QueryExecutor().ExecuteWithReport(engine, "testdb",
            "SELECT * FROM \"INDEX\" LIMIT 4");

        var rows = Assert.Single(outcome.Response.Results[0].Series!).Values;
        Assert.Equal(4, rows.Count);
        Assert.Equal(50.0, rows[0][^1]);
        Assert.Equal(60.0, rows[1][^1]);
        Assert.Equal(70.0, rows[2][^1]);
        Assert.Equal(80.0, rows[3][^1]);
        Assert.True(outcome.Report.UsedStreamingRawSelect);
        Assert.Equal(0, outcome.Report.PointsMaterialized);
        Assert.True(outcome.Report.SegmentColumnsRead > 0);
    }

    [Fact]
    public async Task RawAscLimit_GlobalRead_AppliesOffset()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2),
            Point("cpu", "value", 3, "server01", 3)
        ]);
        engine.FlushAll();

        var outcome = new QueryExecutor().ExecuteWithReport(engine, "testdb",
            "SELECT * FROM cpu OFFSET 1 LIMIT 1");

        if (outcome.Response.Results[0].Error != null)
            throw new Exception("query error: " + outcome.Response.Results[0].Error + " | report: " + outcome.Report.Error);
        var row = Assert.Single(outcome.Response.Results[0].Series![0].Values);
        Assert.Equal(2.0, row[^1]);
        Assert.True(outcome.Report.UsedStreamingRawSelect);
    }

    [Fact]
    public async Task Select_StringPredicate_MatchesLegacyFieldAndCurrentTag()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            new Point
            {
                Measurement = "INDEX",
                Tags = [],
                Fields = new Dictionary<string, FieldValue>
                {
                    ["tag"] = FieldValue.FromString("00CJA056301.OUT"),
                    ["value"] = FieldValue.FromDouble(1)
                },
                TimestampNs = 1
            },
            new Point
            {
                Measurement = "INDEX",
                Tags = new Dictionary<string, string> { ["tag"] = "00CJA056301.OUT" },
                Fields = new Dictionary<string, FieldValue> { ["value"] = FieldValue.FromDouble(2) },
                TimestampNs = 2
            }
        ]);

        var response = await new QueryExecutor().ExecuteAsync(engine, "testdb",
            "SELECT * FROM \"INDEX\" WHERE \"tag\"='00CJA056301.OUT'");

        var series = response.Results[0].Series![0];
        Assert.Equal(2, series.Values.Count);
        Assert.Equal(1, series.Columns.Count(column => column == "tag"));
        Assert.All(series.Values, row => Assert.Equal("00CJA056301.OUT", row[1]));
    }

    [Fact]
    public async Task Select_LegacyTagFieldsAtSameTimestamp_RetainsEachLogicalSeries()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await WriteLegacyTagPoint(engine, "tag-a", 1);
        engine.FlushAll();
        await WriteLegacyTagPoint(engine, "tag-b", 2);
        engine.FlushAll();

        var response = await new QueryExecutor().ExecuteAsync(engine, "testdb", "SELECT * FROM \"INDEX\"");

        Assert.Equal(2, response.Results[0].Series![0].Values.Count);
    }

    private static Task WriteLegacyTagPoint(TsdbEngine engine, string tag, double value) =>
        engine.WriteAsync("testdb", "autogen",
        [
            new Point
            {
                Measurement = "INDEX",
                Tags = [],
                Fields = new Dictionary<string, FieldValue>
                {
                    ["tag"] = FieldValue.FromString(tag),
                    ["value"] = FieldValue.FromDouble(value)
                },
                TimestampNs = 1
            }
        ]);

    [Fact]
    public async Task RawDescLimitFastJson_UsesEpochNs()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2),
            Point("cpu", "value", 3, "server01", 3)
        ]);

        var outcome = new QueryExecutor().TryExecuteBufferedRawDescendingJson(
            engine,
            "testdb",
            "SELECT * FROM cpu WHERE host='server01' ORDER BY time DESC LIMIT 1",
            "ns");

        Assert.NotNull(outcome);
        var json = Encoding.UTF8.GetString(outcome.Json);
        Assert.Contains("\"results\"", json);
        Assert.DoesNotContain("\"Tags\":null", json);
        Assert.Contains("[3000000000,3", json);
        Assert.DoesNotContain("1970-", json);
    }

    [Fact]
    public async Task RawDescLimitFastJson_WorksAfterFlush()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 2);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2),
            Point("cpu", "value", 3, "server01", 3)
        ]);
        engine.FlushAll();

        var outcome = new QueryExecutor().TryExecuteBufferedRawDescendingJson(
            engine,
            "testdb",
            "SELECT * FROM cpu WHERE host='server01' ORDER BY time DESC LIMIT 2",
            "ns");

        Assert.NotNull(outcome);
        Assert.True(outcome.Report.UsedStreamingRawSelect);
        Assert.Equal(0, outcome.Report.PointsMaterialized);
        Assert.Equal("segment-limit", outcome.Report.LimitPushdownStopReason);
        var json = Encoding.UTF8.GetString(outcome.Json);
        Assert.Contains("[3000000000,3", json);
        Assert.Contains("[2000000000,2", json);
    }

    [Fact]
    public async Task RawDescLimit_WithSegments_UsesLimitPushdown()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 2);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2),
            Point("cpu", "value", 3, "server01", 3)
        ]);
        engine.FlushAll();

        var outcome = new QueryExecutor().ExecuteWithReport(engine, "testdb",
            "SELECT * FROM cpu WHERE host='server01' ORDER BY time DESC LIMIT 2");

        var rows = outcome.Response.Results[0].Series![0].Values;
        Assert.True(outcome.Report.UsedStreamingRawSelect);
        Assert.Equal(2, rows.Count);
        Assert.Equal(3.0, rows[0][^1]);
        Assert.Equal(2.0, rows[1][^1]);
        Assert.Equal(0, outcome.Report.PointsMaterialized);
        Assert.True(outcome.Report.SegmentColumnsRead > 0);
        Assert.Equal("segment-limit", outcome.Report.LimitPushdownStopReason);
    }

    [Fact]
    public async Task FillLinear_InterpolatesMissingBucket()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 10, "server01", 0),
            Point("cpu", "value", 30, "server01", 120)
        ]);

        var response = await new QueryExecutor().ExecuteAsync(engine, "testdb",
            "SELECT mean(value) FROM cpu WHERE time >= 0 AND time <= 120000000000 GROUP BY time(1m) fill(linear)");

        var values = response.Results[0].Series![0].Values;
        Assert.Equal(3, values.Count);
        Assert.Equal(20.0, values[1][1]);
    }

    [Fact]
    public async Task SequenceFunctions_ReturnPerPointRows()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 10, "server01", 1),
            Point("cpu", "value", 20, "server01", 2),
            Point("cpu", "value", 35, "server01", 3)
        ]);

        var response = await new QueryExecutor().ExecuteAsync(engine, "testdb", "SELECT difference(value),cumulative_sum(value) FROM cpu");

        var rows = response.Results[0].Series![0].Values;
        Assert.Equal(3, rows.Count);
        Assert.Equal(10.0, rows[1][1]);
        Assert.Equal(30.0, rows[1][2]);
    }

    [Fact]
    public async Task OrderByDescAndSeriesWindow_AppliesToGroupedResults()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 10, "server01", 0),
            Point("cpu", "value", 20, "server01", 60),
            Point("cpu", "value", 30, "server02", 0),
            Point("cpu", "value", 40, "server02", 60)
        ]);

        var response = await new QueryExecutor().ExecuteAsync(engine, "testdb",
            "SELECT mean(value) FROM cpu WHERE time >= 0 AND time <= 60000000000 GROUP BY time(1m),host ORDER BY time DESC SLIMIT 1 SOFFSET 1");

        var series = Assert.Single(response.Results[0].Series!);
        Assert.Equal("server02", series.Tags!["host"]);
        Assert.Equal(2, series.Values.Count);
        Assert.True(string.CompareOrdinal(series.Values[0][0]?.ToString(), series.Values[1][0]?.ToString()) > 0);
    }

    [Fact]
    public async Task DerivativeWithUnitAndIntegral_ReturnExpectedValues()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 10, "server01", 0),
            Point("cpu", "value", 20, "server01", 30),
            Point("cpu", "value", 50, "server01", 60)
        ]);

        var derivative = await new QueryExecutor().ExecuteAsync(engine, "testdb",
            "SELECT derivative(value, 1m) FROM cpu ORDER BY time DESC");
        var derivativeRows = derivative.Results[0].Series![0].Values;
        Assert.Equal(2, derivativeRows.Count);
        Assert.Equal(60.0, derivativeRows[0][1]);
        Assert.Equal(20.0, derivativeRows[1][1]);

        var integral = await new QueryExecutor().ExecuteAsync(engine, "testdb",
            "SELECT integral(value, 1s) FROM cpu");
        var integralRows = integral.Results[0].Series![0].Values;
        Assert.Equal(2, integralRows.Count);
        Assert.Equal(450.0, integralRows[0][1]);
        Assert.Equal(1500.0, integralRows[1][1]);
    }

    [Fact]
    public async Task TopAndBottom_ReturnRankedPoints()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 10, "server01", 1),
            Point("cpu", "value", 30, "server01", 2),
            Point("cpu", "value", 20, "server01", 3)
        ]);

        var top = await new QueryExecutor().ExecuteAsync(engine, "testdb", "SELECT top(value, 2) FROM cpu");
        var topRows = top.Results[0].Series![0].Values;
        Assert.Equal(2, topRows.Count);
        Assert.Equal(30.0, topRows[0][1]);
        Assert.Equal(20.0, topRows[1][1]);

        var bottom = await new QueryExecutor().ExecuteAsync(engine, "testdb", "SELECT bottom(value, 1) FROM cpu");
        var bottomRow = Assert.Single(bottom.Results[0].Series![0].Values);
        Assert.Equal(10.0, bottomRow[1]);
    }

    [Fact]
    public async Task GroupByTag_AllowsTopAndBottomFunctions()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 10, "server01", 1),
            Point("cpu", "value", 30, "server01", 2),
            Point("cpu", "value", 20, "server01", 3),
            Point("cpu", "value", 5, "server02", 1),
            Point("cpu", "value", 15, "server02", 2),
            Point("cpu", "value", 25, "server02", 3)
        ]);

        var top = await new QueryExecutor().ExecuteAsync(engine, "testdb", "SELECT top(value, 2) FROM cpu GROUP BY host");
        Assert.Null(top.Results[0].Error);
        Assert.Equal(2, top.Results[0].Series!.Count);
        var server01Top = Assert.Single(top.Results[0].Series!, s => s.Tags!["host"] == "server01");
        var server02Top = Assert.Single(top.Results[0].Series!, s => s.Tags!["host"] == "server02");
        Assert.Equal(2, server01Top.Values.Count);
        Assert.Equal(30.0, server01Top.Values[0][1]);
        Assert.Equal(20.0, server01Top.Values[1][1]);
        Assert.Equal(2, server02Top.Values.Count);
        Assert.Equal(15.0, server02Top.Values[0][1]);
        Assert.Equal(25.0, server02Top.Values[1][1]);

        var bottom = await new QueryExecutor().ExecuteAsync(engine, "testdb", "SELECT bottom(value, 1) FROM cpu GROUP BY host");
        Assert.Null(bottom.Results[0].Error);
        var server01Bottom = Assert.Single(bottom.Results[0].Series!, s => s.Tags!["host"] == "server01");
        var server02Bottom = Assert.Single(bottom.Results[0].Series!, s => s.Tags!["host"] == "server02");
        Assert.Single(server01Bottom.Values);
        Assert.Equal(10.0, server01Bottom.Values[0][1]);
        Assert.Single(server02Bottom.Values);
        Assert.Equal(5.0, server02Bottom.Values[0][1]);
    }

    [Fact]
    public async Task GroupByTime_AllowsSampleFunction()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2),
            Point("cpu", "value", 3, "server01", 3),
            Point("cpu", "value", 10, "server01", 61),
            Point("cpu", "value", 20, "server01", 62),
            Point("cpu", "value", 30, "server01", 63)
        ]);

        var response = await new QueryExecutor().ExecuteAsync(
            engine,
            "testdb",
            "SELECT sample(value, 2) FROM cpu WHERE time >= 0 AND time <= 120000000000 GROUP BY time(1m)");

        Assert.Null(response.Results[0].Error);
        var series = Assert.Single(response.Results[0].Series!);
        Assert.Equal(4, series.Values.Count);
        Assert.Equal(1.0, series.Values[0][1]);
        Assert.Equal(3.0, series.Values[1][1]);
        Assert.Equal(10.0, series.Values[2][1]);
        Assert.Equal(30.0, series.Values[3][1]);
    }

    [Fact]
    public async Task DropSeries_RemovesOnlyMatchingSeries()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server02", 2)
        ]);

        await new QueryExecutor().ExecuteAsync(engine, "testdb", "DROP SERIES FROM cpu WHERE host='server01'");

        var points = engine.ReadAllPoints("testdb", "autogen", "cpu", null, null);
        var point = Assert.Single(points);
        Assert.Equal("server02", point.Tags["host"]);
    }

    [Fact]
    public async Task QueryPointLimit_ReturnsError()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2)
        ]);

        var response = await new QueryExecutor(maxQueryPoints: 1).ExecuteAsync(engine, "testdb", "SELECT value FROM cpu");

        Assert.Contains("query point limit", response.Results[0].Error);
    }

    [Fact]
    public async Task BufferLimit_RejectsWrites()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000, maxBufferPoints: 1);
        await engine.WriteAsync("testdb", "autogen", [Point("cpu", "value", 1, "server01", 1)]);

        await Assert.ThrowsAsync<MemoryLimitExceededException>(() =>
            engine.WriteAsync("testdb", "autogen", [Point("cpu", "value", 2, "server01", 2)]));
    }

    [Fact]
    public async Task TagFilterWithSameNameAsNumericField_UsesSeriesIndexPushdown_WhenValueNonNumeric()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 2);
        await engine.WriteAsync("testdb", "autogen",
        [
            new Point
            {
                Measurement = "INDEX",
                Tags = new Dictionary<string, string> { ["tag"] = "00HAA10AA311XQ05.OUT" },
                Fields = new Dictionary<string, FieldValue>
                {
                    ["tag"] = FieldValue.FromDouble(99.0),
                    ["value"] = FieldValue.FromDouble(1)
                },
                TimestampNs = 1_000_000_000
            },
            new Point
            {
                Measurement = "INDEX",
                Tags = new Dictionary<string, string> { ["tag"] = "00HAA10AA311XQ05.OUT" },
                Fields = new Dictionary<string, FieldValue>
                {
                    ["tag"] = FieldValue.FromDouble(99.0),
                    ["value"] = FieldValue.FromDouble(2)
                },
                TimestampNs = 2_000_000_000
            },
            new Point
            {
                Measurement = "INDEX",
                Tags = new Dictionary<string, string> { ["tag"] = "OTHER_SERIES.OUT" },
                Fields = new Dictionary<string, FieldValue>
                {
                    ["tag"] = FieldValue.FromDouble(88.0),
                    ["value"] = FieldValue.FromDouble(100)
                },
                TimestampNs = 3_000_000_000
            }
        ]);
        engine.FlushAll();

        var outcome = new QueryExecutor().ExecuteWithReport(engine, "testdb",
            "SELECT * FROM \"INDEX\" WHERE \"tag\"='00HAA10AA311XQ05.OUT' ORDER BY time DESC LIMIT 10");

        Assert.True(outcome.Report.UsedSeriesIndexPushdown,
            "Series index pushdown should apply when filter value cannot match numeric field type.");
        Assert.Null(outcome.Response.Results[0].Error);
        var rows = Assert.Single(outcome.Response.Results[0].Series!).Values;
        Assert.Equal(2, rows.Count);
        Assert.Equal(2.0, rows[0][^1]);
        Assert.Equal(1.0, rows[1][^1]);
    }

    [Fact]
    public async Task MixedSeriesBufferAndFlushed_UsesHybridPath()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1000);
        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 1, "server01", 1),
            Point("cpu", "value", 2, "server01", 2)
        ]);
        engine.FlushAll();

        await engine.WriteAsync("testdb", "autogen",
        [
            Point("cpu", "value", 3, "server02", 3)
        ]);

        var outcome = new QueryExecutor().ExecuteWithReport(engine, "testdb",
            "SELECT * FROM cpu ORDER BY time DESC LIMIT 3");

        Assert.Null(outcome.Response.Results[0].Error);
        var rows = Assert.Single(outcome.Response.Results[0].Series!).Values;
        Assert.Equal(3, rows.Count);
        Assert.Equal(3.0, rows[0][^1]);
        Assert.Equal(2.0, rows[1][^1]);
        Assert.Equal(1.0, rows[2][^1]);
    }

    private static Point Point(string measurement, string field, double value, string host, long seconds) => new()
    {
        Measurement = measurement,
        Tags = new Dictionary<string, string> { ["host"] = host },
        Fields = new Dictionary<string, FieldValue> { [field] = FieldValue.FromDouble(value) },
        TimestampNs = seconds * 1_000_000_000
    };
}
