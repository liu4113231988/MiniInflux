using MiniInflux.Net10.Model;
using MiniInflux.Net10.Protocol;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

/// <summary>
/// Compaction merges inputs with a streaming k-way merge; these tests pin the semantics the
/// previous whole-materialization merge provided: last-write-wins on duplicates and correct
/// output across MaxSegmentFileBytes chunk splits.
/// </summary>
public class StreamingCompactionTests : IDisposable
{
    private readonly string _testDir;

    public StreamingCompactionTests()
    {
        _testDir = Path.Combine(Path.GetTempPath(), $"miniinflux_smc_{Guid.NewGuid():N}");
        Directory.CreateDirectory(_testDir);
    }

    public void Dispose()
    {
        if (Directory.Exists(_testDir))
            Directory.Delete(_testDir, true);
    }

    private static Point PointAt(double value, long timestampNs, string host = "server01") => new()
    {
        Measurement = "cpu",
        Tags = new Dictionary<string, string> { ["host"] = host },
        Fields = new Dictionary<string, FieldValue> { ["value"] = FieldValue.FromDouble(value) },
        TimestampNs = timestampNs
    };

    private static long Ns(long seconds) => seconds * 1_000_000_000L;

    [Fact]
    public void ImportCompaction_PacksChronologicalBatchesAndKeepsLatestDuplicate()
    {
        using (var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0))
        {
            const int batches = 66;
            for (int i = 0; i < batches; i++)
            {
                engine.Write("db", "autogen", [PointAt(i, Ns(1)), PointAt(i, Ns(i + 2))]);
                if (i is 32 or 63)
                    engine.CompactImportSegments("db", "autogen", finish: false);
            }
            engine.CompactImportSegments("db", "autogen", finish: true);
            var files = Directory.GetFiles(_testDir, "*.seg", SearchOption.AllDirectories);
            Assert.Equal(3, files.Length); // two 32-file packs and a packed two-file tail
            Assert.All(files, x => Assert.StartsWith("l1-", Path.GetFileName(x)));
        }

        using var reopened = new TsdbEngine(_testDir, rpCheckIntervalMs: 0, flushIntervalMs: 0, compactionIntervalMs: 0);
        reopened.Recover();
        var points = reopened.ReadAllPoints("db", "autogen", "cpu", null, null);
        Assert.Equal(67, points.Count);
        Assert.Equal(65d, points.Single(p => p.TimestampNs == Ns(1)).Fields["value"].Float);
        for (int i = 0; i < 66; i++)
            Assert.Equal((double)i, points.Single(p => p.TimestampNs == Ns(i + 2)).Fields["value"].Float);
    }

    [Fact]
    public void ImportCompaction_MissingInputFailsInsteadOfPublishingPartialOutput()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0);
        engine.Write("db", "autogen", [PointAt(1, Ns(1))]);
        engine.Write("db", "autogen", [PointAt(2, Ns(2))]);
        var files = Directory.GetFiles(_testDir, "*.seg", SearchOption.AllDirectories);
        Assert.Equal(2, files.Length);
        File.Delete(files[0]);
        Assert.Throws<IOException>(() => engine.CompactImportSegments("db", "autogen", finish: true));
        Assert.True(File.Exists(files[1]));
    }

    [Fact]
    public void Compaction_PublishTimeout_KeepsRegisteredInputsAndRemovesUnpublishedOutputs()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0);
        engine.Write("db", "autogen", [PointAt(1, Ns(1))]);
        engine.Write("db", "autogen", [PointAt(2, Ns(2))]);
        var inputs = Directory.GetFiles(_testDir, "*.seg", SearchOption.AllDirectories).Order().ToArray();
        var compactor = new Compactor(engine.Meta, new ShardManager(engine.RootPath, engine.Meta),
            engine.Tombstones, engine.Schema, maxL0Segments: 2, maxL1Segments: 99,
            health: engine.Health, beginPublish: () => throw new TimeoutException("test publish timeout"));
        Assert.Equal(0, compactor.CompactAll());
        Assert.Equal("compaction_publish", engine.Health.LastFailureComponent);
        Assert.Equal(inputs, Directory.GetFiles(_testDir, "*.seg", SearchOption.AllDirectories).Order().ToArray());
        Assert.Equal(2, engine.ReadAllPoints("db", "autogen", "cpu", null, null).Count);
    }

    [Fact]
    public async Task CompactAll_InterleavedDuplicateTimestamps_NewestInputWins()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0, flushIntervalMs: 0, compactionIntervalMs: 0);
        // L0 batch A (older values), then L0 batch B overwriting part of the range.
        await engine.WriteAsync("testdb", "autogen",
            [PointAt(1, Ns(1)), PointAt(2, Ns(2)), PointAt(3, Ns(3))]);
        engine.FlushAll();
        await engine.WriteAsync("testdb", "autogen",
            [PointAt(20, Ns(2)), PointAt(30, Ns(3)), PointAt(4, Ns(4))]);
        engine.FlushAll();

        var compactor = new Compactor(engine.Meta, new ShardManager(engine.RootPath, engine.Meta),
            engine.Tombstones, engine.Schema, maxL0Segments: 2, maxL1Segments: 99);
        Assert.Equal(1, compactor.CompactAll());

        var points = engine.ReadAllPoints("testdb", "autogen", "cpu", null, null)
            .OrderBy(p => p.TimestampNs).ToList();
        Assert.Equal(4, points.Count);
        Assert.Equal([1.0, 20.0, 30.0, 4.0], points.Select(p => p.Fields["value"].AsDouble()).ToList());
    }

    [Fact]
    public async Task CompactAll_MultiSeriesAndFields_AllGroupsMerged()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0, flushIntervalMs: 0, compactionIntervalMs: 0);
        var batch1 = new List<Point>();
        var batch2 = new List<Point>();
        for (var i = 0; i < 40; i++)
        {
            batch1.Add(PointAt(i, Ns(i + 1), $"host{i % 4}"));
            batch2.Add(PointAt(i + 100, Ns(i + 1), $"host{i % 4}"));
        }
        await engine.WriteAsync("testdb", "autogen", batch1);
        engine.FlushAll();
        await engine.WriteAsync("testdb", "autogen", batch2);
        engine.FlushAll();

        var compactor = new Compactor(engine.Meta, new ShardManager(engine.RootPath, engine.Meta),
            engine.Tombstones, engine.Schema, maxL0Segments: 2, maxL1Segments: 99);
        Assert.Equal(1, compactor.CompactAll());

        // Every series survives; LWW keeps the newer batch's values.
        var points = engine.ReadAllPoints("testdb", "autogen", "cpu", null, null).ToList();
        Assert.Equal(40, points.Count);
        Assert.All(points, p => Assert.Equal(100.0 + (p.TimestampNs / 1_000_000_000 - 1), p.Fields["value"].AsDouble()));
        Assert.Equal(4, points.Select(p => p.Tags["host"]).Distinct().Count());
    }

    [Fact]
    public async Task CompactAll_MaxSegmentFileBytes_SplitsOutputIntoChunks()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0, flushIntervalMs: 0, compactionIntervalMs: 0);
        var batch = new List<Point>();
        // 200 series x 50 points spread over distinct fields would be one group per column; use
        // distinct series so many columns exist and the chunker must split.
        for (var s = 0; s < 200; s++)
        for (var i = 0; i < 50; i++)
            batch.Add(PointAt(i, Ns(i + 1), $"host{s:000}"));
        await engine.WriteAsync("testdb", "autogen", batch);
        engine.FlushAll();
        var batch2 = new List<Point>();
        for (var s = 0; s < 200; s++)
        for (var i = 0; i < 50; i++)
            batch2.Add(PointAt(i + 1000, Ns(i + 1), $"host{s:000}"));
        await engine.WriteAsync("testdb", "autogen", batch2);
        engine.FlushAll();

        var compactor = new Compactor(engine.Meta, new ShardManager(engine.RootPath, engine.Meta),
            engine.Tombstones, engine.Schema, maxL0Segments: 2, maxL1Segments: 99,
            maxSegmentFileBytes: 32 * 1024, segmentFillRatio: 0.5);
        Assert.Equal(1, compactor.CompactAll());

        var shard = Assert.Single(engine.Meta.GetShards("testdb", "autogen"));
        // The merged output must be split into multiple segment files under the size cap.
        Assert.True(shard.SegmentFiles.Count > 1, $"expected multiple chunks, got {shard.SegmentFiles.Count}");

        // All points readable after the split, newest values win.
        var points = engine.ReadAllPoints("testdb", "autogen", "cpu", null, null).ToList();
        Assert.Equal(200 * 50, points.Count);
        Assert.All(points, p => Assert.True(p.Fields["value"].AsDouble() >= 1000.0));
    }

    [Fact]
    public async Task CompactAll_NonOverlappingInputs_ConcatenatesDirectlyAndPreservesOrder()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0, flushIntervalMs: 0, compactionIntervalMs: 0);
        // Two batches with strictly non-overlapping time ranges for the same series: the fast path
        // should concatenate them without the heap merge, and the result must stay time-ordered.
        await engine.WriteAsync("testdb", "autogen",
            [PointAt(1, Ns(1)), PointAt(2, Ns(2)), PointAt(3, Ns(3))]);
        engine.FlushAll();
        await engine.WriteAsync("testdb", "autogen",
            [PointAt(4, Ns(10)), PointAt(5, Ns(11)), PointAt(6, Ns(12))]);
        engine.FlushAll();

        var compactor = new Compactor(engine.Meta, new ShardManager(engine.RootPath, engine.Meta),
            engine.Tombstones, engine.Schema, maxL0Segments: 2, maxL1Segments: 99);
        Assert.Equal(1, compactor.CompactAll());

        var points = engine.ReadAllPoints("testdb", "autogen", "cpu", null, null)
            .OrderBy(p => p.TimestampNs).ToList();
        Assert.Equal(6, points.Count);
        Assert.Equal([1.0, 2.0, 3.0, 4.0, 5.0, 6.0], points.Select(p => p.Fields["value"].AsDouble()).ToList());
    }

    [Fact]
    public async Task CompactAll_LargeGroupSplitByPointBudget_AllPointsReadable()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 1, rpCheckIntervalMs: 0, flushIntervalMs: 0, compactionIntervalMs: 0);
        // 20 points for one series across two non-overlapping segments; with a 5-point chunk
        // budget the merge must emit 4 columns, and all points must survive the split.
        var batch1 = new List<Point>();
        for (var i = 0; i < 10; i++) batch1.Add(PointAt(i, Ns(i + 1)));
        await engine.WriteAsync("testdb", "autogen", batch1);
        engine.FlushAll();
        var batch2 = new List<Point>();
        for (var i = 10; i < 20; i++) batch2.Add(PointAt(i, Ns(i + 1)));
        await engine.WriteAsync("testdb", "autogen", batch2);
        engine.FlushAll();

        var compactor = new Compactor(engine.Meta, new ShardManager(engine.RootPath, engine.Meta),
            engine.Tombstones, engine.Schema, maxL0Segments: 2, maxL1Segments: 99,
            mergedColumnPointBudget: 5);
        Assert.Equal(1, compactor.CompactAll());

        var points = engine.ReadAllPoints("testdb", "autogen", "cpu", null, null)
            .OrderBy(p => p.TimestampNs).ToList();
        Assert.Equal(20, points.Count);
        Assert.Equal(Enumerable.Range(0, 20).Select(v => (double?)v).ToList(),
            points.Select(p => p.Fields["value"].AsDouble()).ToList());
    }
    [Fact]
    public async Task Engine_CompactionBlockPoints_BoundsMergedHistory()
    {
        using var engine = new TsdbEngine(_testDir, flushThreshold: 10000, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0, compactionBlockPoints: 256);
        for (var batch = 0; batch < 8; batch++)
        {
            await engine.WriteAsync("testdb", "autogen", Enumerable.Range(batch * 600, 600)
                .Select(i => PointAt(i, Ns(i + 1))).ToList());
            engine.FlushAll();
        }
        engine.CompactImportSegments("testdb", "autogen", finish: true);
        var metas = Directory.GetFiles(_testDir, "*.seg", SearchOption.AllDirectories).SelectMany(SegmentReader.ReadMetadata).ToList();
        Assert.NotEmpty(metas);
        Assert.All(metas, m => Assert.InRange(m.PointCount, 1, 256));
        Assert.Equal(4800, engine.ReadAllPoints("testdb", "autogen", "cpu", null, null).Count);
    }

}
