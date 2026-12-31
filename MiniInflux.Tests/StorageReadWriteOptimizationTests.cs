using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class StorageReadWriteOptimizationTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "storage-opt-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
    }

    [Fact]
    public void ColdCodec_UsesExistingCodecsAndPreservesFloatBits()
    {
        var random = new Random(1729);
        double[][] patterns =
        [
            Enumerable.Repeat(12.5, 8192).ToArray(),
            Enumerable.Range(0, 8192).Select(i => Math.Round(Math.Sin(i / 1000.0) * 10, 2)).ToArray(),
            Enumerable.Range(0, 8192).Select(i => random.NextDouble()).ToArray(),
            Enumerable.Range(0, 8192).Select(i => i % 3 == 0 ? -0.0 : i % 3 == 1 ? double.NaN : double.NegativeInfinity).ToArray()
        ];
        foreach (var pattern in patterns)
        {
            var values = pattern.Select(FieldValue.FromDouble).ToArray();
            var warm = CompressionCodec.EncodeValuesAdaptive(FieldKind.Float, values);
            var cold = CompressionCodec.EncodeValuesCold(FieldKind.Float, values);
            Assert.True(cold.Payload.Length <= warm.Payload.Length);
            var read = CompressionCodec.DecodeValues(FieldKind.Float, cold.Codec, cold.Compression, cold.Payload);
            Assert.Equal(pattern.Select(BitConverter.DoubleToInt64Bits), read.Select(v => BitConverter.DoubleToInt64Bits(v.Float)));
        }
        var noisy = patterns[2].Select(FieldValue.FromDouble).ToArray();
        Assert.Equal(BlockCompressionKind.None, CompressionCodec.EncodeValuesCold(FieldKind.Float, noisy).Compression);
    }

    [Fact]
    public void ActualPackedWriter_UsesEncodedBytesAndOriginalV4Format()
    {
        Directory.CreateDirectory(_root);
        const int cap = 4096;
        using var writer = new OfflineShardRepacker.PackedWriter(_root, cap, drive: null,
            recompressor: null, level: 1, sequenceOverride: 1234);
        for (var i = 0; i < 80; i++)
        {
            var times = Enumerable.Range(0, 1024).Select(j => j * 1000L).ToList();
            var values = Enumerable.Repeat(FieldValue.FromDouble(i), times.Count).ToList();
            writer.Append(new SegmentColumn("m", $"host={i}", "v", FieldKind.Float, times[0], times[^1], times, values));
        }
        writer.Finish();
        Assert.InRange(writer.Paths.Count, 2, 8);
        foreach (var path in writer.Paths)
        {
            Assert.StartsWith("l1-1234-", Path.GetFileName(path));
            Assert.True(new FileInfo(path).Length <= cap);
            Assert.True(SegmentReader.ReadMetadataWithInfo(path).UsedFooter);
        }
        var read = writer.Paths.SelectMany(SegmentReader.ReadSegment).ToList();
        Assert.Equal(80, read.Count);
        Assert.Equal(80 * 1024, read.Sum(c => c.Values.Count));
        foreach (var col in read)
            Assert.All(col.Values, v => Assert.Equal(double.Parse(col.TagsCanonical[5..]), v.Float));
    }

    [Theory]
    [InlineData("l1")]
    [InlineData("l2")]
    public void IndexedTimestampRead_MatchesSequentialForProjectionAndPartialRanges(string level)
    {
        Directory.CreateDirectory(_root);
        var cols = new List<SegmentColumn>();
        var random = new Random(17);
        for (var series = 0; series < 48; series++)
        {
            for (var part = 0; part < 2; part++)
            {
                var t = Enumerable.Range(0, 4096).Select(i => (long)(part * 4096 + i) * 1000).ToList();
                var v = t.Select(_ => FieldValue.FromDouble(random.NextDouble())).ToList();
                cols.Add(new SegmentColumn("cpu", $"host={series:D2}", "v", FieldKind.Float, t[0], t[^1], t, v));
            }
        }
        var path = Path.Combine(_root, level + "-indexed.seg");
        var sequential = Path.Combine(_root, "l0-sequential.seg");
        SegmentWriter.WriteColumns(path, cols);
        Assert.True(new FileInfo(path).Length >= 2 * 1024 * 1024);
        File.Copy(path, sequential);
        var tags = new HashSet<string> { "host=09", "host=21" };
        var fields = new HashSet<string> { "v" };
        var expected = SegmentReader.ReadSegmentTimestampsOnly(sequential, fields, "cpu", 4093000, 4098000, tags);
        var actual = SegmentReader.ReadSegmentTimestampsOnly(path, fields, "cpu", 4093000, 4098000, tags);
        Assert.Equal(expected.Select(c => (c.TagsCanonical, c.MinTime)), actual.Select(c => (c.TagsCanonical, c.MinTime)));
        Assert.Equal(expected.SelectMany(c => c.Timestamps), actual.SelectMany(c => c.Timestamps));
        Assert.Equal(12, actual.Sum(c => c.Timestamps.Count));
        foreach (var group in actual.GroupBy(c => c.TagsCanonical))
            Assert.Equal(Enumerable.Range(4093, 6).Select(i => i * 1000L), group.SelectMany(c => c.Timestamps));
        var full = SegmentReader.ReadSegment(path, fields, "cpu", 4093000, 4098000, tags);
        Assert.Equal(4, full.Count);
        Assert.Equal(expected.Select(c => c.TagsCanonical), full.Select(c => c.TagsCanonical));
    }
    [Fact]
    public void Compaction_PreservesUnrelatedMetadataAndQueryResults()
    {
        using var engine = new TsdbEngine(_root, flushThreshold: 1, rpCheckIntervalMs: 0,
            flushIntervalMs: 0, compactionIntervalMs: 0, walFsync: false);
        Point At(int i) => new()
        {
            Measurement = "m", TimestampNs = i * 1000L,
            Tags = new() { ["host"] = "one" },
            Fields = new() { ["v"] = FieldValue.FromInteger(i) }
        };
        engine.Write("unrelated", "autogen", [At(900)]);
        for (int i = 1; i <= 12; i++) engine.Write("compacted", "autogen", [At(i)]);
        engine.FlushAll();
        Assert.True(engine.GetMetadataCacheStats().CachedCount >= 13);
        Assert.True(engine.CompactNow() > 0);
        // Unlike the former all-database invalidation, an unrelated immutable entry
        // survives while replaced file entries are removed.
        Assert.True(engine.GetMetadataCacheStats().CachedCount >= 1);
        Assert.Equal(900, Assert.Single(engine.ReadAllPoints("unrelated", "autogen", "m", null, null)).Fields["v"].Integer);
        Assert.Equal(Enumerable.Range(1, 12).Select(i => (long)i),
            engine.ReadAllPoints("compacted", "autogen", "m", null, null)
                .OrderBy(p => p.TimestampNs).Select(p => p.Fields["v"].Integer));
    }

}
