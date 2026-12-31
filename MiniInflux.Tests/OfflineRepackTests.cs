using Xunit.Abstractions;
using System.Security.Cryptography;
using System.Text.Json;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class OfflineRepackTests(ITestOutputHelper log) : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "offline-repack-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    private static TsdbEngine Open(string path) => new(path, flushThreshold: 50000, rpCheckIntervalMs: 0,
        flushIntervalMs: 0, compactionIntervalMs: 0, walFsync: false, minFreeDiskBytes: 0);

    private static Point PointAt(long t, long value, string host = "a") => new()
    {
        Measurement = "cpu", TimestampNs = t, Tags = new() { ["host"] = host },
        Fields = new() { ["v"] = FieldValue.FromInteger(value) }
    };

    private static Dictionary<string, string> Hashes(string path) => Directory.EnumerateFiles(path, "*", SearchOption.AllDirectories)
        .ToDictionary(x => Path.GetRelativePath(path, x), x => Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(x))));

    [Fact]
    public void RepackCli_PreservesSourceAndQuerySemantics()
    {
        var source = Path.Combine(_root, "source");
        var target = Path.Combine(_root, "target");
        using (var engine = Open(source))
        {
            for (int i = 0; i < 72; i++)
            {
                Thread.Sleep(2); // keep persisted L0 filename sequences distinct
                engine.Write("plant", "autogen", [PointAt(100, i), PointAt(1000 + i, i), PointAt(9000 + i, i, "b")]);
                engine.FlushAll();
                if (i is 31 or 63) engine.CompactImportSegments("plant", "autogen", false);
            }
            engine.Write("other", "autogen", [PointAt(3, 400)]);
            engine.FlushAll();
            engine.DeleteFromMeasurement("plant", "autogen", "cpu", 1024, 1024);
        }
        var hashes = Hashes(source);
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var status = ManagementCli.TryRun(["repack", "--data", source, "--output", target, "--db", "plant", "--format", "json"],
            new MiniInfluxOptions { DataPath = source }, stdout, stderr);
        Assert.True(status == 0, stderr.ToString());
        using var report = JsonDocument.Parse(stdout.ToString());
        Assert.Equal(1, report.RootElement.GetProperty("FilesAfter").GetInt64());
        Assert.Equal(hashes.OrderBy(x => x.Key), Hashes(source).OrderBy(x => x.Key));
        Assert.Equal(hashes.Where(x => x.Key.StartsWith(Path.Combine("db", "other"))).OrderBy(x => x.Key),
            Hashes(target).Where(x => x.Key.StartsWith(Path.Combine("db", "other"))).OrderBy(x => x.Key));

        using var oldEngine = Open(source);
        using var newEngine = Open(target);
        oldEngine.Recover(); newEngine.Recover();
        static IEnumerable<(long Time, long Value, string Host)> Read(TsdbEngine e) =>
            e.ReadAllPoints("plant", "autogen", "cpu", null, null)
                .Select(p => (p.TimestampNs, p.Fields["v"].Integer, p.Tags["host"]));
        Assert.Equal(Read(oldEngine), Read(newEngine));
        Assert.Contains(Read(newEngine), p => p.Time == 100 && p.Value == 71);
        Assert.DoesNotContain(Read(newEngine), p => p.Time == 1024);
        newEngine.Write("plant", "autogen", [PointAt(100, 99)]);
        newEngine.FlushAll();
        Assert.Contains(Read(newEngine), p => p.Time == 100 && p.Value == 99);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RepackCli_QueryBlockPoints_SplitsHistoryAndPreservesExactValues(bool overlap)
    {
        var source = Path.Combine(_root, "source");
        var output = Path.Combine(_root, "short-blocks");
        using (var engine = Open(source))
        {
            var batch = Enumerable.Range(1, 1000).Select(i => new Point
            {
                Measurement = "cpu", TimestampNs = i,
                Tags = new() { ["host"] = "a" },
                Fields = new()
                {
                    ["v"] = FieldValue.FromInteger(9007199254740993L + i),
                    ["f"] = FieldValue.FromDouble(i / 7.0),
                    ["b"] = FieldValue.FromBoolean(i % 2 == 0),
                    ["s"] = FieldValue.FromString($"line {i % 11}\\中文")
                }
            }).ToList();
            engine.Write("plant", "autogen", batch);
            engine.FlushAll();
            if (overlap)
            {
                Thread.Sleep(2);
                engine.Write("plant", "autogen", Enumerable.Range(500, 300)
                    .Select(i => PointAt(i, 9007199254741993L + i)).ToList());
                engine.FlushAll();
                engine.DeleteFromMeasurement("plant", "autogen", "cpu", 700, 700);
            }
        }
        var original = Hashes(source);
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var status = ManagementCli.TryRun(["repack", "--data", source, "--output", output,
            "--query-block-points", "256", "--format", "json"],
            new MiniInfluxOptions { DataPath = source }, stdout, stderr);
        Assert.True(status == 0, stderr.ToString());
        Assert.Equal(original.OrderBy(x => x.Key), Hashes(source).OrderBy(x => x.Key));
        using var report = JsonDocument.Parse(stdout.ToString());
        Assert.Equal(256, report.RootElement.GetProperty("QueryBlockPoints").GetInt32());
        var metas = Directory.GetFiles(output, "*.seg", SearchOption.AllDirectories).SelectMany(SegmentReader.ReadMetadata).ToList();
        Assert.NotEmpty(metas);
        Assert.All(metas, m => Assert.InRange(m.PointCount, 1, 256));
        Assert.True(metas.Count >= 16);

        using var oldEngine = Open(source);
        using var newEngine = Open(output);
        oldEngine.Recover(); newEngine.Recover();
        static IEnumerable<(long TimestampNs, string Field, FieldValue Value)> Read(TsdbEngine engine) =>
            engine.ReadAllPoints("plant", "autogen", "cpu", null, null)
                .SelectMany(p => p.Fields.OrderBy(f => f.Key).Select(f => (p.TimestampNs, f.Key, f.Value)));
        Assert.Equal(Read(oldEngine), Read(newEngine));
        if (overlap)
        {
            Assert.Contains(Read(newEngine), v => v.TimestampNs == 500 && v.Field == "v" && v.Value.Integer == 9007199254742493L);
            Assert.DoesNotContain(Read(newEngine), v => v.TimestampNs == 700);
        }
    }

    [Theory]
    [InlineData("255", false)]
    [InlineData("8193", false)]
    [InlineData("1024", true)]
    public void RepackCli_InvalidQueryBlockPoints_RejectsBeforeOutput(string points, bool highCompression)
    {
        var dest = Path.Combine(_root, "dest");
        var args = new List<string> { "repack", "--data", Path.Combine(_root, "missing"), "--output", dest,
            "--query-block-points", points };
        if (highCompression) args.Add("--high-compression");
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        Assert.Equal(2, ManagementCli.TryRun(args.ToArray(), new MiniInfluxOptions(), stdout, stderr));
        Assert.Contains("--query-block-points", stderr.ToString());
        Assert.False(Directory.Exists(dest));
    }

    [Fact]
    public void RepackCli_ReencodeConsolidatesSmallBlocksWithoutChangingPoints()
    {
        var source = Path.Combine(_root, "source");
        var fast = Path.Combine(_root, "fast");
        var dense = Path.Combine(_root, "dense");
        using (var engine = Open(source))
        {
            for (int batch = 0; batch < 64; batch++)
            {
                // Two distant windows must remain separate for selective reads.
                long start = (batch < 32 ? 0 : 100_000) + batch * 16L;
                engine.Write("plant", "autogen", Enumerable.Range(0, 16)
                    .Select(i => PointAt(start + i, 9007199254740993L + (i % 7))).ToList());
                engine.FlushAll();
            }
        }
        var hashes = Hashes(source);

        string Run(string input, string output, bool reencode)
        {
            using var stdout = new StringWriter();
            using var stderr = new StringWriter();
            string[] args = ["repack", "--data", input, "--output", output, "--db", "plant", "--format", "json"];
            if (reencode) args = [.. args, "--reencode"];
            Assert.Equal(0, ManagementCli.TryRun(args, new MiniInfluxOptions { DataPath = input }, stdout, stderr));
            Assert.True(string.IsNullOrWhiteSpace(stderr.ToString()), stderr.ToString());
            return stdout.ToString();
        }

        _ = Run(source, fast, false);
        var output = Run(fast, dense, true); // Even an already packed one-file shard can shrink.
        using var report = JsonDocument.Parse(output);
        log.WriteLine(output);
        Assert.True(report.RootElement.GetProperty("Reencode").GetBoolean());
        Assert.Equal(1, report.RootElement.GetProperty("FilesBefore").GetInt64());
        Assert.Equal(1, report.RootElement.GetProperty("FilesAfter").GetInt64());
        Assert.True(report.RootElement.GetProperty("BytesAfter").GetInt64() <
            report.RootElement.GetProperty("BytesBefore").GetInt64() * 0.7, output);
        Assert.Equal(hashes.OrderBy(x => x.Key), Hashes(source).OrderBy(x => x.Key));

        var columnFile = Assert.Single(Directory.GetFiles(dense, "*.seg", SearchOption.AllDirectories));
        var meta = SegmentReader.ReadMetadata(columnFile);
        Assert.Equal(2, meta.Count);
        Assert.All(meta, m => Assert.Equal(512, m.PointCount));

        static IEnumerable<(long, long)> Read(TsdbEngine e, long? lower = null, long? upper = null) =>
            e.ReadAllPoints("plant", "autogen", "cpu", lower, upper)
                .Select(p => (p.TimestampNs, p.Fields["v"].Integer));
        using var before = Open(source);
        using var after = Open(dense);
        before.Recover();
        after.Recover();
        Assert.Equal(Read(before), Read(after));
        Assert.Equal(Read(before, 495, 508), Read(after, 495, 508));
        Assert.Equal(Read(before, 100_512, 100_520), Read(after, 100_512, 100_520));
    }

    [Fact]
    public void RepackCli_HighCompressionShrinksLargeBrotliBlocksAndPreservesValues()
    {
        var source = Path.Combine(_root, "source");
        var target = Path.Combine(_root, "target");
        var random = new Random(812);
        long timestamp = 1_750_000_000_000_000_000;
        var points = new List<Point>();
        for (int i = 0; i < 20_000; i++)
        {
            timestamp += 1_000_000_000L + random.Next(0, 12) * 10_000_000L;
            var point = PointAt(timestamp, 9_007_199_254_740_993L + i / 23 + i % 17);
            point.Fields["f"] = FieldValue.FromDouble(random.NextDouble());
            points.Add(point);
        }
        using (var engine = Open(source))
        {
            engine.Write("plant", "autogen", points);
            engine.FlushAll();
        }

        var hashes = Hashes(source);
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var status = ManagementCli.TryRun(
            ["repack", "--data", source, "--output", target, "--high-compression", "--format", "json"],
            new MiniInfluxOptions { DataPath = source }, stdout, stderr);
        Assert.True(status == 0, stderr.ToString());
        using var report = JsonDocument.Parse(stdout.ToString());
        Assert.True(report.RootElement.GetProperty("HighCompression").GetBoolean());
        Assert.Equal(1, report.RootElement.GetProperty("FilesBefore").GetInt64());
        Assert.True(report.RootElement.GetProperty("BytesAfter").GetInt64() <
            report.RootElement.GetProperty("BytesBefore").GetInt64(), stdout.ToString());
        Assert.Equal(hashes.OrderBy(x => x.Key), Hashes(source).OrderBy(x => x.Key));

        var original = Assert.Single(Directory.GetFiles(source, "*.seg", SearchOption.AllDirectories));
        var packed = Assert.Single(Directory.GetFiles(target, "*.seg", SearchOption.AllDirectories));
        var originalMetadata = SegmentReader.ReadMetadata(original).OrderBy(m => m.Field).ToArray();
        var packedMetadata = SegmentReader.ReadMetadata(packed).OrderBy(m => m.Field).ToArray();
        Assert.Equal(originalMetadata, packedMetadata);
        Assert.All(packedMetadata, m => Assert.Equal(points.Count, m.PointCount));
        Assert.Contains(packedMetadata, m => m.ValueCompression == BlockCompressionKind.None);
        Assert.Contains(packedMetadata, m => m.TimestampCompression == BlockCompressionKind.Brotli);

        using var reopened = Open(target);
        reopened.Recover();
        static (long, long, long) Read(Point p) =>
            (p.TimestampNs, p.Fields["v"].Integer, BitConverter.DoubleToInt64Bits(p.Fields["f"].Float));
        Assert.Equal(points.Select(Read), reopened.ReadAllPoints("plant", "autogen", "cpu", null, null).Select(Read));
    }

    [Fact]
    public void RepackCli_RejectsInUseOrCorruptSourceAndLeavesDestinationAbsent()
    {
        var source = Path.Combine(_root, "source");
        var target = Path.Combine(_root, "target");
        using (var engine = Open(source))
        {
            engine.Write("plant", "autogen", [PointAt(100, 1)]);
            engine.FlushAll();
            engine.Write("plant", "autogen", [PointAt(101, 2)]);
            engine.FlushAll();
        }
        var args = new[] { "repack", "--data", source, "--output", target };
        var options = new MiniInfluxOptions { DataPath = source };
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        using (DataDirectoryLock.Acquire(source))
        {
            Assert.Equal(2, ManagementCli.TryRun(args, options, stdout, stderr));
            Assert.Contains("already in use", stderr.ToString());
        }
        var damaged = Directory.GetFiles(source, "*.seg", SearchOption.AllDirectories)[0];
        var bytes = File.ReadAllBytes(damaged); bytes[20] ^= 0x80; File.WriteAllBytes(damaged, bytes);
        var hashes = Hashes(source);
        Assert.Equal(2, ManagementCli.TryRun(args, options, stdout, stderr));
        Assert.False(Directory.Exists(target));
        Assert.Equal(hashes.OrderBy(x => x.Key), Hashes(source).OrderBy(x => x.Key));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RepackCli_RecoversBackupInOutputWithoutChangingSource(bool corruptPrimary)
    {
        var source = Path.Combine(_root, "source data");
        var target = Path.Combine(_root, "target data");
        using (var engine = Open(source))
        {
            engine.Write("plant", "autogen", [PointAt(100, 42)]);
            engine.FlushAll();
        }
        var manifest = Path.Combine(source, "meta", "manifest.json");
        Assert.True(File.Exists(manifest + ".bak"));
        if (corruptPrimary)
            File.WriteAllText(manifest, """{"Databases":null}""");
        else
            File.Delete(manifest);
        var hashes = Hashes(source);

        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var status = ManagementCli.TryRun(["repack", "--data", source, "--output", target, "--db", "plant"],
            new MiniInfluxOptions(), stdout, stderr);
        Assert.True(status == 0, stderr.ToString());
        Assert.Equal(hashes.OrderBy(x => x.Key), Hashes(source).OrderBy(x => x.Key));
        Assert.True(File.Exists(Path.Combine(target, "meta", "manifest.json")));

        using var after = Open(target);
        after.Recover();
        Assert.Equal(42, Assert.Single(after.ReadAllPoints("plant", "autogen", "cpu", null, null)).Fields["v"].Integer);
    }

    [Fact]
    public void RepackCli_MissingDataPathDoesNotCreateDirectories()
    {
        var source = Path.Combine(_root, "missing-parent", "data");
        var target = Path.Combine(_root, "target");
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        Assert.Equal(2, ManagementCli.TryRun(["repack", "--data", source, "--output", target],
            new MiniInfluxOptions(), stdout, stderr));
        Assert.Contains("--data directory not found", stderr.ToString());
        Assert.Contains(source, stderr.ToString());
        Assert.False(Directory.Exists(_root));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public void RepackCli_BadCatalogReportsCheckedPathsAndDoesNotCreateOutput(bool createBadCatalog)
    {
        var source = Path.Combine(_root, "source");
        var target = Path.Combine(_root, "target");
        Directory.CreateDirectory(source);
        var meta = Path.Combine(source, "meta");
        var primary = Path.Combine(meta, "manifest.json");
        if (createBadCatalog)
        {
            Directory.CreateDirectory(meta);
            File.WriteAllText(primary, "{ truncated");
            File.WriteAllText(primary + ".bak", "null");
        }
        var hashes = Hashes(source);
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        Assert.Equal(2, ManagementCli.TryRun(["repack", "--data", source, "--output", target],
            new MiniInfluxOptions(), stdout, stderr));
        Assert.Contains(createBadCatalog ? "no readable MiniInflux manifest" : "metadata directory not found", stderr.ToString());
        Assert.Contains(createBadCatalog ? primary : meta, stderr.ToString());
        if (createBadCatalog) Assert.Contains(primary + ".bak", stderr.ToString());
        Assert.Equal(createBadCatalog, Directory.Exists(meta));
        Assert.Equal(hashes.OrderBy(x => x.Key), Hashes(source).OrderBy(x => x.Key));
        Assert.False(Directory.Exists(target));
    }

    [Fact]
    public void Repack_UsesPhysicalFileLimitAndKeepsAllValues()
    {
        (long TimestampNs, string? Value)[] before;
        using (var engine = Open(_root))
        {
            var rng = new Random(17);
            var chars = new byte[420];
            for (int batch = 0; batch < 18; batch++)
            {
                var points = new List<Point>();
                for (var i = 0; i < 900; i++)
                {
                    rng.NextBytes(chars);
                    points.Add(new Point
                    {
                        Measurement = "cpu", TimestampNs = batch * 1000L + i, Tags = [],
                        Fields = new() { ["text"] = FieldValue.FromString(Convert.ToBase64String(chars)) }
                    });
                }
                engine.Write("plant", "autogen", points);
                engine.FlushAll();
            }
            before = engine.ReadAllPoints("plant", "autogen", "cpu", null, null)
                .Select(p => (p.TimestampNs, p.Fields["text"].String)).ToArray();
            var report = OfflineShardRepacker.Run(engine, "plant", null, 1);
            Assert.InRange(report.FilesAfter, 2, 17);
        }

        Assert.All(Directory.GetFiles(_root, "*.seg", SearchOption.AllDirectories),
            path => Assert.InRange(new FileInfo(path).Length, 1, 1024 * 1024));
        using var reopened = Open(_root);
        reopened.Recover();
        Assert.Equal(before, reopened.ReadAllPoints("plant", "autogen", "cpu", null, null)
            .Select(p => (p.TimestampNs, p.Fields["text"].String)));
    }
    [Fact]
    public void Repack_SpillsCatalogAndIndexesLargeFilesForSelectiveReads()
    {
        using var engine = Open(_root);
        var rng = new Random(31);
        var chars = new byte[800];
        for (int b = 0; b < 12; b++)
        {
            var points = new List<Point>();
            for (var i = 0; i < 512; i++)
            {
                rng.NextBytes(chars);
                points.Add(new Point
                {
                    Measurement = "cpu", TimestampNs = 1000 * b + i,
                    Tags = new() { ["host"] = $"h{i % 32}" },
                    Fields = new() { ["text"] = FieldValue.FromString(Convert.ToBase64String(chars)) }
                });
            }
            engine.Write("plant", "autogen", points);
            engine.FlushAll();
        }
        var report = OfflineShardRepacker.Run(engine, "plant", null, 64, catalogBlockLimit: 96);
        Assert.Equal(1, report.FilesAfter);
        var file = Assert.Single(Directory.GetFiles(_root, "*.seg", SearchOption.AllDirectories));
        Assert.True(new FileInfo(file).Length > 2 * 1024 * 1024);
        var all = SegmentReader.ReadSegment(file);
        var tags = Assert.Single(all.Select(c => c.TagsCanonical).Distinct().Where(t => t == all[7].TagsCanonical));
        var expected = all.Where(c => c.TagsCanonical == tags && c.MaxTime >= 1000 && c.MinTime <= 2000)
            .SelectMany(c => c.Values).ToArray();
        Assert.NotEmpty(expected);
        for (var i = 0; i < 2; i++)
        {
            var actual = SegmentReader.ReadSegment(file, ["text"], "cpu", 1000, 2000, [tags]);
            Assert.Equal(expected, actual.SelectMany(c => c.Values));
        }
    }

}
