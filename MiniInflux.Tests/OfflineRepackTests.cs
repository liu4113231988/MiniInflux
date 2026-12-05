using System.Security.Cryptography;
using System.Text.Json;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class OfflineRepackTests : IDisposable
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

    [Fact]
    public void Repack_UsesPhysicalFileLimitAndKeepsAllValues()
    {
        using var engine = Open(_root);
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
        var before = engine.ReadAllPoints("plant", "autogen", "cpu", null, null)
            .Select(p => (p.TimestampNs, p.Fields["text"].String)).ToArray();
        var report = OfflineShardRepacker.Run(engine, "plant", null, 1);
        Assert.InRange(report.FilesAfter, 2, 17);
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
