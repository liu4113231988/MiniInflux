using System.Security.Cryptography;
using System.Text.Json;
using MiniInflux.Cli;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class StorageFootprintAnalyzerTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), "miniinflux-footprint-" + Guid.NewGuid().ToString("N"));

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, recursive: true);
        File.Delete(_root + ".miniinflux.lock");
    }

    [Fact]
    public void InspectStorage_MixedFieldTypes_ReconcilesEveryByteWithoutChangingFiles()
    {
        var (manifest, path) = CreateCatalog();
        var points = Enumerable.Range(0, 8).Select(i => new Point
        {
            Measurement = "sensor",
            Tags = new() { ["station"] = "station-one" },
            TimestampNs = i + 100,
            Fields = new()
            {
                ["float"] = FieldValue.FromDouble(i + 0.125), ["integer"] = FieldValue.FromInteger(i),
                ["boolean"] = FieldValue.FromBoolean(i % 2 != 0), ["text"] = FieldValue.FromString("data-" + i)
            }
        }).ToList();
        SegmentWriter.WriteSegment(path, points);
        manifest.Save();
        File.WriteAllBytes(Path.Combine(_root, "meta", "dummy.tmp"), [1, 2]);
        Directory.CreateDirectory(Path.Combine(_root, "wal"));
        File.WriteAllBytes(Path.Combine(_root, "wal", "000001.wal"), [1, 2, 3, 4]);
        File.WriteAllText(Path.Combine(_root, "wal", "checkpoint"), "0");
        Directory.CreateDirectory(Path.Combine(_root, "tombstones"));
        File.WriteAllText(Path.Combine(_root, "tombstones", "test.json"), "{}");
        File.WriteAllText(Path.Combine(_root, "notes.txt"), "note");
        var before = Fingerprint();

        var (exit, text, err) = Run("--format", "json");
        Assert.Equal(0, exit);
        Assert.Equal("", err);
        var report = JsonSerializer.Deserialize<CliStorageFootprintResult>(text)!;
        Assert.NotNull(report);
        Assert.Equal(1, report.RegisteredSegmentFiles);
        Assert.Equal(1, report.SegmentFiles);
        Assert.Equal(0, report.UnregisteredSegmentFiles);
        Assert.Equal(4, report.DataBlocks);
        Assert.Equal(32, report.FieldSamples);
        Assert.Equal(8 * (16 + 16 + 9), report.FixedWidthRawBytes);
        Assert.Equal(new FileInfo(path).Length, report.SegmentBytes);
        Assert.Equal(report.SegmentBytes, report.TimestampPayloadBytes + report.ValuePayloadBytes +
            report.BlockHeaderBytes + report.FooterBytes + report.FileFramingBytes);
        Assert.Equal(13, report.FileFramingBytes);
        Assert.Equal(report.TotalBytes, report.SegmentBytes + report.MetaBytes + report.WalDirectoryBytes +
            report.TombstoneBytes + report.OtherBytes);
        Assert.Equal(5, report.WalDirectoryBytes);
        Assert.Equal(4, report.WalFileBytes);
        Assert.Equal(2, report.TemporaryBytes);
        Assert.Equal(2, report.TombstoneBytes);
        Assert.Equal(4, report.OtherBytes);
        Assert.Equal(4, report.BlockPointDistribution["1-63"].Count);
        Assert.Equal(32, report.FieldKinds.Values.Sum(x => x.Items));
        Assert.Equal(report.ValuePayloadBytes, report.ValueCodecs.Values.Sum(x => x.Bytes));
        Assert.Equal(before, Fingerprint());

        var (textExit, plainText, _) = Run();
        Assert.Equal(0, textExit);
        Assert.Contains("data_blocks=4 field_samples=32", plainText);
        Assert.Contains("timestamp_codec name=", plainText);
    }

    [Fact]
    public void InspectStorage_CorruptSegment_FailsWithoutSuccessfulPartialReport()
    {
        var (_, path) = CreateCatalog();
        WriteOne(path);
        using (var stream = File.Open(path, FileMode.Open, FileAccess.Write))
        {
            stream.Position = 15;
            stream.WriteByte(0xff);
        }
        var before = Fingerprint();
        var (exit, stdout, stderr) = Run("--format", "json");
        Assert.NotEqual(0, exit);
        Assert.Equal("", stdout);
        Assert.Contains("CRC mismatch", stderr);
        Assert.Equal(before, Fingerprint());
    }

    [Fact]
    public void InspectStorage_MissingRegisteredSegment_FailsClosed()
    {
        CreateCatalog();
        var (exit, stdout, stderr) = Run("--format", "json");
        Assert.NotEqual(0, exit);
        Assert.Equal("", stdout);
        Assert.Contains("missing segment", stderr);
    }

    [Fact]
    public void InspectStorage_UnregisteredSegment_ReportsOrphanAndNonzeroExit()
    {
        var (_, path) = CreateCatalog();
        WriteOne(path);
        var orphan = Path.Combine(Path.GetDirectoryName(path)!, "other.seg");
        File.Copy(path, orphan);
        var (exit, stdout, stderr) = Run("--format", "json");
        Assert.NotEqual(0, exit);
        Assert.Equal("", stderr);
        var report = JsonSerializer.Deserialize<CliStorageFootprintResult>(stdout)!;
        Assert.Equal(2, report.SegmentFiles);
        Assert.Equal(1, report.UnregisteredSegmentFiles);
        Assert.Equal(new FileInfo(orphan).Length, report.UnregisteredSegmentBytes);
    }

    [Fact]
    public void InspectStorage_LiveDirectoryLock_RefusesWithoutInspecting()
    {
        var (_, path) = CreateCatalog();
        WriteOne(path);
        using var directoryLock = DataDirectoryLock.Acquire(_root);
        var (exit, stdout, stderr) = Run("--format", "json");
        Assert.NotEqual(0, exit);
        Assert.Equal("", stdout);
        Assert.Contains("already in use", stderr);
    }

    [Theory]
    [InlineData("--db", "db")]
    [InlineData("--format", "prometheus")]
    [InlineData("--dry-run", "true")]
    public void InspectStorage_UnsupportedOptions_Refuses(string option, string value)
    {
        var (exit, stdout, stderr) = Run(option, value);
        Assert.NotEqual(0, exit);
        Assert.Equal("", stdout);
        Assert.Contains("unsupported", stderr);
    }

    [Fact]
    public void InspectStorage_LegacySegments_AccountsForMissingFooter()
    {
        var (_, path) = CreateCatalog();
        using var body = new MemoryStream();
        using (var writer = new BinaryWriter(body, System.Text.Encoding.UTF8, leaveOpen: true))
        {
            writer.Write(0x4D545344u);
            writer.Write((byte)2);
            writer.Write(1);
            foreach (var s in new[] { "old", "", "value" })
            {
                var bytes = System.Text.Encoding.UTF8.GetBytes(s);
                writer.Write(bytes.Length);
                writer.Write(bytes);
            }
            writer.Write((byte)FieldKind.Float);
            writer.Write(10L);
            writer.Write(10L);
            writer.Write(1);
            // Legacy v2 uses Brotli, but the analyzer validates framing rather than decompressing.
            var values = CompressionCodec.EncodeValuesBlock(FieldKind.Float, ValueCodecKind.Legacy,
                BlockCompressionKind.Brotli, new FieldValue[] { FieldValue.FromDouble(0) });
            using var tsCompressed = new MemoryStream();
            using (var brotli = new System.IO.Compression.BrotliStream(tsCompressed,
                System.IO.Compression.CompressionLevel.Fastest, leaveOpen: true))
                brotli.Write(CompressionCodec.EncodeTimestamps(new long[] { 10 }));
            writer.Write((int)tsCompressed.Length);
            writer.Write(tsCompressed.ToArray());
            writer.Write(values.Payload.Length);
            writer.Write(values.Payload);
            writer.Write(0d);
            writer.Write(0d);
            writer.Write(0d);
            writer.Write(1);
        }
        using (var fs = File.Create(path))
        using (var writer = new BinaryWriter(fs))
        {
            var bytes = body.ToArray();
            writer.Write(bytes);
            writer.Write(Crc32.Compute(bytes));
        }
        var result = StorageFootprintAnalyzer.Analyze(_root);
        Assert.Equal(0, result.FooterBytes);
        Assert.Equal(1, result.SegmentVersions["v2"].Count);
        Assert.Equal(1, result.FieldSamples);
        Assert.Equal(result.SegmentBytes, result.BlockHeaderBytes + result.FileFramingBytes +
            result.TimestampPayloadBytes + result.ValuePayloadBytes);
    }

    private (Manifest, string) CreateCatalog()
    {
        var manifest = new Manifest(_root);
        var dir = Path.Combine(_root, "db", "db", "autogen", "shards", "000001");
        Directory.CreateDirectory(dir);
        manifest.AddShardGroup("db", "autogen", new ShardGroupInfo
        {
            Id = 1, StartTimeNs = 0, EndTimeNs = 1000, SegmentFiles = ["l2-00001-0.seg"]
        });
        return (manifest, Path.Combine(dir, "l2-00001-0.seg"));
    }

    private static void WriteOne(string path)
    {
        SegmentWriter.WriteSegment(path, new List<Point> { new() { Measurement = "m",
            Tags = new(), Fields = new() { ["v"] = FieldValue.FromDouble(1) }, TimestampNs = 100 } });
    }

    private (int?, string, string) Run(params string[] extra)
    {
        using var stdout = new StringWriter();
        using var stderr = new StringWriter();
        var code = ManagementCli.TryRun(["inspect", "storage", "--data", _root, .. extra],
            new MiniInfluxOptions { DataPath = _root }, stdout, stderr);
        return (code, stdout.ToString(), stderr.ToString());
    }

    private string[] Fingerprint() => Directory.EnumerateFiles(_root, "*", SearchOption.AllDirectories)
        .Order(StringComparer.Ordinal).Select(path =>
            Path.GetRelativePath(_root, path) + ":" + Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path)))).ToArray();
}
