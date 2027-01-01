using System.Formats.Tar;
using System.IO.Compression;
using System.Text;
using System.Text.Json;
using MiniInflux.Cli;
using MiniInflux.Net10.Model;

namespace MiniInflux.Tests;

public sealed class InfluxPortableImportTests : IDisposable
{
    private readonly string _root = Directory.CreateTempSubdirectory("mini-portable-test-").FullName;

    [Fact]
    public void ExportedLine_PreservesTypedFieldsEscapesAndNanoseconds()
    {
        const long timestamp = 1764762000000000123;
        var escaped = InfluxPortableImport.ParseExportedLine(
            """pump\ floor,zone=east\,a,device=unit\x text\ name="a\\b\"c" 1764762000000000123""");
        Assert.Equal("pump floor", escaped.Measurement);
        Assert.Equal("east,a", escaped.Tags["zone"]);
        Assert.Equal("unit\\x", escaped.Tags["device"]);
        Assert.Equal("a\\b\"c", escaped.Fields["text name"].String);
        Assert.Equal(timestamp, escaped.TimestampNs);

        var integer = InfluxPortableImport.ParseExportedLine("pump count=9007199254740993i 1764762000000000123");
        Assert.Equal(9007199254740993L, integer.Fields["count"].Integer);
        var number = InfluxPortableImport.ParseExportedLine("pump ratio=2 1764762000000000123");
        Assert.Equal(FieldKind.Float, number.Fields["ratio"].Kind);
        var boolean = InfluxPortableImport.ParseExportedLine("pump alarm=true 1764762000000000123");
        Assert.True(boolean.Fields["alarm"].Boolean);
    }

    [Theory]
    [InlineData("pump count=7u 123")]
    [InlineData("pump count=7i")]
    [InlineData("pump count=7i,count=8i 123")]
    [InlineData("pump text=\"ab\"cd\" 123")]
    public void ExportedLine_RejectsUnsupportedOrMalformedValues(string line) =>
        Assert.Throws<FormatException>(() => InfluxPortableImport.ParseExportedLine(line));

    [Fact]
    public void Extract_RejectsEscapingMember_AndDoesNotWriteOutsideStaging()
    {
        var source = MakeBackup("db/autogen/1/../evil.tsm");
        var shard = Assert.Single(InfluxPortableImport.PlanBackup(source).Shards);
        var stage = Path.Combine(_root, "stage");
        Assert.Throws<InvalidDataException>(() => InfluxPortableImport.ExtractShard(shard, stage));
        Assert.Empty(Directory.EnumerateFiles(stage, "*", SearchOption.AllDirectories));
    }

    [Fact]
    public void Extract_RejectsMissingGzipTrailerEvenIfAllTarBytesArePresent()
    {
        var source = MakeBackup();
        var shard = Assert.Single(InfluxPortableImport.PlanBackup(source).Shards);
        using (var archive = File.OpenWrite(shard.Archive)) archive.SetLength(archive.Length - 8);
        Assert.Throws<InvalidDataException>(() => InfluxPortableImport.ExtractShard(shard, Path.Combine(_root, "stage")));
    }

    [Fact]
    public void Inspect_RejectsMultipleManifestsAndDoesNotTreatFilenameAsAnIncrementalChain()
    {
        var source = MakeBackup();
        File.Copy(Directory.GetFiles(source, "*.manifest")[0], Path.Combine(source, "second.manifest"));
        Assert.Throws<InvalidDataException>(() => InfluxPortableImport.PlanBackup(source));
    }

    [Fact]
    public void Import_DryRunAndDecoderDiagnostics_NeverPublishStagedData()
    {
        if (OperatingSystem.IsWindows()) return; // This test uses a tiny Unix fake CLI.
        var source = MakeBackup();
        var target = Path.Combine(_root, "target");
        var inspector = FakeInspector(emitWarning: false);
        using var output = new StringWriter();
        using var error = new StringWriter();
        var command = new[] { "import", "influxdb-portable", "--path", source, "--data", target, "--influx-inspect", inspector };

        var options = CommandLineOptions.Parse(command);
        Assert.Equal(0, ManagementCli.TryRun([..command, "--dry-run"], options, output, error));
        Assert.False(Directory.Exists(target));
        Assert.Empty(Directory.GetDirectories(_root, ".influx-import-*"));
        FakeInspector(emitWarning: true);
        Assert.Equal(2, ManagementCli.TryRun(command, options, output, error));
        Assert.Contains("unable to read key", error.ToString());
        Assert.Contains("phase=dry_run_complete ", error.ToString());
        Assert.Contains("import failed phase=decode_write ", error.ToString());
        Assert.DoesNotContain("phase=complete ", error.ToString());
        Assert.False(Directory.Exists(target));
        Assert.Empty(Directory.GetDirectories(_root, ".influx-import-*"));
    }

    [Fact]
    public void Import_ProgressAndJsonResult_KeepSeparateStreamsAndReportFinalPublication()
    {
        if (OperatingSystem.IsWindows()) return;
        var source = MakeBackup();
        var target = Path.Combine(_root, "target");
        var inspector = FakeInspector(emitWarning: false);
        using var output = new StringWriter();
        using var error = new StringWriter();
        var command = new[] { "import", "influxdb-portable", "--path", source, "--data", target,
            "--influx-inspect", inspector, "--format", "json" };
        Assert.Equal(0, ManagementCli.TryRun(command, CommandLineOptions.Parse(command), output, error));
        using var json = JsonDocument.Parse(output.ToString());
        Assert.Equal(1, json.RootElement.GetProperty("FieldValues").GetInt64());
        Assert.False(json.RootElement.GetProperty("DryRun").GetBoolean());
        Assert.True(Directory.Exists(target));
        string log = error.ToString();
        foreach (string phase in new[] { "planning", "prepare", "extract", "verify", "decode_write",
                     "compact", "shard_complete", "flush", "repack", "save_metadata", "publish", "cleanup", "complete" })
            Assert.Contains($"phase={phase} ", log);
        Assert.Contains("source_shards=1/1 (100.0%)", log);
        Assert.Contains("staged_field_values=1", log);
        Assert.Contains("staging_path=", log);
        Assert.Contains("segment_files=", log);
        Assert.True(log.IndexOf("phase=publish ", StringComparison.Ordinal) <
                    log.IndexOf("phase=complete ", StringComparison.Ordinal));
        Assert.Empty(Directory.GetDirectories(_root, ".influx-import-*"));
    }

    [Fact]
    public void Import_QuietSuppressesProgressButNotErrors()
    {
        if (OperatingSystem.IsWindows()) return;
        var source = MakeBackup();
        var target = Path.Combine(_root, "target");
        var inspector = FakeInspector(emitWarning: false);
        using var output = new StringWriter();
        using var error = new StringWriter();
        var command = new[] { "import", "influxdb-portable", "--path", source, "--data", target,
            "--influx-inspect", inspector, "--quiet" };
        Assert.Equal(0, ManagementCli.TryRun([..command, "--dry-run"], CommandLineOptions.Parse(command), output, error));
        Assert.Empty(error.ToString());
        Assert.Contains("dry run", output.ToString());
        Assert.False(Directory.Exists(target));
        FakeInspector(emitWarning: true);
        Assert.Equal(2, ManagementCli.TryRun(command, CommandLineOptions.Parse(command), output, error));
        Assert.Contains("unable to read key", error.ToString());
        Assert.DoesNotContain("phase=", error.ToString());
        Assert.False(Directory.Exists(target));
    }

    [Fact]
    public void Progress_HeartbeatWhileStageBlocked_ReportsCountersAndStopsOnDispose()
    {
        using var writer = new HeartbeatWriter();
        using (var progress = new ImportProgress(writer, TimeSpan.FromMilliseconds(25)))
        {
            progress.SetTotal(3);
            progress.Stage("decode_write", "source_shard=db/autogen/2", completed: 1);
            progress.AddFields(4096);
            Assert.True(writer.Heartbeat.Wait(TimeSpan.FromSeconds(5)));
        }
        var log = writer.ToString();
        Assert.Contains("import heartbeat phase=decode_write", log);
        Assert.Contains("source_shards=1/3 (33.3%)", log);
        Assert.Contains("staged_field_values=4096", log);
    }

    private sealed class HeartbeatWriter : StringWriter
    {
        internal readonly ManualResetEventSlim Heartbeat = new();
        public override void WriteLine(string? value)
        {
            base.WriteLine(value);
            if (value?.Contains("import heartbeat phase=decode_write", StringComparison.Ordinal) == true
                && value.Contains("staged_field_values=4096", StringComparison.Ordinal))
                Heartbeat.Set();
        }
        protected override void Dispose(bool disposing)
        {
            if (disposing) Heartbeat.Dispose();
            base.Dispose(disposing);
        }
    }

    [Fact]
    public void Import_UnexpectedChecksumSummary_RejectsDespiteZeroDecoderExit()
    {
        if (OperatingSystem.IsWindows()) return;
        var source = MakeBackup();
        var target = Path.Combine(_root, "target");
        var inspector = FakeInspector(emitWarning: false, brokenBlock: true);
        using var output = new StringWriter();
        using var error = new StringWriter();
        var command = new[] { "import", "influxdb-portable", "--path", source, "--data", target, "--influx-inspect", inspector };
        Assert.Equal(2, ManagementCli.TryRun(command, CommandLineOptions.Parse(command), output, error));
        Assert.Contains("checksum", error.ToString());
        Assert.False(Directory.Exists(target));
    }

    [Theory]
    [InlineData("missing")]
    [InlineData("DB")]
    [InlineData(" ")]
    public void Import_DatabaseFilterMissingOrBlank_LeavesTargetUntouched(string database)
    {
        var source = MakeBackup();
        var target = Path.Combine(_root, "target");
        var inspector = FakeInspector(emitWarning: false);
        using var output = new StringWriter();
        using var error = new StringWriter();
        var command = new[] { "import", "influxdb-portable", "--path", source, "--data", target,
            "--influx-inspect", inspector, "--db", database };
        Assert.Equal(2, ManagementCli.TryRun(command, CommandLineOptions.Parse(command), output, error));
        Assert.Contains(database == " " ? "missing value for --db" : $"database '{database}' has no data shards",
            error.ToString());
        Assert.False(Path.Exists(target));
        Assert.False(Path.Exists(target + ".miniinflux.lock"));
    }

    private string FakeInspector(bool emitWarning, bool brokenBlock = false)
    {
        var file = Path.Combine(_root, "influx_inspect");
        File.WriteAllText(file, "#!/bin/sh\nif [ \"$1\" = verify ]; then\n"
            + "printf 'a.tsm: healthy\\nBroken Blocks: " + (brokenBlock ? "1" : "0") + " / 1, in 0s\\n'\n"
            + "else\nprintf 'pump,host=a c=7i 1764762000000000123\\n'\n"
            + (emitWarning ? "printf 'unable to read key\\n' >&2\n" :
                "printf 'writing out tsm file data for db/autogen...complete.\\n' >&2\n")
            + "fi\n");
        if (!OperatingSystem.IsWindows())
            File.SetUnixFileMode(file, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);
        return file;
    }

    private string MakeBackup(string archiveEntry = "db/autogen/1/000000001-000000001.tsm")
    {
        var source = Directory.CreateDirectory(Path.Combine(_root, "backup")).FullName;
        var shard = Bytes(8, 1); // ShardInfo.ID = 1.
        var group = Blob(5, shard);
        var policy = Bytes(Blob(1, Encoding.UTF8.GetBytes("autogen")), Blob(5, group));
        var database = Bytes(Blob(1, Encoding.UTF8.GetBytes("db")), Blob(2, Encoding.UTF8.GetBytes("autogen")), Blob(3, policy));
        var metadata = Blob(5, database);
        File.WriteAllBytes(Path.Combine(source, "snapshot.meta"), Blob(1, metadata));

        using var tarBytes = new MemoryStream();
        using (var tar = new TarWriter(tarBytes, TarEntryFormat.Pax, leaveOpen: true))
        using (var file = new MemoryStream([1, 2, 3]))
            tar.WriteEntry(new PaxTarEntry(TarEntryType.RegularFile, archiveEntry) { DataStream = file });
        using (var f = File.Create(Path.Combine(source, "snapshot.s1.tar.gz")))
        using (var gzip = new GZipStream(f, CompressionLevel.Fastest))
            gzip.Write(tarBytes.ToArray());

        var manifest = new
        {
            meta = new { fileName = "snapshot.meta", size = metadata.Length },
            files = new[] { new { database = "db", policy = "autogen", shardID = 1, fileName = "snapshot.s1.tar.gz", size = tarBytes.Length } }
        };
        File.WriteAllText(Path.Combine(source, "snapshot.manifest"), JsonSerializer.Serialize(manifest));
        return source;
    }

    private static byte[] Bytes(params byte[][] chunks) => chunks.SelectMany(x => x).ToArray();
    private static byte[] Bytes(params byte[] bytes) => bytes;

    private static byte[] Blob(byte field, byte[] payload)
    {
        Assert.True(payload.Length < 128);
        return Bytes([(byte)((field << 3) | 2), (byte)payload.Length], payload);
    }

    public void Dispose() => Directory.Delete(_root, recursive: true);
}
