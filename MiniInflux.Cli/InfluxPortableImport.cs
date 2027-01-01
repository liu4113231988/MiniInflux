using System.Buffers.Binary;
using System.Formats.Tar;
using System.Globalization;
using System.IO.Compression;
using System.Diagnostics;
using System.Text;
using System.Text.Json;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Cli;

internal static class InfluxPortableImport
{
    private const int MaxManifestBytes = 64 * 1024 * 1024;
    private const int MaxLineChars = 256 * 1024;
    private const int BatchPoints = 4096;
    private const int BatchChars = 1024 * 1024;
    // This is a bounded interval between compaction checks, not a per-batch buffer size.
    private const int CompactCheckFieldValues = 1_600_000;
    private static readonly UTF8Encoding StrictUtf8 = new(false, true);

    internal sealed record Shard(string Database, string Policy, ulong Id, string Archive, long UncompressedBytes);
    internal sealed record Plan(string Manifest, IReadOnlyList<Shard> Shards, IReadOnlyDictionary<string, string> Defaults);
    internal readonly record struct Result(string Manifest, string Data, int Shards, long FieldValues, bool DryRun);

    internal static Result Import(string source, string target, string inspector, MiniInfluxOptions options, bool dryRun, string? database = null,
        int targetMiB = OfflineShardRepacker.DefaultTargetMiB, ImportProgress? progress = null)
    {
        if (!Path.IsPathFullyQualified(inspector) || !File.Exists(inspector))
            throw new ArgumentException("--influx-inspect must be the absolute path to an installed InfluxDB 1.12 influx_inspect executable");

        progress?.Stage("planning", $"source={source} target={target} database={database ?? "(all)"} dry_run={dryRun}");
        var plan = PlanBackup(source, database);
        progress?.SetTotal(plan.Shards.Count);
        target = Path.TrimEndingDirectorySeparator(Path.GetFullPath(target));
        var targetParent = Path.GetDirectoryName(target)
            ?? throw new ArgumentException("--data must be a new directory, not a filesystem root");
        var backupDir = Path.GetDirectoryName(plan.Manifest)!;
        var relativeTarget = Path.GetRelativePath(backupDir, target);
        if (relativeTarget == "." || (!Path.IsPathRooted(relativeTarget) && relativeTarget != ".."
            && !relativeTarget.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal)))
            throw new ArgumentException("--data must be outside the backup directory");
        EnsureEmptyTarget(target);
        using var dataDirectoryLock = DataDirectoryLock.Acquire(target);
        EnsureEmptyTarget(target);

        Directory.CreateDirectory(targetParent);
        var work = Path.Combine(targetParent, ".influx-import-" + Guid.NewGuid().ToString("N"));
        progress?.Stage("prepare", $"manifest={plan.Manifest} staging_path={work} (target stays empty until publication)");
        if (OperatingSystem.IsWindows()) Directory.CreateDirectory(work);
        else Directory.CreateDirectory(work, UnixFileMode.UserRead | UnixFileMode.UserWrite | UnixFileMode.UserExecute);

        var compactCheckInterval = Math.Clamp((long)options.FlushThreshold * 32, BatchPoints, CompactCheckFieldValues);
        long count = 0;
        try
        {
            var resultPath = Path.Combine(work, "data");
            var extractPath = Path.Combine(work, "tsm");
            var emptyWal = Directory.CreateDirectory(Path.Combine(work, "empty-wal")).FullName;
            using (var engine = new TsdbEngine(resultPath, options.FlushThreshold, options.Wal.MaxWalFileBytes,
                options.Wal.Fsync, options.Wal.FsyncIntervalMs, rpCheckIntervalMs: 0,
                maxSeriesPerDb: options.Storage.MaxSeriesPerDatabase,
                maxFieldsPerMeasurement: Math.Min(options.Storage.MaxFieldsPerMeasurement, byte.MaxValue),
                flushIntervalMs: 0, maxBufferPoints: options.Storage.MaxBufferPoints,
                maxBufferBytes: options.Storage.MaxBufferBytes, compactionIntervalMs: 0,
                minFreeDiskBytes: options.Storage.MinFreeDiskBytes, walSyncOnWrite: options.Wal.SyncOnWrite,
                compactionBlockPoints: options.Storage.CompactionBlockPoints))
            {
                // Preserve the selected DB/RP names and default when that RP is included; import
                // with unlimited retention so historical data isn't lost on the next startup.
                foreach (var db in plan.Shards.GroupBy(s => s.Database, StringComparer.Ordinal))
                {
                    var policies = db.Select(s => s.Policy).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToArray();
                    var defaultPolicy = plan.Defaults[db.Key];
                    if (!policies.Contains(defaultPolicy, StringComparer.Ordinal)) defaultPolicy = policies[0];
                    engine.CreateDatabaseWithRp(db.Key, 0, 0, 1, defaultPolicy);
                    foreach (var policy in policies) engine.Meta.EnsureRp(db.Key, policy);
                }

                int completed = 0;
                foreach (var shard in plan.Shards)
                {
                    var shardDetail = $"source_shard={shard.Database}/{shard.Policy}/{shard.Id} archive={Path.GetFileName(shard.Archive)} archive_uncompressed_bytes={shard.UncompressedBytes}";
                    progress?.Stage("extract", shardDetail);
                    Directory.CreateDirectory(extractPath);
                    int tsmCount;
                    try
                    {
                        tsmCount = ExtractShard(shard, extractPath);
                        if (tsmCount > 0)
                        {
                            progress?.Stage("verify", $"{shardDetail} tsm_files={tsmCount}");
                            Verify(inspector, extractPath, tsmCount);
                            progress?.Stage("decode_write", shardDetail);
                            count = checked(count + RunInspector(inspector,
                                ["export", "-out", "-", "-lponly", "-datadir", extractPath, "-waldir", emptyWal, "-database", shard.Database, "-retention", shard.Policy],
                                stdout => WriteLines(stdout, engine, shard, compactCheckInterval, progress, shardDetail), allowExportProgress: true));
                            progress?.Stage("compact", shardDetail);
                            engine.CompactImportSegments(shard.Database, shard.Policy, finish: false);
                        }
                    }
                    finally
                    {
                        Directory.Delete(extractPath, recursive: true);
                    }
                    completed++;
                    progress?.Stage("shard_complete", $"{shardDetail} tsm_files={tsmCount}", completed);
                }
                progress?.Stage("flush", "all source archives processed; flushing staged data");
                engine.FlushAll();
                progress?.Stage("repack", "final packing of staged segments; archive percentage is not overall progress");
                var packed = OfflineShardRepacker.Run(engine, null, null, targetMiB, importOrdering: true, reencode: true,
                    queryBlockPoints: options.Storage.CompactionBlockPoints == 8192 ? null : options.Storage.CompactionBlockPoints,
                    progress: progress == null ? null : detail => progress.Stage("repack", detail));
                progress?.Stage("save_metadata", $"segment_files={packed.FilesBefore}->{packed.FilesAfter} segment_bytes={packed.BytesBefore}->{packed.BytesAfter}");
                engine.Meta.Save();
                if (!engine.Health.WriteAvailable || engine.Health.FailureCount != 0)
                    throw new IOException("MiniInflux storage reported a failure while importing");
            }

            if (!dryRun)
            {
                progress?.Stage("publish", $"publishing staged data to {target}");
                EnsureEmptyTarget(target);
                if (Directory.Exists(target)) Directory.Delete(target, recursive: false);
                Directory.Move(resultPath, target);
            }
            return new Result(plan.Manifest, target, plan.Shards.Count, count, dryRun);
        }
        catch
        {
            progress?.Failure();
            throw;
        }
        finally
        {
            progress?.Stage("cleanup", $"staging_path={work}");
            Directory.Delete(work, recursive: true);
        }
    }

    private static void EnsureEmptyTarget(string target)
    {
        if (Path.Exists(target + ".restore-pending") || Path.Exists(target + ".restore-previous"))
            throw new InvalidOperationException("import destination has a previous MiniInflux restore operation; choose a fresh --data path");
        if (!Path.Exists(target)) return;
        if (!Directory.Exists(target) || File.GetAttributes(target).HasFlag(FileAttributes.ReparsePoint)
            || Directory.EnumerateFileSystemEntries(target).Any())
            throw new InvalidOperationException($"import destination must be a new or empty directory: {target}");
    }

    internal static Plan PlanBackup(string source, string? database = null)
    {
        if (database != null) IdentifierValidator.ValidateDatabaseName(database);
        var path = Path.GetFullPath(source);
        if (Directory.Exists(path))
        {
            var candidates = Directory.EnumerateFiles(path, "*.manifest").Take(2).ToArray();
            if (candidates.Length != 1)
                throw new InvalidDataException("expected exactly one InfluxDB portable .manifest; select an explicit manifest when several exist");
            path = candidates[0];
        }
        if (!path.EndsWith(".manifest", StringComparison.Ordinal))
            throw new InvalidDataException("expected an InfluxDB portable .manifest file (legacy backups are not supported)");

        using var json = JsonDocument.Parse(ReadBoundedFile(path, MaxManifestBytes));
        var root = json.RootElement;
        var backupDir = Path.GetDirectoryName(path)!;
        var meta = root.GetProperty("meta");
        var metaPath = GetArchivePath(backupDir, RequiredString(meta, "fileName"), ".meta");
        var rawMetaSize = meta.GetProperty("size").GetInt64();
        var defaults = ParseMetadata(ReadBoundedFile(metaPath, MaxManifestBytes), rawMetaSize, out var metadataShards);

        var shards = new List<Shard>();
        var ids = new HashSet<ulong>();
        var archiveNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var databaseNames = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        var policyNames = new Dictionary<string, Dictionary<string, string>>(StringComparer.Ordinal);
        foreach (var entry in root.GetProperty("files").EnumerateArray())
        {
            var db = RequiredString(entry, "database");
            // Skip unselected archives before opening them. The chosen manifest and metadata
            // still have to agree for every selected shard.
            if (database != null && !string.Equals(db, database, StringComparison.Ordinal)) continue;
            var rp = RequiredString(entry, "policy");
            IdentifierValidator.ValidateDatabaseName(db);
            IdentifierValidator.ValidateRetentionPolicyName(rp);
            RejectNonPortablePath(db);
            RejectNonPortablePath(rp);
            RejectAliases(databaseNames, db);
            if (!policyNames.TryGetValue(db, out var policies))
                policyNames[db] = policies = new(StringComparer.OrdinalIgnoreCase);
            RejectAliases(policies, rp);

            var id = entry.GetProperty("shardID").GetUInt64();
            var size = entry.GetProperty("size").GetInt64();
            var name = RequiredString(entry, "fileName");
            if (id == 0 || size < 1024 || !ids.Add(id) || !archiveNames.Add(name))
                throw new InvalidDataException($"invalid or duplicate portable shard {db}/{rp}/{id}");
            if (!metadataShards.TryGetValue(id, out var location) || location != (db, rp))
                throw new InvalidDataException($"portable shard {db}/{rp}/{id} does not match backup metadata");
            var archive = GetArchivePath(backupDir, name, ".tar.gz");
            shards.Add(new Shard(db, rp, id, archive, size));
        }
        if (shards.Count == 0)
            throw new InvalidDataException(database == null
                ? "no data shards were listed in this portable manifest"
                : $"database '{database}' has no data shards in the selected portable manifest");

        // Process versions within a shard in the official export's filename order;
        // portable backups contain one archive per distinct shard.
        return new Plan(path, shards.OrderBy(s => s.Id).ToArray(), defaults);
    }

    private static void RejectNonPortablePath(string name)
    {
        var stem = name.Split('.', 2)[0].ToUpperInvariant();
        if (name.EndsWith(' ') || name.EndsWith('.') || stem is "CON" or "PRN" or "AUX" or "NUL"
            || (stem.Length == 4 && (stem.StartsWith("COM", StringComparison.Ordinal)
                || stem.StartsWith("LPT", StringComparison.Ordinal)) && stem[3] is >= '1' and <= '9'))
            throw new InvalidDataException($"database or retention policy has a non-portable path name: {name}");
    }

    private static void RejectAliases(Dictionary<string, string> names, string name)
    {
        if (!names.TryAdd(name, name) && !string.Equals(names[name], name, StringComparison.Ordinal))
            throw new InvalidDataException($"case-insensitive path name collision: {name}");
    }

    private static string RequiredString(JsonElement value, string name) =>
        value.GetProperty(name).GetString() is { Length: > 0 } result ? result
        : throw new InvalidDataException($"portable backup manifest is missing {name}");

    private static string GetArchivePath(string root, string name, string suffix)
    {
        if (name != Path.GetFileName(name) || !name.EndsWith(suffix, StringComparison.Ordinal)
            || name.IndexOfAny(['/', '\\', ':']) >= 0)
            throw new InvalidDataException($"invalid portable backup file name: {name}");
        var path = Path.Combine(root, name);
        EnsureRegularSource(path);
        return path;
    }

    private static void EnsureRegularSource(string path)
    {
        if (!File.Exists(path) || (File.GetAttributes(path) & (FileAttributes.ReparsePoint | FileAttributes.Directory)) != 0)
            throw new InvalidDataException($"missing or invalid portable backup file: {path}");
    }

    private static byte[] ReadBoundedFile(string path, int maximum)
    {
        EnsureRegularSource(path);
        using var file = File.OpenRead(path);
        if (file.Length <= 0 || file.Length > maximum)
            throw new InvalidDataException($"portable backup file has an invalid size: {path}");
        var bytes = new byte[(int)file.Length];
        file.ReadExactly(bytes);
        if (file.ReadByte() != -1) throw new InvalidDataException($"portable backup file changed while reading: {path}");
        return bytes;
    }

    internal static int ExtractShard(Shard shard, string root)
    {
        EnsureRegularSource(shard.Archive);
        var prefix = $"{shard.Database}/{shard.Policy}/{shard.Id.ToString(CultureInfo.InvariantCulture)}";
        var dir = Directory.CreateDirectory(Path.Combine(root, shard.Database, shard.Policy,
            shard.Id.ToString(CultureInfo.InvariantCulture))).FullName;
        using var file = File.OpenRead(shard.Archive);
        // GZipStream accepts some incomplete streams (including a missing footer) as EOF.
        // OSS portable archives are single gzip members, so validate their footer independently.
        if (file.Length < 18) throw new InvalidDataException($"truncated gzip archive: {shard.Archive}");
        Span<byte> footer = stackalloc byte[8];
        file.Position = file.Length - footer.Length;
        file.ReadExactly(footer);
        var expectedCrc = BinaryPrimitives.ReadUInt32LittleEndian(footer);
        var expectedSize = BinaryPrimitives.ReadUInt32LittleEndian(footer[4..]);
        if (expectedSize != unchecked((uint)shard.UncompressedBytes))
            throw new InvalidDataException($"missing or invalid gzip footer size: {shard.Archive}");
        file.Position = 0;
        using var gzip = new GZipStream(file, CompressionMode.Decompress);
        using var bounded = new LengthGuard(gzip, shard.UncompressedBytes);
        using var tar = new TarReader(bounded, leaveOpen: true);
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var tsmFiles = new HashSet<string>(StringComparer.Ordinal);
        var tombstones = new HashSet<string>(StringComparer.Ordinal);
        TarEntry? entry;
        while ((entry = tar.GetNextEntry(copyData: false)) != null)
        {
            var name = entry.Name.TrimEnd('/');
            if (entry.EntryType == TarEntryType.Directory && name == prefix) continue;
            if (!name.StartsWith(prefix + "/", StringComparison.Ordinal))
                throw new InvalidDataException($"shard archive path does not match its manifest: {entry.Name}");
            var relative = name[(prefix.Length + 1)..];
            if (relative.Length == 0 || relative.Split('/').Any(p => p is "" or "." or "..")
                || relative.IndexOfAny(['\\', ':']) >= 0)
                throw new InvalidDataException($"invalid portable shard member: {entry.Name}");
            // InfluxDB OSS snapshots normally only contain TSM and tombstone files.
            // Ignore optional index metadata, never follow or extract it.
            var isRegular = entry.EntryType is TarEntryType.RegularFile or TarEntryType.V7RegularFile;
            if (entry.EntryType != TarEntryType.Directory && !isRegular)
                throw new InvalidDataException($"unsupported portable shard entry type: {entry.EntryType}");
            if (relative == "index" || relative.StartsWith("index/", StringComparison.Ordinal)) continue;
            if (!isRegular || relative.Contains('/') || !seen.Add(relative) || entry.DataStream == null || entry.Length <= 0)
                throw new InvalidDataException($"invalid or duplicate shard file: {entry.Name}");

            var extension = Path.GetExtension(relative);
            var stem = Path.GetFileNameWithoutExtension(relative);
            if (stem.Length == 0 || stem.Any(c => !char.IsAsciiDigit(c) && c != '-'))
                throw new InvalidDataException($"unexpected shard file name: {entry.Name}");
            if (extension == ".tsm") tsmFiles.Add(stem);
            else if (extension == ".tombstone") tombstones.Add(stem);
            else throw new InvalidDataException($"unsupported shard file extension: {entry.Name} (WAL and legacy backups are not supported)");

            using var dest = new FileStream(Path.Combine(dir, relative), FileMode.CreateNew, FileAccess.Write);
            entry.DataStream.CopyTo(dest);
            if (dest.Length != entry.Length) throw new InvalidDataException($"truncated shard member: {entry.Name}");
        }

        // Drain through the gzip trailer so its CRC and the manifest's total raw tar length
        // are checked even when TarReader stops at the first zero block.
        Span<byte> padding = stackalloc byte[1024];
        int read;
        while ((read = bounded.Read(padding)) != 0)
            if (padding[..read].ContainsAnyExcept((byte)0))
                throw new InvalidDataException($"nonzero trailing data in shard archive: {shard.Archive}");
        if (bounded.BytesRead != shard.UncompressedBytes || bounded.Crc != expectedCrc)
            throw new InvalidDataException($"shard archive length or gzip checksum mismatch: {shard.Archive}");
        if (!tombstones.IsSubsetOf(tsmFiles))
            throw new InvalidDataException($"orphan tombstone in shard archive: {shard.Archive}");
        return tsmFiles.Count;
    }

    private sealed class LengthGuard(Stream inner, long size) : Stream
    {
        private static readonly uint[] CrcTable = MakeCrcTable();
        private uint _crc = uint.MaxValue;
        public long BytesRead { get; private set; }
        public uint Crc => ~_crc;

        // gzip uses IEEE CRC32, not the CRC32C used by MiniInflux storage.
        private static uint[] MakeCrcTable()
        {
            var table = new uint[256];
            for (uint i = 0; i < table.Length; i++)
            {
                uint crc = i;
                for (int bit = 0; bit < 8; bit++)
                    crc = (crc >> 1) ^ ((crc & 1) != 0 ? 0xEDB88320u : 0);
                table[i] = crc;
            }
            return table;
        }
        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => throw new NotSupportedException(); set => throw new NotSupportedException(); }
        public override int Read(byte[] buffer, int offset, int count) => Read(buffer.AsSpan(offset, count));
        public override int Read(Span<byte> buffer)
        {
            var count = inner.Read(buffer[..(int)Math.Min(buffer.Length, Math.Max(1, size - BytesRead))]);
            BytesRead = checked(BytesRead + count);
            if (BytesRead > size) throw new InvalidDataException("portable shard expands beyond its declared size");
            uint crc = _crc;
            foreach (var value in buffer[..count]) crc = CrcTable[(crc ^ value) & 255] ^ (crc >> 8);
            _crc = crc;
            return count;
        }
        public override void Flush() => throw new NotSupportedException();
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    // Read only the protobuf fields needed to verify the manifest's shard identities and to retain
    // the default RP. A full metastore import would copy users, tasks, and incompatible policies.
    // Field numbers: InfluxDB 1.12 backup_util/internal/backup_util.proto and services/meta/internal/meta.proto.
    private static Dictionary<string, string> ParseMetadata(ReadOnlySpan<byte> meta, long expectedSize,
        out Dictionary<ulong, (string Database, string Policy)> shards)
    {
        var wrapper = new ProtoCursor(meta);
        ReadOnlySpan<byte> payload = default;
        while (wrapper.Next(out var field, out var wire))
        {
            if (field == 1 && wire == 2 && payload.IsEmpty) payload = wrapper.Blob();
            else wrapper.Skip(wire);
        }
        if (payload.IsEmpty || payload.Length != expectedSize)
            throw new InvalidDataException("portable metadata does not match the manifest's declared size");
        var defaults = new Dictionary<string, string>(StringComparer.Ordinal);
        shards = new();
        var data = new ProtoCursor(payload);
        while (data.Next(out var field, out var wire))
        {
            if (field != 5 || wire != 2) { data.Skip(wire); continue; }
            var db = new ProtoCursor(data.Blob());
            string name = "", defaultRp = "";
            var policies = new List<(string Name, List<ulong> Shards)>();
            while (db.Next(out field, out wire))
            {
                if (field == 1 && wire == 2) name = StrictUtf8.GetString(db.Blob());
                else if (field == 2 && wire == 2) defaultRp = StrictUtf8.GetString(db.Blob());
                else if (field == 3 && wire == 2) policies.Add(ParsePolicy(db.Blob()));
                else db.Skip(wire);
            }
            if (name.Length == 0 || !defaults.TryAdd(name, defaultRp))
                throw new InvalidDataException("missing or duplicate database in portable metadata");
            foreach (var policy in policies)
                foreach (var shardId in policy.Shards)
                    if (shardId == 0 || !shards.TryAdd(shardId, (name, policy.Name)))
                        throw new InvalidDataException("missing or duplicate shard in portable metadata");
        }
        return defaults;
    }

    private static (string Name, List<ulong> Shards) ParsePolicy(ReadOnlySpan<byte> payload)
    {
        var cursor = new ProtoCursor(payload);
        string name = "";
        List<ulong> ids = [];
        while (cursor.Next(out var field, out var wire))
        {
            if (field == 1 && wire == 2) name = StrictUtf8.GetString(cursor.Blob());
            else if (field == 5 && wire == 2)
            {
                var group = new ProtoCursor(cursor.Blob());
                bool deleted = false;
                List<ulong> groupIds = [];
                while (group.Next(out field, out wire))
                {
                    if (field == 4 && wire == 0) deleted = group.Number() != 0;
                    else if (field == 5 && wire == 2)
                    {
                        var shard = new ProtoCursor(group.Blob());
                        ulong id = 0;
                        while (shard.Next(out field, out wire))
                            if (field == 1 && wire == 0) id = shard.Number();
                            else shard.Skip(wire);
                        groupIds.Add(id);
                    }
                    else group.Skip(wire);
                }
                if (!deleted) ids.AddRange(groupIds);
            }
            else cursor.Skip(wire);
        }
        if (name.Length == 0) throw new InvalidDataException("missing retention policy name in portable metadata");
        return (name, ids);
    }

    private ref struct ProtoCursor(ReadOnlySpan<byte> bytes)
    {
        private ReadOnlySpan<byte> _remaining = bytes;

        public bool Next(out int field, out int wire)
        {
            if (_remaining.IsEmpty) { field = wire = 0; return false; }
            var key = Number();
            if (key == 0 || key > uint.MaxValue)
                throw new InvalidDataException("invalid protobuf field in portable metadata");
            field = (int)(key >> 3);
            wire = (int)(key & 7);
            if (field == 0) throw new InvalidDataException("invalid protobuf field in portable metadata");
            return true;
        }

        public ulong Number()
        {
            ulong number = 0;
            for (int shift = 0; shift < 70 && !_remaining.IsEmpty; shift += 7)
            {
                byte b = _remaining[0];
                _remaining = _remaining[1..];
                if (shift == 63 && b > 1) break;
                number |= (ulong)(b & 127) << shift;
                if (b < 128) return number;
            }
            throw new InvalidDataException("invalid protobuf integer in portable metadata");
        }

        public ReadOnlySpan<byte> Blob() => Take(Number());
        private ReadOnlySpan<byte> Take(ulong size)
        {
            if (size > (ulong)_remaining.Length) throw new InvalidDataException("truncated portable metadata");
            var result = _remaining[..(int)size];
            _remaining = _remaining[(int)size..];
            return result;
        }

        public void Skip(int wire)
        {
            switch (wire)
            {
                case 0: Number(); break;
                case 1: Take(8); break;
                case 2: Blob(); break;
                case 5: Take(4); break;
                default: throw new InvalidDataException("unsupported protobuf field in portable metadata");
            }
        }
    }

    private static void Verify(string inspector, string root, int expectedFiles) =>
        RunInspector(inspector, ["verify", "-dir", root], stdout =>
        {
            int healthy = 0;
            bool summary = false;
            foreach (var line in ReadBoundedLines(stdout))
            {
                if (line.EndsWith(": healthy", StringComparison.Ordinal)) healthy++;
                else if (line.StartsWith("Broken Blocks: 0 / ", StringComparison.Ordinal) && !summary) summary = true;
                else throw new InvalidDataException($"InfluxDB TSM checksum verification failed: {line}");
            }
            if (!summary || healthy != expectedFiles)
                throw new InvalidDataException($"InfluxDB TSM verification did not validate all {expectedFiles} files");
            return healthy;
        });

    private static T RunInspector<T>(string inspector, string[] arguments, Func<TextReader, T> readOutput, bool allowExportProgress = false)
    {
        var start = new ProcessStartInfo(inspector)
        {
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            StandardOutputEncoding = StrictUtf8,
            StandardErrorEncoding = StrictUtf8,
            CreateNoWindow = true
        };
        foreach (var argument in arguments) start.ArgumentList.Add(argument);
        using var child = Process.Start(start) ?? throw new IOException("failed to start influx_inspect");
        var stderr = Task.Run(() =>
        {
            try
            {
                string? problem = null;
                foreach (var line in ReadBoundedLines(child.StandardError))
                {
                    if (line.Length == 0) continue;
                    if (allowExportProgress && (line.StartsWith("writing out tsm file data for ", StringComparison.Ordinal)
                        && (line.EndsWith("...", StringComparison.Ordinal) || line.EndsWith("...complete.", StringComparison.Ordinal))
                        || line == "complete.")) continue;
                    problem ??= line;
                }
                return problem;
            }
            catch
            {
                TryKill(child);
                throw;
            }
        });
        try
        {
            // Line protocol does not use a BOM. If a measurement starts with U+FEFF it is
            // part of its name, not a stream marker.
            using var stdout = new StreamReader(child.StandardOutput.BaseStream, StrictUtf8,
                detectEncodingFromByteOrderMarks: false, bufferSize: 16 * 1024, leaveOpen: true);
            var result = readOutput(stdout);
            child.WaitForExit();
            var problem = stderr.GetAwaiter().GetResult();
            if (child.ExitCode != 0 || problem != null)
                throw new InvalidDataException($"influx_inspect {arguments[0]} failed (exit {child.ExitCode}): {problem}");
            return result;
        }
        catch
        {
            TryKill(child);
            child.WaitForExit();
            try { stderr.GetAwaiter().GetResult(); } catch { /* Report the original stream/process error. */ }
            throw;
        }
    }

    private static void TryKill(Process child)
    {
        try { if (!child.HasExited) child.Kill(entireProcessTree: true); }
        catch (InvalidOperationException) { /* It already exited. */ }
        catch (System.ComponentModel.Win32Exception) { /* An exit raced with Kill. */ }
    }

    private static long WriteLines(TextReader stdout, TsdbEngine engine, Shard shard, long compactCheckInterval, ImportProgress? progress, string shardDetail)
    {
        var batch = new List<Point>(BatchPoints);
        int chars = 0;
        long lines = 0;
        long nextCompactCheck = compactCheckInterval;
        foreach (var line in ReadBoundedLines(stdout))
        {
            lines++;
            Point point;
            try
            {
                point = ParseExportedLine(line.AsSpan());
            }
            catch (Exception ex) when (ex is FormatException or OverflowException or ArgumentException)
            {
                throw new InvalidDataException(
                    $"invalid or unsupported line protocol in {shard.Database}/{shard.Policy}/{shard.Id}, line {lines}. " +
                    "Unsigned integers and unsupported field types cannot be imported.", ex);
            }
            batch.Add(point);
            chars += line.Length;
            if (batch.Count >= BatchPoints || chars >= BatchChars)
            {
                engine.Write(shard.Database, shard.Policy, batch);
                progress?.AddFields(batch.Count);
                batch.Clear();
                chars = 0;
                if (lines >= nextCompactCheck)
                {
                    progress?.Stage("compact", shardDetail);
                    engine.CompactImportSegments(shard.Database, shard.Policy, finish: false);
                    progress?.Stage("decode_write", shardDetail);
                    nextCompactCheck = lines + compactCheckInterval;
                }
            }
        }
        if (batch.Count > 0)
        {
            engine.Write(shard.Database, shard.Policy, batch);
            progress?.AddFields(batch.Count);
        }
        return lines;
    }

    // influx_inspect exports exactly one field value per line. The server's general-purpose
    // parser normalizes backslashes, so decode the export's three escape contexts explicitly.
    internal static Point ParseExportedLine(ReadOnlySpan<char> line)
    {
        int first = FindSeparator(line, ' ');
        int last = line.LastIndexOf(' ');
        if (first <= 0 || last <= first + 1 || !long.TryParse(line[(last + 1)..], NumberStyles.AllowLeadingSign,
                CultureInfo.InvariantCulture, out var timestamp))
            throw new FormatException("missing explicit nanosecond timestamp");

        var series = line[..first];
        int comma = FindSeparator(series, ',');
        var measurement = DecodeKey(comma < 0 ? series : series[..comma], ", ");
        var tags = new Dictionary<string, string>(StringComparer.Ordinal);
        while (comma >= 0)
        {
            series = series[(comma + 1)..];
            comma = FindSeparator(series, ',');
            var tag = comma < 0 ? series : series[..comma];
            int eq = FindSeparator(tag, '=');
            if (eq <= 0 || eq == tag.Length - 1 || tags.Count == byte.MaxValue
                || !tags.TryAdd(DecodeKey(tag[..eq], ", ="), DecodeKey(tag[(eq + 1)..], ", =")))
                throw new FormatException("invalid, duplicate or too many series tags");
        }

        var field = line[(first + 1)..last];
        int equals = FindSeparator(field, '=');
        if (equals <= 0 || equals == field.Length - 1) throw new FormatException("missing field value");
        string key = DecodeKey(field[..equals], ", =\"");
        var value = field[(equals + 1)..];
        FieldValue parsed;
        if (value[0] == '"')
        {
            if (value.Length < 2 || value[^1] != '"') throw new FormatException("unterminated string field");
            var quoted = value[1..^1];
            var decoded = new StringBuilder(quoted.Length);
            for (int i = 0; i < quoted.Length; i++)
            {
                char c = quoted[i];
                if (c == '\\')
                {
                    if (++i == quoted.Length || quoted[i] is not ('\\' or '"'))
                        throw new FormatException("invalid string field escape");
                    c = quoted[i];
                }
                else if (c == '"') throw new FormatException("unexpected string field quote");
                decoded.Append(c);
            }
            var stringValue = decoded.ToString();
            if (StrictUtf8.GetByteCount(stringValue) > ushort.MaxValue)
                throw new FormatException("string field exceeds MiniInflux WAL limits");
            parsed = FieldValue.FromString(stringValue);
        }
        else if (value[^1] == 'i')
            parsed = FieldValue.FromInteger(long.Parse(value[..^1], NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture));
        else if (value.SequenceEqual("true")) parsed = FieldValue.FromBoolean(true);
        else if (value.SequenceEqual("false")) parsed = FieldValue.FromBoolean(false);
        else if (double.TryParse(value, NumberStyles.Float, CultureInfo.InvariantCulture, out var number) && double.IsFinite(number))
            parsed = FieldValue.FromDouble(number);
        else throw new FormatException("unsupported field value");

        return new Point { Measurement = measurement, Tags = tags, Fields = new(StringComparer.Ordinal) { [key] = parsed }, TimestampNs = timestamp };
    }

    private static int FindSeparator(ReadOnlySpan<char> key, char separator)
    {
        for (int i = 0; i < key.Length; i++)
            if (key[i] == separator && (i == 0 || key[i - 1] != '\\')) return i;
        return -1;
    }

    private static string DecodeKey(ReadOnlySpan<char> key, ReadOnlySpan<char> escapable)
    {
        if (key.IsEmpty || StrictUtf8.GetByteCount(key) > ushort.MaxValue)
            throw new FormatException("empty or oversized measurement, tag or field key");
        if (key.IndexOf('\\') < 0)
        {
            if (key.ContainsAny(escapable)) throw new FormatException("unescaped delimiter in key");
            return key.ToString();
        }
        var value = new StringBuilder(key.Length);
        for (int i = 0; i < key.Length; i++)
        {
            if (key[i] == '\\' && i + 1 < key.Length && escapable.Contains(key[i + 1])) i++;
            else if (escapable.Contains(key[i])) throw new FormatException("unescaped delimiter in key");
            value.Append(key[i]);
        }
        return value.ToString();
    }

    private static IEnumerable<string> ReadBoundedLines(TextReader reader)
    {
        var buffer = new char[16 * 1024];
        var line = new StringBuilder();
        int count;
        while ((count = reader.Read(buffer, 0, buffer.Length)) != 0)
        {
            for (int start = 0; start < count;)
            {
                var end = Array.IndexOf(buffer, '\n', start, count - start);
                var length = (end < 0 ? count : end) - start;
                if (line.Length + length > MaxLineChars)
                    throw new InvalidDataException("influx_inspect output exceeded the maximum supported line length");
                line.Append(buffer, start, length);
                if (end < 0) break;
                if (line.Length != 0 && line[^1] == '\r') line.Length--;
                yield return line.ToString();
                line.Clear();
                start = end + 1;
            }
        }
        if (line.Length != 0)
            throw new InvalidDataException("influx_inspect emitted a line without a final newline");
    }
}
