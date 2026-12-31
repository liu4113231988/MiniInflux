using System.Buffers;
using System.Buffers.Binary;
using System.Text.Json;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Cli;

/// <summary>Read-only physical storage accounting. Never opens an engine or replays a WAL.</summary>
internal static class StorageFootprintAnalyzer
{
    private const uint SegmentMagic = 0x4D545344;
    private const uint MetadataMagic = 0x4D455441;
    private const uint FooterMagic = 0x4D455446;
    private const int BufferSize = 128 * 1024;
    private const int MaxStringBytes = 16 * 1024 * 1024;
    private static readonly StringComparer PathComparer = OperatingSystem.IsWindows()
        ? StringComparer.OrdinalIgnoreCase : StringComparer.Ordinal;

    internal static CliStorageFootprintResult Analyze(string path)
    {
        var root = Path.TrimEndingDirectorySeparator(Path.GetFullPath(path));
        if (!Directory.Exists(root))
            throw new DirectoryNotFoundException($"data directory does not exist: {root}");
        // Do not let a path alias acquire a different lock from the running engine.
        for (var dir = new DirectoryInfo(root); dir != null; dir = dir.Parent)
            RejectLink(dir);
        var lockFile = new FileInfo(root + ".miniinflux.lock");
        if (lockFile.Exists) RejectLink(lockFile);
        using var directoryLock = DataDirectoryLock.Acquire(root);
        if (Path.Exists(root + ".restore-pending") || Path.Exists(root + ".restore-previous"))
            throw new InvalidDataException("complete or resolve the pending restore before inspecting storage");

        var result = new CliStorageFootprintResult { DataPath = root };
        var manifestPath = Path.Combine(root, "meta", "manifest.json");
        // Catalog entries, not decoded data points, are the only data-sized collection retained.
        // Enumerate the tree once, consuming registered paths and keeping bounded histograms.
        var registered = LoadRegisteredSegments(root, manifestPath);
        result.RegisteredSegmentFiles = registered.Count;
        var crcBuffer = ArrayPool<byte>.Shared.Rent(BufferSize);
        try
        {
            foreach (var file in EnumerateFilesChecked(new DirectoryInfo(root), 0))
            {
                var relative = Path.GetRelativePath(root, file.FullName);
                var parts = relative.Split(Path.DirectorySeparatorChar, 2);
                var prefix = parts.Length > 1 ? parts[0] : string.Empty;
                var length = file.Length;
                result.TotalFiles++;
                result.TotalBytes = checked(result.TotalBytes + length);
                if (file.Name.EndsWith(".tmp", StringComparison.OrdinalIgnoreCase))
                {
                    result.TemporaryFiles++;
                    result.TemporaryBytes += length;
                }

                if (PathComparer.Equals(prefix, "db") && file.Extension.Equals(".seg", StringComparison.OrdinalIgnoreCase))
                {
                    result.SegmentFiles++;
                    result.SegmentBytes += length;
                    if (!registered.Remove(file.FullName))
                    {
                        result.UnregisteredSegmentFiles++;
                        result.UnregisteredSegmentBytes += length;
                    }
                    AnalyzeSegment(file.FullName, length, result, crcBuffer);
                }
                else if (PathComparer.Equals(prefix, "wal"))
                {
                    result.WalDirectoryBytes += length;
                    if (file.Extension.Equals(".wal", StringComparison.OrdinalIgnoreCase))
                    {
                        result.WalFiles++;
                        result.WalFileBytes += length;
                    }
                }
                else if (PathComparer.Equals(prefix, "meta"))
                {
                    result.MetaBytes += length;
                    if (PathComparer.Equals(file.FullName, manifestPath))
                        result.ManifestBytes = length;
                    else if (PathComparer.Equals(file.FullName, manifestPath + ".bak"))
                        result.ManifestBackupBytes = length;
                }
                else if (PathComparer.Equals(prefix, "tombstones"))
                    result.TombstoneBytes += length;
                else
                    result.OtherBytes += length;
            }

            if (registered.Count != 0)
                throw new InvalidDataException($"manifest references {registered.Count} missing segment file(s), e.g. {Path.GetRelativePath(root, registered.First())}");
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(crcBuffer);
        }

        if (result.SegmentBytes != result.TimestampPayloadBytes + result.ValuePayloadBytes +
            result.BlockHeaderBytes + result.FooterBytes + result.FileFramingBytes)
            throw new InvalidDataException("segment footprint did not reconcile");
        return result;
    }

    private static void RejectLink(FileSystemInfo item)
    {
        if ((item.Attributes & FileAttributes.ReparsePoint) != 0)
            throw new InvalidDataException($"symbolic links and junctions are not supported: {item.FullName}");
    }

    private static IEnumerable<FileInfo> EnumerateFilesChecked(DirectoryInfo directory, int depth)
    {
        if (depth > 128) throw new InvalidDataException($"directory nesting is too deep: {directory.FullName}");
        foreach (var entry in directory.EnumerateFileSystemInfos())
        {
            RejectLink(entry);
            if (entry is DirectoryInfo child)
            {
                foreach (var nested in EnumerateFilesChecked(child, depth + 1))
                    yield return nested;
            }
            else if (entry is FileInfo file)
                yield return file;
        }
    }

    private static HashSet<string> LoadRegisteredSegments(string root, string manifestPath)
    {
        var metaDirectory = new DirectoryInfo(Path.GetDirectoryName(manifestPath)!);
        if (metaDirectory.Exists) RejectLink(metaDirectory);
        if (!File.Exists(manifestPath))
            throw new InvalidDataException($"manifest file does not exist: {manifestPath}");
        RejectLink(new FileInfo(manifestPath));
        using var stream = File.OpenRead(manifestPath);
        var catalog = JsonSerializer.Deserialize(stream, ManifestJsonContext.Default.ManifestData);
        if (catalog?.Databases == null)
            throw new InvalidDataException("manifest is invalid or empty");
        var result = new HashSet<string>(PathComparer);
        var dbNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (db, database) in catalog.Databases)
        {
            if (!IdentifierValidator.IsValidDatabaseName(db) || !dbNames.Add(db) || database?.RetentionPolicies == null)
                throw new InvalidDataException($"invalid or duplicate database in manifest: {db}");
            var rpNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var (rp, policy) in database.RetentionPolicies)
            {
                if (!IdentifierValidator.IsValidRetentionPolicyName(rp) || !rpNames.Add(rp) || policy?.ShardGroups == null)
                    throw new InvalidDataException($"invalid or duplicate retention policy in manifest: {db}/{rp}");
                var shardIds = new HashSet<int>();
                foreach (var shard in policy.ShardGroups)
                {
                    if (shard == null || shard.Id <= 0 || !shardIds.Add(shard.Id) || shard.SegmentFiles == null ||
                        shard.StartTimeNs >= shard.EndTimeNs)
                        throw new InvalidDataException($"invalid or duplicate shard in manifest: {db}/{rp}");
                    foreach (var name in shard.SegmentFiles)
                    {
                        if (!IdentifierValidator.IsValidDatabaseName(name) || !name.EndsWith(".seg", StringComparison.OrdinalIgnoreCase))
                            throw new InvalidDataException($"invalid segment name in manifest: {name}");
                        var file = Path.Combine(root, "db", db, rp, "shards", shard.Id.ToString("D6"), name);
                        if (!result.Add(file))
                            throw new InvalidDataException($"duplicate segment reference in manifest: {file}");
                    }
                }
            }
        }
        return result;
    }

    private static void AnalyzeSegment(string path, long expectedLength, CliStorageFootprintResult result, byte[] buffer)
    {
        try
        {
            using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read, BufferSize);
            if (stream.Length != expectedLength || stream.Length < 12)
                throw new InvalidDataException("unexpected segment length");
            // Always verify the checksum: this is an offline diagnostic, not the hot read path.
            long dataEnd = stream.Length - sizeof(uint);
            var crc = IncrementalCrc32.Create();
            long remaining = dataEnd;
            while (remaining > 0)
            {
                var count = (int)Math.Min(remaining, BufferSize);
                stream.ReadExactly(buffer.AsSpan(0, count));
                crc.Append(buffer.AsSpan(0, count));
                remaining -= count;
            }
            Span<byte> crcBytes = stackalloc byte[4];
            stream.ReadExactly(crcBytes);
            if (BinaryPrimitives.ReadUInt32LittleEndian(crcBytes) != crc.GetResult())
                throw new InvalidDataException("segment CRC mismatch");
            stream.Position = 0;
            using var reader = new BinaryReader(stream);
            if (reader.ReadUInt32() != SegmentMagic)
                throw new InvalidDataException("invalid segment magic");
            // Same historical framing as SegmentReader: v1 has only column count, v2-v4 a version byte.
            Span<byte> header = stackalloc byte[4];
            stream.ReadExactly(header);
            byte version = 1;
            int columns;
            if (header[0] is >= 2 and <= 4)
            {
                version = header[0];
                header[1..].CopyTo(header);
                header[3] = reader.ReadByte();
                columns = BinaryPrimitives.ReadInt32LittleEndian(header);
            }
            else columns = BinaryPrimitives.ReadInt32LittleEndian(header);
            var framingBytes = stream.Position + sizeof(uint);
            var headerEnd = stream.Position;
            long bodyEnd = dataEnd;
            long footerBytes = 0;
            if (version == 4)
            {
                if (dataEnd < headerEnd + 24) throw new InvalidDataException("short v4 footer");
                stream.Position = dataEnd - 16;
                bodyEnd = reader.ReadInt64();
                var metadataBytes = reader.ReadInt32();
                if (reader.ReadUInt32() != FooterMagic || bodyEnd < headerEnd || metadataBytes < 8 ||
                    bodyEnd != dataEnd - 16 - metadataBytes)
                    throw new InvalidDataException("invalid v4 footer bounds");
                footerBytes = metadataBytes + 16L;
            }

            var minBlockBytes = version switch { 1 => 41, 2 => 69, _ => 73 };
            if (columns < 0 || columns > (bodyEnd - headerEnd) / minBlockBytes)
                throw new InvalidDataException("invalid column count");
            stream.Position = headerEnd;
            long expectedMetadataSize = 8;
            for (var i = 0; i < columns; i++)
            {
                var blockStart = stream.Position;
                var prefix = ReadPrefix(reader, bodyEnd, version);
                var tsBytes = ReadPayloadLength(reader, bodyEnd);
                var valBytes = ReadPayloadLength(reader, bodyEnd);
                if (version >= 2)
                    ReadStats(reader, bodyEnd);
                var blockHeader = stream.Position - blockStart - tsBytes - valBytes;
                expectedMetadataSize += blockHeader - 8;
                result.FieldSamples += prefix.Points;
                result.DataBlocks++;
                result.TimestampPayloadBytes += tsBytes;
                result.ValuePayloadBytes += valBytes;
                result.BlockHeaderBytes += blockHeader;
                var kind = prefix.Kind.ToString();
                AddBucket(result.BlockPointDistribution, PointBucket(prefix.Points), prefix.Points, stream.Position - blockStart);
                AddBucket(result.TimestampCodecs, $"{prefix.TimestampCodec}/{prefix.TimestampCompression}", prefix.Points, tsBytes);
                AddBucket(result.ValueCodecs, $"{kind}/{prefix.ValueCodec}/{prefix.ValueCompression}", prefix.Points, valBytes);
                AddBucket(result.FieldKinds, kind, prefix.Points, tsBytes + valBytes);
                if (prefix.Kind != FieldKind.String)
                {
                    result.FixedWidthRawBytes += (long)prefix.Points * (prefix.Kind == FieldKind.Boolean ? 9 : 16);
                    result.FixedWidthEncodedPayloadBytes += tsBytes + valBytes;
                }
            }
            if (stream.Position != bodyEnd)
                throw new InvalidDataException("column framing does not match segment length");

            if (version == 4)
            {
                if (expectedMetadataSize != footerBytes - 16)
                    throw new InvalidDataException("metadata lengths do not match body");
                EnsureAvailable(stream, dataEnd - 16, 8);
                if (reader.ReadUInt32() != MetadataMagic || reader.ReadInt32() != columns)
                    throw new InvalidDataException("invalid v4 metadata header");
                for (var i = 0; i < columns; i++)
                {
                    _ = ReadPrefix(reader, dataEnd - 16, version);
                    ReadStats(reader, dataEnd - 16);
                }
                if (stream.Position != dataEnd - 16)
                    throw new InvalidDataException("unexpected metadata bytes");
            }

            result.FooterBytes += footerBytes;
            result.FileFramingBytes += framingBytes;
            AddBucket(result.SegmentVersions, $"v{version}", columns, expectedLength);
            AddBucket(result.SegmentLevels, Path.GetFileName(path).StartsWith("l2-", StringComparison.OrdinalIgnoreCase) ? "L2"
                : Path.GetFileName(path).StartsWith("l1-", StringComparison.OrdinalIgnoreCase) ? "L1" : "L0", columns, expectedLength);
            AddBucket(result.SegmentSizeDistribution, FileBucket(expectedLength), columns, expectedLength);
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException)
        {
            throw new InvalidDataException($"{path}: {ex.Message}", ex);
        }
    }

    private readonly record struct ColumnPrefix(FieldKind Kind, int Points, TimestampCodecKind TimestampCodec,
        BlockCompressionKind TimestampCompression, ValueCodecKind ValueCodec, BlockCompressionKind ValueCompression);

    private static ColumnPrefix ReadPrefix(BinaryReader reader, long end, byte version)
    {
        var stream = reader.BaseStream;
        for (var i = 0; i < 3; i++)
        {
            EnsureAvailable(stream, end, sizeof(int));
            var length = reader.ReadInt32();
            if (length < 0 || length > MaxStringBytes)
                throw new InvalidDataException("invalid identifier length");
            EnsureAvailable(stream, end, length);
            stream.Position += length;
        }
        EnsureAvailable(stream, end, version < 3 ? 21 : 25);
        var kind = (FieldKind)reader.ReadByte();
        var min = reader.ReadInt64();
        var max = reader.ReadInt64();
        var points = reader.ReadInt32();
        var tsCodec = version < 3 ? TimestampCodecKind.DeltaOfDeltaVarint : (TimestampCodecKind)reader.ReadByte();
        var tsCompression = version < 3 ? BlockCompressionKind.Brotli : (BlockCompressionKind)reader.ReadByte();
        var valCodec = version < 3 ? ValueCodecKind.Legacy : (ValueCodecKind)reader.ReadByte();
        var valCompression = version < 3 ? BlockCompressionKind.Brotli : (BlockCompressionKind)reader.ReadByte();
        if (points <= 0 || min > max || !Enum.IsDefined(kind) ||
            !Enum.IsDefined(tsCodec) || !Enum.IsDefined(tsCompression) ||
            !Enum.IsDefined(valCodec) || !Enum.IsDefined(valCompression))
            throw new InvalidDataException("invalid data-block descriptor");
        return new(kind, points, tsCodec, tsCompression, valCodec, valCompression);
    }

    private static int ReadPayloadLength(BinaryReader reader, long end)
    {
        var stream = reader.BaseStream;
        EnsureAvailable(stream, end, sizeof(int));
        var bytes = reader.ReadInt32();
        if (bytes <= 0) throw new InvalidDataException("invalid payload length");
        EnsureAvailable(stream, end, bytes);
        stream.Position += bytes;
        return bytes;
    }

    private static void ReadStats(BinaryReader reader, long end)
    {
        EnsureAvailable(reader.BaseStream, end, 28);
        reader.BaseStream.Position += 28;
    }

    private static void EnsureAvailable(Stream stream, long end, long bytes)
    {
        if (bytes < 0 || stream.Position > end || bytes > end - stream.Position)
            throw new InvalidDataException("truncated segment framing");
    }

    private static void AddBucket(SortedDictionary<string, CliStorageBucket> buckets, string name, long items, long bytes)
    {
        if (!buckets.TryGetValue(name, out var bucket))
            buckets.Add(name, bucket = new CliStorageBucket());
        bucket.Count++;
        bucket.Items += items;
        bucket.Bytes += bytes;
    }

    private static string PointBucket(int points) => points switch
    {
        < 64 => "1-63",
        < 256 => "64-255",
        < 1024 => "256-1023",
        < 2048 => "1024-2047",
        < 4096 => "2048-4095",
        < 8192 => "4096-8191",
        < 32768 => "8192-32767",
        _ => "32768+"
    };

    private static string FileBucket(long bytes) => bytes switch
    {
        < 64 * 1024 => "<64KiB",
        < 1024 * 1024 => "64KiB-1MiB",
        < 16 * 1024 * 1024 => "1-16MiB",
        < 128 * 1024 * 1024 => "16-128MiB",
        < 512 * 1024 * 1024 => "128-512MiB",
        _ => "512MiB+"
    };

    internal static void WriteText(CliStorageFootprintResult report, TextWriter output)
    {
        output.WriteLine($"path={report.DataPath}");
        output.WriteLine($"total_files={report.TotalFiles} total_bytes={report.TotalBytes}");
        output.WriteLine($"segment_files={report.SegmentFiles} segment_bytes={report.SegmentBytes} registered={report.RegisteredSegmentFiles} unregistered={report.UnregisteredSegmentFiles} unregistered_bytes={report.UnregisteredSegmentBytes}");
        output.WriteLine($"timestamp_payload_bytes={report.TimestampPayloadBytes} value_payload_bytes={report.ValuePayloadBytes} block_header_bytes={report.BlockHeaderBytes} footer_bytes={report.FooterBytes} file_framing_bytes={report.FileFramingBytes}");
        output.WriteLine($"data_blocks={report.DataBlocks} field_samples={report.FieldSamples} bytes_per_field_sample={report.BytesPerFieldSample:F3}");
        output.WriteLine($"fixed_width_raw_bytes={report.FixedWidthRawBytes} fixed_width_encoded_payload_bytes={report.FixedWidthEncodedPayloadBytes}");
        output.WriteLine($"wal_files={report.WalFiles} wal_file_bytes={report.WalFileBytes} wal_dir_bytes={report.WalDirectoryBytes} meta_bytes={report.MetaBytes} manifest_bytes={report.ManifestBytes} manifest_backup_bytes={report.ManifestBackupBytes} tombstone_bytes={report.TombstoneBytes} other_bytes={report.OtherBytes}");
        output.WriteLine($"temporary_files={report.TemporaryFiles} temporary_bytes={report.TemporaryBytes}");
        foreach (var (group, buckets) in new[] {
            ("segment_version", report.SegmentVersions), ("segment_level", report.SegmentLevels),
            ("segment_size", report.SegmentSizeDistribution), ("block_points", report.BlockPointDistribution),
            ("timestamp_codec", report.TimestampCodecs), ("value_codec", report.ValueCodecs), ("field_kind", report.FieldKinds) })
            foreach (var (name, bucket) in buckets)
                output.WriteLine($"{group} name={name} count={bucket.Count} items={bucket.Items} bytes={bucket.Bytes}");
        output.WriteLine("note=" + report.Note);
    }
}

public sealed class CliStorageBucket
{
    public long Count { get; set; }
    // Columns for segment buckets, field samples for data-block and codec buckets.
    public long Items { get; set; }
    public long Bytes { get; set; }
}

public sealed class CliStorageFootprintResult
{
    public int SchemaVersion { get; set; } = 1;
    public string Command { get; set; } = "inspect-storage";
    public string DataPath { get; set; } = "";
    public long TotalFiles { get; set; }
    public long TotalBytes { get; set; }
    public long SegmentFiles { get; set; }
    public long SegmentBytes { get; set; }
    public long RegisteredSegmentFiles { get; set; }
    public long UnregisteredSegmentFiles { get; set; }
    public long UnregisteredSegmentBytes { get; set; }
    public long TimestampPayloadBytes { get; set; }
    public long ValuePayloadBytes { get; set; }
    public long BlockHeaderBytes { get; set; }
    public long FooterBytes { get; set; }
    public long FileFramingBytes { get; set; }
    public long DataBlocks { get; set; }
    public long FieldSamples { get; set; }
    public double BytesPerFieldSample => FieldSamples == 0 ? 0 : (double)SegmentBytes / FieldSamples;
    public long FixedWidthRawBytes { get; set; }
    public long FixedWidthEncodedPayloadBytes { get; set; }
    public long WalFiles { get; set; }
    public long WalFileBytes { get; set; }
    public long WalDirectoryBytes { get; set; }
    public long MetaBytes { get; set; }
    public long ManifestBytes { get; set; }
    public long ManifestBackupBytes { get; set; }
    public long TombstoneBytes { get; set; }
    public long OtherBytes { get; set; }
    public long TemporaryFiles { get; set; }
    public long TemporaryBytes { get; set; }
    public SortedDictionary<string, CliStorageBucket> SegmentVersions { get; set; } = new(StringComparer.Ordinal);
    public SortedDictionary<string, CliStorageBucket> SegmentLevels { get; set; } = new(StringComparer.Ordinal);
    public SortedDictionary<string, CliStorageBucket> SegmentSizeDistribution { get; set; } = new(StringComparer.Ordinal);
    public SortedDictionary<string, CliStorageBucket> BlockPointDistribution { get; set; } = new(StringComparer.Ordinal);
    public SortedDictionary<string, CliStorageBucket> TimestampCodecs { get; set; } = new(StringComparer.Ordinal);
    public SortedDictionary<string, CliStorageBucket> ValueCodecs { get; set; } = new(StringComparer.Ordinal);
    public SortedDictionary<string, CliStorageBucket> FieldKinds { get; set; } = new(StringComparer.Ordinal);
    public string Note { get; set; } = "Logical file lengths, not filesystem allocation; field samples count physical column entries, not deduplicated logical rows; fixed-width estimates exclude strings; temporary files are a subset of total bytes. Segment CRC and framing are verified, not decoded values or WAL contents.";
}
