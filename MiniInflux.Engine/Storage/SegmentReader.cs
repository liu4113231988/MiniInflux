using System.Buffers;
using System.Buffers.Binary;
using System.Runtime.InteropServices;
using System.Text;
using MiniInflux.Net10.Model;

namespace MiniInflux.Net10.Storage;

public sealed record BlockStats(double Min, double Max, double Sum, int Count);

public sealed record SegmentColumn(
    string Measurement, string TagsCanonical, string Field, FieldKind Kind,
    long MinTime, long MaxTime, List<long> Timestamps, List<FieldValue> Values,
    BlockStats? Stats = null,
    TimestampCodecKind TimestampCodec = TimestampCodecKind.DeltaOfDeltaVarint,
    ValueCodecKind ValueCodec = ValueCodecKind.Legacy,
    BlockCompressionKind TimestampCompression = BlockCompressionKind.Brotli,
    BlockCompressionKind ValueCompression = BlockCompressionKind.Brotli);

public sealed record SegmentColumnMeta(
    string Measurement, string TagsCanonical, string Field, FieldKind Kind,
    long MinTime, long MaxTime, int PointCount, BlockStats? Stats = null,
    TimestampCodecKind TimestampCodec = TimestampCodecKind.DeltaOfDeltaVarint,
    ValueCodecKind ValueCodec = ValueCodecKind.Legacy,
    BlockCompressionKind TimestampCompression = BlockCompressionKind.Brotli,
    BlockCompressionKind ValueCompression = BlockCompressionKind.Brotli);

/// <summary>
/// Lightweight column read that contains only decoded timestamps (no field values).
/// Used by the fast count path to avoid decoding value blocks.
/// </summary>
public sealed record SegmentTimestampColumn(
    string Measurement, string TagsCanonical, string Field, FieldKind Kind,
    long MinTime, long MaxTime, List<long> Timestamps);

public sealed record SegmentMetadataReadResult(List<SegmentColumnMeta> Metadata, bool UsedFooter);

public static class SegmentReader
{
    private const uint Magic = 0x4D545344;
    private const uint MetadataMagic = 0x4D455441;
    private const uint MetadataFooterMagic = 0x4D455446;
    private const int MetadataFooterSize = 16;

    // Segment files are immutable (atomic .tmp -> .seg rename), so a successful CRC check only
    // needs to happen once per (path, length, mtime); previously every query re-verified the
    // whole file for segments below the streaming threshold.
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, (long Length, DateTime LastWriteUtc)> s_crcVerified = new(StringComparer.Ordinal);
    private const int MaxCrcVerifiedEntries = 4096;

    // ponytail: segments that failed structural verification (magic/size/CRC) are quarantined for
    // the process lifetime so queries stop re-reading them on every pass; they surface in engine
    // stats and the validate CLI instead of silently re-tainting results.
    private static readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> s_quarantined = new(StringComparer.Ordinal);
    private const int MaxQuarantinedEntries = 1024;

    // Generous ceiling for a single length-prefixed string (measurement/tags/field) in a segment:
    // legitimate values are tiny, anything larger means the length prefix is corrupt.
    private const int MaxSegmentStringBytes = 16 * 1024 * 1024;

    /// <summary>
    /// Quarantine a segment only when the failure is positive evidence of structural corruption:
    /// <see cref="InvalidDataException"/> (bad magic/size/CRC/metadata/length prefix) or
    /// <see cref="EndOfStreamException"/> (truncated payload). Any other
    /// <see cref="IOException"/> (Windows sharing violation, transient disk error) leaves a healthy
    /// file out of quarantine so a later read retries it — quarantining those would silently drop
    /// data from every subsequent query.
    /// </summary>
    private static void QuarantineIfStructural(string path, Exception ex)
    {
        if (ex is InvalidDataException or EndOfStreamException)
            s_quarantined.TryAdd(path, 0);
    }

    public static bool IsQuarantined(string path) => s_quarantined.ContainsKey(path);
    public static IReadOnlyCollection<string> Quarantined => s_quarantined.Keys.ToArray();
    public static void ClearQuarantined(string path) => s_quarantined.TryRemove(path, out _);
    public static void ClearQuarantinedByPrefix(string prefix)
    {
        foreach (var key in s_quarantined.Keys)
            if (key.StartsWith(prefix, StringComparison.Ordinal))
                s_quarantined.TryRemove(key, out _);
    }

    // Decoded column block cache. Repeated dashboard-style queries used to re-run Brotli
    // decompression + delta/Gorilla decoding for the same columns on every single query; segment
    // files are immutable, so decoded blocks can be shared safely. Bounded by a byte budget with
    // LRU eviction.
    private const long MaxDecodedBlockCacheBytes = 128L * 1024 * 1024;
    // Bounded striped locks coordinate cold misses without retaining one
    // lock object per historical file/block. Different files and columns
    // remain independent; identical concurrent requests decode once.
    private static readonly object[] s_columnDecodeLocks = Enumerable.Range(0, 256).Select(_ => new object()).ToArray();
    private static readonly object[] s_crcReadLocks = Enumerable.Range(0, 64).Select(_ => new object()).ToArray();

    private static object ColumnDecodeLock(string path, long length, int ordinal) =>
        s_columnDecodeLocks[(uint)HashCode.Combine(StringComparer.Ordinal.GetHashCode(path), length, ordinal) % (uint)s_columnDecodeLocks.Length];

    private static readonly object s_blockCacheLock = new();
    private static readonly Dictionary<(string Path, long Length, int Ordinal), LinkedListNode<CachedColumn>> s_blockCache = [];
    private static readonly LinkedList<CachedColumn> s_blockLru = new();
    private static long s_blockCacheBytes;

    private sealed class CachedColumn((string Path, long Length, int Ordinal) key, List<long> timestamps, List<FieldValue>? values, long bytes)
    {
        public readonly (string Path, long Length, int Ordinal) Key = key;
        public readonly List<long> Timestamps = timestamps;
        public List<FieldValue>? Values = values;
        public long Bytes = bytes;
    }

    private static long EstimateColumnBytes(int pointCount, bool hasValues) =>
        256 + pointCount * 8L + (hasValues ? pointCount * 32L : 0);

    private static (List<long>? Timestamps, List<FieldValue>? Values) GetCachedColumn(string path, long length, int ordinal)
    {
        lock (s_blockCacheLock)
        {
            if (!s_blockCache.TryGetValue((path, length, ordinal), out var node))
                return (null, null);
            s_blockLru.Remove(node);
            s_blockLru.AddFirst(node);
            return (node.Value.Timestamps, node.Value.Values);
        }
    }

    private static void CacheColumn(string path, long length, int ordinal, List<long> timestamps, List<FieldValue>? values)
    {
        var key = (path, length, ordinal);
        lock (s_blockCacheLock)
        {
            if (s_blockCache.TryGetValue(key, out var existing))
            {
                // Upgrade a timestamps-only entry with decoded values.
                if (existing.Value.Values == null && values != null)
                {
                    existing.Value.Values = values;
                    var newBytes = EstimateColumnBytes(timestamps.Count, hasValues: true);
                    s_blockCacheBytes += newBytes - existing.Value.Bytes;
                    existing.Value.Bytes = newBytes;
                }
                s_blockLru.Remove(existing);
                s_blockLru.AddFirst(existing);
            }
            else
            {
                var bytes = EstimateColumnBytes(timestamps.Count, values != null);
                var node = new LinkedListNode<CachedColumn>(new CachedColumn(key, timestamps, values, bytes));
                s_blockCache[key] = node;
                s_blockLru.AddFirst(node);
                s_blockCacheBytes += bytes;
            }

            while (s_blockCacheBytes > MaxDecodedBlockCacheBytes && s_blockLru.Last != null)
            {
                var last = s_blockLru.Last;
                s_blockLru.RemoveLast();
                s_blockCache.Remove(last.Value.Key);
                s_blockCacheBytes -= last.Value.Bytes;
            }
        }
    }

    /// <summary>
    /// Segments larger than this are read through a buffered <see cref="FileStream"/> instead of being
    /// slurped into one big <c>byte[]</c>. Compacted L2 segments can reach hundreds of megabytes, and
    /// with up to 8 segments read in parallel the old full-file buffering alone could pin multiple GB
    /// of memory per query. Streaming lets skipped column payloads never enter memory at all.
    /// </summary>
    private const long StreamingReadThresholdBytes = 8L * 1024 * 1024;

    /// <summary>
    /// Buffer size used for the streaming segment reads.
    /// </summary>
    private const int StreamingBufferBytes = 128 * 1024;

    private const long OffsetCacheBudget = 32L * 1024 * 1024;
    // Fine-grained historical blocks increase footer/offset cardinality. Keep
    // the process-wide 32 MiB cap, but allow one active large index to use more
    // of it rather than degrading every selective read to a full-file scan.
    private const long OffsetEntryBudget = 12L * 1024 * 1024;
    private static readonly object s_offsetLock = new();
    private static readonly Dictionary<string, OffsetIndex> s_offsets = new(StringComparer.Ordinal);
    private static long s_offsetBytes;
    // Query offsets do not need offline-repack metadata, codec IDs, stats or
    // separately allocated block objects. Intern names within each immutable
    // file and index by ordinal so series lists don't duplicate block records.
    private readonly record struct QueryOffset(int Ordinal, long PayloadOffset,
        string Measurement, string TagsCanonical, string Field, FieldKind Kind,
        long MinTime, long MaxTime, int PointCount);

    private static readonly object[] s_offsetBuildLocks =
        Enumerable.Range(0, 32).Select(_ => new object()).ToArray();

    private struct SeriesOffsets
    {
        public int First;
        public int ConsecutiveCount;
        public List<int>? Extra;

        public readonly IEnumerable<int> Ordinals()
        {
            for (var i = 0; i < ConsecutiveCount; i++) yield return First + i;
            if (Extra != null)
                foreach (var ordinal in Extra) yield return ordinal;
        }
    }

    private sealed record OffsetIndex(long Length, DateTime Modified, long Bytes, List<QueryOffset>? Blocks,
        Dictionary<(string Measurement, string Tags), SeriesOffsets>? BySeries)
    {
        public IEnumerable<QueryOffset> Select(string? measurement, HashSet<string>? tags)
        {
            if (measurement == null || tags == null || BySeries == null || tags.Count > 32)
                return Blocks!;
            if (tags.Count == 1)
                return BySeries.TryGetValue((measurement, tags.First()), out var entries)
                    ? entries.Ordinals().Select(i => Blocks![i]) : [];
            // Preserve physical order across series, including duplicate and
            // overlap fallback semantics.
            return tags.SelectMany(t => BySeries.TryGetValue((measurement, t), out var entries) ? entries.Ordinals() : [])
                .OrderBy(i => i).Select(i => Blocks![i]);
        }
    }

    private static bool IsOffsetCandidate(string path)
    {
        var name = Path.GetFileName(path);
        return name.StartsWith("l1-", StringComparison.OrdinalIgnoreCase)
            || name.StartsWith("l2-", StringComparison.OrdinalIgnoreCase);
    }

    private static bool TryFindOffsetIndex(string path, FileInfo info, out OffsetIndex? index)
    {
        lock (s_offsetLock)
            if (s_offsets.TryGetValue(path, out var existing)
                && existing.Length == info.Length && existing.Modified == info.LastWriteTimeUtc)
            {
                index = existing.Blocks == null ? null : existing;
                return true;
            }
        index = null;
        return false;
    }

    private static OffsetIndex? TryGetCachedOffsetIndex(string path)
    {
        if (!IsOffsetCandidate(path)) return null;
        var info = new FileInfo(path);
        return TryFindOffsetIndex(path, info, out var index) ? index : null;
    }

    private static OffsetIndex? TryGetOffsetIndex(string path)
    {
        // L1 and L2 files are immutable. Leave legacy/L0/small files on the
        // original sequential route rather than retaining indexes for hot flushes.
        if (!IsOffsetCandidate(path)) return null;
        var info = new FileInfo(path);
        if (info.Length < 2L * 1024 * 1024) return null;
        if (TryFindOffsetIndex(path, info, out var existing)) return existing;

        // Single-flight per stripe: several readers starting on one large file
        // must not all scan/allocate the same offset index.
        var gate = s_offsetBuildLocks[(uint)StringComparer.Ordinal.GetHashCode(path) % (uint)s_offsetBuildLocks.Length];
        lock (gate)
        {
            info.Refresh();
            if (TryFindOffsetIndex(path, info, out existing)) return existing;

            using var buildTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.OffsetIndexBuild);
            var (blocks, bySeries, bytes) = BuildCompactQueryOffsets(path, info);

            var next = new OffsetIndex(info.Length, info.LastWriteTimeUtc,
                blocks == null ? 128 : bytes, blocks, bySeries);
            lock (s_offsetLock)
            {
                if (s_offsets.Remove(path, out var old)) s_offsetBytes -= old.Bytes;
                while (s_offsetBytes + next.Bytes > OffsetCacheBudget || s_offsets.Count >= 256)
                {
                    var evicted = s_offsets.First();
                    s_offsets.Remove(evicted.Key);
                    s_offsetBytes -= evicted.Value.Bytes;
                }
                s_offsets[path] = next;
                s_offsetBytes += next.Bytes;
            }
            return next.Blocks == null ? null : next;
        }
    }

    private static (List<QueryOffset>? Blocks, Dictionary<(string Measurement, string Tags), SeriesOffsets>? BySeries, long Bytes)
        BuildCompactQueryOffsets(string path, FileInfo info)
    {
        // Build directly from the headers: the offline repacker also needs
        // per-block stats, full metadata objects and byte lengths, but the
        // query selector does not. Avoid allocating them on the cold path.
        using var file = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete,
            StreamingBufferBytes, FileOptions.SequentialScan);
        using var reader = new BinaryReader(file, Encoding.UTF8);
        var length = file.Length;
        if (length < 37) return (null, null, 128);
        if (reader.ReadUInt32() != Magic) throw new InvalidDataException("invalid segment magic");
        if (reader.ReadByte() != 4) return (null, null, 128);
        var count = reader.ReadInt32();
        file.Position = length - 20;
        var bodyEnd = reader.ReadInt64();
        var footerBytes = reader.ReadInt32();
        if (reader.ReadUInt32() != MetadataFooterMagic) return (null, null, 128);
        if (count <= 0 || bodyEnd < 9 || footerBytes < 8 || bodyEnd != length - 20 - footerBytes)
            throw new InvalidDataException("invalid segment footer");
        VerifyLargeSegmentCrc(path, info, length);

        var blocks = new List<QueryOffset>();
        var bySeries = new Dictionary<(string Measurement, string Tags), SeriesOffsets>();
        var names = new Dictionary<string, string>(StringComparer.Ordinal);
        long bytes = 128;
        file.Position = 9;
        for (var ordinal = 0; ordinal < count; ordinal++)
        {
            var measurement = ReadOffsetName(reader, file, bodyEnd, names, ref bytes);
            var tags = ReadOffsetName(reader, file, bodyEnd, names, ref bytes);
            var field = ReadOffsetName(reader, file, bodyEnd, names, ref bytes);
            var kind = (FieldKind)reader.ReadByte();
            var min = reader.ReadInt64();
            var max = reader.ReadInt64();
            var points = reader.ReadInt32();
            var payloadOffset = file.Position;
            _ = ReadCodecInfo(4, reader);
            var tl = reader.ReadInt32();
            if (tl < 0 || tl > bodyEnd - file.Position) throw new InvalidDataException("invalid timestamp payload");
            SkipBytes(file, tl);
            var vl = reader.ReadInt32();
            if (vl < 0 || vl > bodyEnd - file.Position) throw new InvalidDataException("invalid value payload");
            SkipBytes(file, vl);
            if (bodyEnd - file.Position < 28 || points <= 0 || min > max || !Enum.IsDefined(kind))
                throw new InvalidDataException("invalid block");
            SkipBytes(file, 28); // stats are decoded only for selected columns

            var key = (measurement, tags);
            ref var group = ref CollectionsMarshal.GetValueRefOrAddDefault(bySeries, key, out var exists);
            if (!exists)
            {
                bytes += 96; // dictionary key/value and spare capacity
                group.First = blocks.Count;
                group.ConsecutiveCount = 1;
            }
            else if (group.Extra == null && blocks.Count == group.First + group.ConsecutiveCount)
                group.ConsecutiveCount++;
            else
            {
                // Most compacted series occupy one contiguous run, including
                // a singleton. Preserve arbitrary physical ordering without
                // allocating a List for every series.
                if (group.Extra == null) { bytes += 64; group.Extra = []; }
                group.Extra.Add(blocks.Count);
            }
            // Conservative allowance for spare List capacity, QueryOffset
            // value records and any extra ordinal.
            bytes += 160;
            if (bytes > OffsetEntryBudget) return (null, null, 128);
            blocks.Add(new QueryOffset(ordinal, payloadOffset, measurement, tags, field, kind, min, max, points));
        }
        if (file.Position != bodyEnd) throw new InvalidDataException("invalid segment column count");
        return (blocks, bySeries, bytes);
    }

    private static string ReadOffsetName(BinaryReader reader, Stream file, long bodyEnd,
        Dictionary<string, string> names, ref long budgetBytes)
    {
        var length = reader.ReadInt32();
        if (length < 0 || length > MaxSegmentStringBytes || length > bodyEnd - file.Position)
            throw new InvalidDataException("invalid segment string length");
        // Repeated series, measurement and field names don't allocate a byte
        // array or string on the normal short-name path.
        if (length <= 256)
        {
            Span<byte> encoded = stackalloc byte[256];
            file.ReadExactly(encoded[..length]);
            Span<char> decoded = stackalloc char[256];
            var text = decoded[..Encoding.UTF8.GetChars(encoded[..length], decoded)];
            var lookup = names.GetAlternateLookup<ReadOnlySpan<char>>();
            if (lookup.TryGetValue(text, out var existing)) return existing;
            var value = new string(text);
            budgetBytes += 64L + 2L * value.Length;
            names.Add(value, value);
            return value;
        }
        var buffer = reader.ReadBytes(length);
        if (buffer.Length != length) throw new EndOfStreamException("truncated segment string");
        var name = Encoding.UTF8.GetString(buffer);
        if (names.TryGetValue(name, out var canonical)) return canonical;
        budgetBytes += 64L + 2L * name.Length;
        names.Add(name, name);
        return name;
    }

    private static List<SegmentColumn>? ReadIndexedColumns(string path, HashSet<string>? fields,
        string? measurement, long? min, long? max, HashSet<string>? tags)
    {
        if (min == null && max == null && tags == null) return null;
        // L1 is eligible only for selectively addressed series. A broad sequential scan
        // benefits more from larger buffers than one random seek per column.
        if (Path.GetFileName(path).StartsWith("l1-", StringComparison.OrdinalIgnoreCase) &&
            (measurement == null || tags == null || tags.Count > 32)) return null;
        try
        {
            var index = TryGetOffsetIndex(path);
            if (index?.Blocks == null) return null;
            var narrow = measurement != null && tags is { Count: > 0 and <= 32 };
            var matching = index.Select(measurement, tags).Where(m =>
                ShouldReadColumn(fields, measurement, min, max, tags, m.Measurement, m.TagsCanonical,
                    m.Field, m.MinTime, m.MaxTime));
            if (!narrow)
            {
                // The compact index can fit files that formerly fell back.
                // Don't turn a dense broad scan into random I/O.
                var limit = Math.Min(index.Blocks.Count / 3, 16 * 1024);
                var sparse = matching.Take(limit + 1).ToList();
                if (sparse.Count > limit) return null;
                matching = sparse;
            }
            var result = new List<SegmentColumn>();
            using var file = new FileStream(path, FileMode.Open, FileAccess.Read,
                FileShare.ReadWrite | FileShare.Delete, narrow ? 16 * 1024 : StreamingBufferBytes,
                narrow ? FileOptions.RandomAccess : FileOptions.SequentialScan);
            using var reader = new BinaryReader(file, Encoding.UTF8);
            foreach (var block in matching)
            {
                var m = block;
                file.Position = block.PayloadOffset;
                ReadPhaseProfile.Record(ReadPhaseProfile.Phase.OffsetIndexBlock);
                result.Add(ReadColumnBody(reader, file, 4, path, index.Length, block.Ordinal,
                    m.Measurement, m.TagsCanonical, m.Field, m.Kind, m.MinTime, m.MaxTime, m.PointCount));
            }
            return result;
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException)
        {
            QuarantineIfStructural(path, ex);
            throw;
        }
    }

    public static List<SegmentColumn> ReadSegment(string path)
    {
        return ReadSegment(path, null);
    }

    /// <summary>
    /// Read a segment, optionally filtering to specific fields (projection pushdown).
    /// When requestedFields is non-null, only matching columns are decompressed.
    /// </summary>
    public static List<SegmentColumn> ReadSegment(string path, HashSet<string>? requestedFields)
    {
        return ReadSegment(path, requestedFields, null, null, null, null);
    }

    public static List<SegmentColumn> ReadSegment(
        string path,
        HashSet<string>? requestedFields,
        string? measurement,
        long? minTimeNs,
        long? maxTimeNs,
        HashSet<string>? allowedTagsCanonical)
    {
        var indexed = ReadIndexedColumns(path, requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical);
        if (indexed != null) return indexed;
        return EnumerateSegmentColumnsSequential(path, requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical).ToList();
    }

    // Broad projected time windows consume one decoded block at a time. Keep
    // selective reads on the indexed random-access route.
    internal static IEnumerable<SegmentColumn> EnumerateSegmentColumnsSequential(string path,
        HashSet<string>? requestedFields, string? measurement, long? minTimeNs, long? maxTimeNs,
        HashSet<string>? allowedTagsCanonical, ProjectedDecodeMemo? memo = null)
    {
        using var ms = OpenSegmentForSequentialRead(path, out var dataLength, out var fileLength);
        using var br = new BinaryReader(ms, Encoding.UTF8);
        if (br.ReadUInt32() != Magic) throw new InvalidDataException("invalid segment magic");

        var (version, count) = ReadVersionAndCount(br, ms);

        for (int i = 0; i < count; i++)
        {
            // The metadata block follows the columns, so never decode past the column area.
            if (ms.Position >= dataLength) break;

            var m = ReadString(br); var tags = ReadString(br); var f = ReadString(br);
            var k = (FieldKind)br.ReadByte();
            var min = br.ReadInt64(); var max = br.ReadInt64();
            var pointCount = br.ReadInt32();

            // Projection and predicate pushdown: skip reading compressed data for irrelevant columns.
            if (!ShouldReadColumn(requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical, m, tags, f, min, max))
            {
                SkipColumnPayload(version, br, ms);
                continue;
            }

            yield return ReadColumnBody(br, ms, version, path, fileLength, i, m, tags, f, k, min, max, pointCount, memo);
        }
    }

    /// <summary>
    /// Read only the columns for which <paramref name="columnSelector"/> returns true, skipping all
    /// other payloads in a single sequential pass. Used by compaction to decode exactly one output
    /// batch's worth of columns per pass instead of materializing whole segments.
    /// </summary>
    public static List<SegmentColumn> ReadSegmentSelected(string path, Func<string, string, string, bool> columnSelector)
    {
        var result = new List<SegmentColumn>();
        using var ms = OpenSegmentForSequentialRead(path, out var dataLength, out var fileLength);
        using var br = new BinaryReader(ms, Encoding.UTF8);
        if (br.ReadUInt32() != Magic) throw new InvalidDataException("invalid segment magic");

        var (version, count) = ReadVersionAndCount(br, ms);

        for (int i = 0; i < count; i++)
        {
            if (ms.Position >= dataLength) break;

            var m = ReadString(br); var tags = ReadString(br); var f = ReadString(br);
            var k = (FieldKind)br.ReadByte();
            var min = br.ReadInt64(); var max = br.ReadInt64();
            var pointCount = br.ReadInt32();

            if (!columnSelector(m, tags, f))
            {
                SkipColumnPayload(version, br, ms);
                continue;
            }

            result.Add(ReadColumnBody(br, ms, version, path, fileLength, i, m, tags, f, k, min, max, pointCount));
        }
        return result;
    }

    internal sealed record OfflineBlock(string Path, int Ordinal, long Offset, long PayloadOffset, int Length,
        SegmentColumnMeta Meta, bool StringPayload);

    // One sequential metadata pass and a bounded CRC pass. Never load the entire input file.
    internal static IEnumerable<OfflineBlock> ScanOfflineBlocks(string path)
    {
        var info = new FileInfo(path);
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete,
            StreamingBufferBytes, FileOptions.SequentialScan);
        var length = stream.Length;
        if (length < 37) throw new InvalidDataException($"short segment: {path}");
        VerifyLargeSegmentCrc(path, info, length);
        using var br = new BinaryReader(stream, Encoding.UTF8);
        if (br.ReadUInt32() != Magic || br.ReadByte() != 4)
            throw new InvalidDataException($"offline repack requires v4 segment files: {path}");
        var count = br.ReadInt32();
        stream.Position = length - 20;
        var bodyEnd = br.ReadInt64();
        var footerBytes = br.ReadInt32();
        if (br.ReadUInt32() != MetadataFooterMagic || count <= 0 || bodyEnd < 9 ||
            footerBytes < 8 || bodyEnd != length - 20 - footerBytes)
            throw new InvalidDataException($"invalid segment footer: {path}");
        stream.Position = 9;
        for (var i = 0; i < count; i++)
        {
            var offset = stream.Position;
            var m = ReadString(br);
            var tags = ReadString(br);
            var f = ReadString(br);
            var kind = (FieldKind)br.ReadByte();
            var min = br.ReadInt64();
            var max = br.ReadInt64();
            var points = br.ReadInt32();
            var payloadOffset = stream.Position;
            var codecs = ReadCodecInfo(4, br);
            var tl = br.ReadInt32();
            if (tl < 0 || tl > bodyEnd - stream.Position) throw new InvalidDataException($"invalid timestamp payload: {path}");
            SkipBytes(stream, tl);
            var vl = br.ReadInt32();
            if (vl < 0 || vl > bodyEnd - stream.Position) throw new InvalidDataException($"invalid value payload: {path}");
            SkipBytes(stream, vl);
            var stats = new BlockStats(br.ReadDouble(), br.ReadDouble(), br.ReadDouble(), br.ReadInt32());
            if (stream.Position > bodyEnd || points <= 0 || min > max || !Enum.IsDefined(kind))
                throw new InvalidDataException($"invalid block in {path}");
            yield return new OfflineBlock(path, i, offset, payloadOffset, checked((int)(stream.Position - offset)),
                new SegmentColumnMeta(m, tags, f, kind, min, max, points, stats,
                    codecs.TimestampCodec, codecs.ValueCodec, codecs.TimestampCompression, codecs.ValueCompression),
                kind == FieldKind.String);
        }
        if (stream.Position != bodyEnd) throw new InvalidDataException($"invalid segment column count: {path}");
    }

    internal static SegmentColumn DecodeOfflineBlock(OfflineBlock block, byte[] bytes)
    {
        using var stream = new MemoryStream(bytes, writable: false);
        using var br = new BinaryReader(stream, Encoding.UTF8);
        var m = ReadString(br); var tags = ReadString(br); var f = ReadString(br);
        var kind = (FieldKind)br.ReadByte();
        var min = br.ReadInt64(); var max = br.ReadInt64(); var points = br.ReadInt32();
        var codecs = ReadCodecInfo(4, br);
        byte[] Payload()
        {
            var length = br.ReadInt32();
            if (length < 0 || length > stream.Length - stream.Position)
                throw new InvalidDataException($"invalid encoded payload: {block.Path}");
            return br.ReadBytes(length);
        }
        var tb = Payload();
        var vb = Payload();
        if (points <= 0 || points != block.Meta.PointCount)
            throw new InvalidDataException($"invalid decoded block point count: {block.Path}");
        var ts = CompressionCodec.DecodeTimestamps(codecs.TimestampCodec, codecs.TimestampCompression, tb, points);
        var vs = CompressionCodec.DecodeValues(kind, codecs.ValueCodec, codecs.ValueCompression, vb, points);
        if (ts.Count != points || vs.Count != points || ts[0] != min || ts[^1] != max)
            throw new InvalidDataException($"invalid decoded block: {block.Path}");
        return new SegmentColumn(m, tags, f, kind, min, max, ts, vs);
    }

    // The file reader remains sequential. Batches contain only selected
    // numerical payloads and enough decoded-byte allowance to keep scratch
    // memory bounded. A process-wide lease prevents simultaneous broad
    // queries from each spawning a full set of decoding workers.
    private static int s_parallelColumnReader;
    private const int ParallelColumnBatch = 64;

    internal static IEnumerable<SegmentColumn> EnumerateProjectedColumns(string path,
        HashSet<string>? requestedFields, string measurement, long? minTimeNs, long? maxTimeNs,
        HashSet<string>? allowedTagsCanonical, int workers, long scratchBudget, CancellationToken cancellationToken)
    {
        // Dedicate at most a quarter of the existing temporary allowance
        // to exact payload reuse. Small/selective calls need no memo.
        var memoBudget = scratchBudget >= 256 * 1024 ? Math.Min(2L << 20, scratchBudget / 4) : 0;
        var memo = memoBudget > 0 ? new ProjectedDecodeMemo(memoBudget) : null;
        scratchBudget -= memoBudget;
        workers = Math.Min(workers, Environment.ProcessorCount);
        // The selective read path lazily warms an offset index. For broad
        // historical windows reuse it only when most of the physical blocks
        // can be skipped. No eager index scan on a cold broad query.
        if (workers <= 1 && (minTimeNs.HasValue || maxTimeNs.HasValue)
            && TryGetCachedOffsetIndex(path) is { Blocks: { } blocks } index)
        {
            var selected = new List<QueryOffset>();
            foreach (var block in index.Select(measurement, allowedTagsCanonical))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!ShouldReadColumn(requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical,
                    block.Measurement, block.TagsCanonical, block.Field, block.MinTime, block.MaxTime)) continue;
                // Bound the additional scratch and keep a sequential scan for
                // dense selections, avoiding thousands of unnecessary seeks.
                if (selected.Count >= blocks.Count / 3 || (selected.Count + 1L) * 128 > scratchBudget)
                {
                    selected.Clear();
                    break;
                }
                selected.Add(block);
            }
            if (selected.Count > 0)
            {
                FileStream opened;
                using (ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.OpenSegment))
                    opened = new FileStream(path, FileMode.Open, FileAccess.Read,
                        FileShare.ReadWrite | FileShare.Delete, StreamingBufferBytes, FileOptions.SequentialScan);
                using var file = opened;
                using var reader = new BinaryReader(file, Encoding.UTF8);
                foreach (var block in selected)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    file.Position = block.PayloadOffset;
                    ReadPhaseProfile.Record(ReadPhaseProfile.Phase.OffsetIndexBlock);
                    yield return ReadColumnBody(reader, file, 4, path, index.Length, block.Ordinal,
                        block.Measurement, block.TagsCanonical, block.Field, block.Kind, block.MinTime, block.MaxTime,
                        block.PointCount, memo);
                }
                yield break;
            }
        }
        if (workers <= 1 || scratchBudget < 256 * 1024 ||
            Interlocked.CompareExchange(ref s_parallelColumnReader, 1, 0) != 0)
        {
            foreach (var column in EnumerateSegmentColumnsSequential(path, requestedFields, measurement,
                         minTimeNs, maxTimeNs, allowedTagsCanonical, memo))
            {
                cancellationToken.ThrowIfCancellationRequested();
                yield return column;
            }
            yield break;
        }
        try
        {
            using var stream = OpenSegmentForSequentialRead(path, out var dataLength, out var fileLength);
            using var reader = new BinaryReader(stream, Encoding.UTF8);
            if (reader.ReadUInt32() != Magic) throw new InvalidDataException("invalid segment magic");
            var (version, count) = ReadVersionAndCount(reader, stream);
            var batch = new List<PendingColumn>(ParallelColumnBatch);
            long batchBytes = 0;
            for (var ordinal = 0; ordinal < count && stream.Position < dataLength; ordinal++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var m = ReadString(reader); var tags = ReadString(reader); var field = ReadString(reader);
                var kind = (FieldKind)reader.ReadByte();
                var min = reader.ReadInt64(); var max = reader.ReadInt64();
                var points = reader.ReadInt32();
                if (!ShouldReadColumn(requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical,
                        m, tags, field, min, max))
                {
                    SkipColumnPayload(version, reader, stream);
                    continue;
                }

                // Conservative estimate includes both compressed/expanded
                // numeric payload and decoded lists. The caller separately
                // limits all rows retained for the query.
                var estimated = 96L * Math.Max(0, points) + 256;
                var serial = version != 4 || kind == FieldKind.String || points <= 0 || estimated > scratchBudget;
                if (batch.Count > 0 && (serial || batch.Count >= ParallelColumnBatch ||
                    batchBytes + estimated > scratchBudget))
                {
                    foreach (var column in DecodeColumnBatch(path, batch, workers, cancellationToken, memo))
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        yield return column;
                    }
                    batch.Clear();
                    batchBytes = 0;
                }

                var pending = ReadPendingColumn(reader, stream, version, path, fileLength, ordinal,
                    m, tags, field, kind, min, max, points);
                // Warm cached blocks should not incur dispatch/queue overhead.
                if (serial || (batch.Count == 0 && pending.IsCached))
                {
                    yield return DecodeColumn(pending, memo);
                    continue;
                }
                batch.Add(pending);
                batchBytes += estimated;
            }
            if (batch.Count != 0)
                foreach (var column in DecodeColumnBatch(path, batch, workers, cancellationToken, memo))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return column;
                }
        }
        finally { Volatile.Write(ref s_parallelColumnReader, 0); }
    }

    private static SegmentColumn[] DecodeColumnBatch(string path, List<PendingColumn> batch,
        int workers, CancellationToken cancellationToken, ProjectedDecodeMemo? memo)
    {
        var result = new SegmentColumn[batch.Count];
        try
        {
            var misses = 0;
            foreach (var pending in batch)
                if (!pending.IsCached) misses++;
            if (misses >= 8)
            {
                Parallel.For(0, batch.Count, new ParallelOptions
                {
                    MaxDegreeOfParallelism = workers, CancellationToken = cancellationToken
                }, i => result[i] = DecodeColumn(batch[i], memo));
            }
            else
            {
                for (var i = 0; i < batch.Count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    result[i] = DecodeColumn(batch[i], memo);
                }
            }
            return result;
        }
        catch (AggregateException ex)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var causes = ex.Flatten().InnerExceptions;
            if (causes.Any(e => e is InvalidDataException or EndOfStreamException))
            {
                var invalid = new InvalidDataException("invalid parallel column payload", ex);
                QuarantineIfStructural(path, invalid);
                throw invalid;
            }
            throw;
        }
        catch (Exception ex) when (ex is InvalidDataException or IOException)
        {
            QuarantineIfStructural(path, ex);
            throw;
        }
    }

    private readonly record struct PendingColumn(
        byte Version, string Path, long FileLength, int Ordinal, string Measurement, string Tags,
        string Field, FieldKind Kind, long MinTime, long MaxTime, int PointCount,
        TimestampCodecKind TimestampCodec, BlockCompressionKind TimestampCompression,
        ValueCodecKind ValueCodec, BlockCompressionKind ValueCompression, BlockStats? Stats,
        List<long>? CachedTimestamps, List<FieldValue>? CachedValues, byte[]? TimestampPayload, byte[]? ValuePayload)
    {
        internal bool IsCached => TimestampPayload == null && ValuePayload == null;
    }

    /// <summary>Shared read and decode used by both sequential and batched queries.</summary>
    private static SegmentColumn ReadColumnBody(
        BinaryReader br, Stream ms, byte version, string path, long fileLength, int ordinal,
        string m, string tags, string f, FieldKind k, long min, long max, int pointCount, ProjectedDecodeMemo? memo = null) =>
        DecodeColumn(ReadPendingColumn(br, ms, version, path, fileLength, ordinal, m, tags, f, k, min, max, pointCount), memo);

    private static PendingColumn ReadPendingColumn(
        BinaryReader br, Stream ms, byte version, string path, long fileLength, int ordinal,
        string m, string tags, string f, FieldKind k, long min, long max, int pointCount)
    {
        using var phaseTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.Payload);
        if (version == 4 && pointCount <= 0) throw new InvalidDataException("invalid column point count");
        var codecs = ReadCodecInfo(version, br);
        var (cachedTimestamps, cachedValues) = GetCachedColumn(path, fileLength, ordinal);

        static byte[]? ReadPayload(BinaryReader br, Stream ms, long dataEnd, bool cached)
        {
            var length = br.ReadInt32();
            if (length < 0 || length > dataEnd - ms.Position)
                throw new InvalidDataException("invalid column payload length");
            if (cached)
            {
                SkipBytes(ms, length);
                return null;
            }
            var bytes = br.ReadBytes(length);
            if (bytes.Length != length) throw new EndOfStreamException("truncated column payload");
            return bytes;
        }

        var tb = ReadPayload(br, ms, fileLength - 4, cachedTimestamps != null);
        var vb = ReadPayload(br, ms, fileLength - 4, cachedValues != null);
        BlockStats? stats = null;
        if (version >= 2) { stats = new BlockStats(br.ReadDouble(), br.ReadDouble(), br.ReadDouble(), br.ReadInt32()); }

        return new PendingColumn(version, path, fileLength, ordinal, m, tags, f, k, min, max, pointCount,
            codecs.TimestampCodec, codecs.TimestampCompression, codecs.ValueCodec, codecs.ValueCompression,
            stats, cachedTimestamps, cachedValues, tb, vb);
    }

    private static SegmentColumn DecodeColumn(in PendingColumn column, ProjectedDecodeMemo? memo = null)
    {
        using var phaseTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.Decode);
        if (column.IsCached)
            return Finish(column, column.CachedTimestamps!, column.CachedValues!);

        lock (ColumnDecodeLock(column.Path, column.FileLength, column.Ordinal))
        {
            // Another query may have decoded this immutable block after the
            // sequential reader queued its compressed payload. Reuse that
            // decoded result instead of repeating CPU work and allocations.
            var (cachedTimestamps, cachedValues) = GetCachedColumn(column.Path, column.FileLength, column.Ordinal);
            var timestamps = cachedTimestamps ?? column.CachedTimestamps ?? (column.Version == 4
                ? (memo?.Timestamps(column.TimestampCodec, column.TimestampCompression, column.TimestampPayload!, column.PointCount)
                    ?? CompressionCodec.DecodeTimestamps(column.TimestampCodec, column.TimestampCompression, column.TimestampPayload!, column.PointCount))
                : CompressionCodec.DecodeTimestamps(column.TimestampCodec, column.TimestampCompression, column.TimestampPayload!));
            var values = cachedValues ?? column.CachedValues ?? (column.Version == 4
                ? (memo?.Values(column.Kind, column.ValueCodec, column.ValueCompression, column.ValuePayload!, column.PointCount)
                    ?? CompressionCodec.DecodeValues(column.Kind, column.ValueCodec, column.ValueCompression, column.ValuePayload!, column.PointCount))
                : CompressionCodec.DecodeValues(column.Kind, column.ValueCodec, column.ValueCompression, column.ValuePayload!));
            var result = Finish(column, timestamps, values);
            if (cachedTimestamps == null || cachedValues == null)
                CacheColumn(column.Path, column.FileLength, column.Ordinal, timestamps, values);
            return result;
        }

        static SegmentColumn Finish(in PendingColumn column, List<long> timestamps, List<FieldValue> values)
        {
            if (column.Version == 4 && (timestamps.Count != column.PointCount || values.Count != column.PointCount))
                throw new InvalidDataException("column point count mismatch");
            return new SegmentColumn(column.Measurement, column.Tags, column.Field, column.Kind, column.MinTime, column.MaxTime,
                timestamps, values, column.Stats, column.TimestampCodec, column.ValueCodec,
                column.TimestampCompression, column.ValueCompression);
        }
    }

    /// <summary>
    /// Read only timestamp columns from a segment, skipping the expensive value block decoding.
    /// This is used by the fast count path where field values are not needed.
    /// </summary>
    public static List<SegmentTimestampColumn> ReadSegmentTimestampsOnly(
        string path, HashSet<string>? requestedFields, string? measurement, long? minTimeNs,
        long? maxTimeNs, HashSet<string>? allowedTagsCanonical) =>
        EnumerateTimestampColumns(path, requestedFields, measurement, minTimeNs, maxTimeNs,
            allowedTagsCanonical, null, CancellationToken.None).Select(x => x.Column).ToList();

    // Count fallback consumes one decoded block at a time. Optional physical
    // ordinals let it process bounded batches of overlapping series while
    // retaining the existing narrow indexed path and CRC verification.
    internal static IEnumerable<(int Ordinal, SegmentTimestampColumn Column)> EnumerateTimestampColumns(
        string path, HashSet<string>? requestedFields, string? measurement, long? minTimeNs,
        long? maxTimeNs, HashSet<string>? allowedTagsCanonical, HashSet<int>? selectedOrdinals,
        CancellationToken cancellationToken)
    {
        if (selectedOrdinals is { Count: 0 }) yield break;
        var narrow = measurement != null && allowedTagsCanonical is { Count: > 0 and <= 32 };
        // Use the compact index for narrow reads or a bounded sparse ordinal
        // batch. Broad/dense timestamp scans remain sequential.
        OffsetIndex? index = null;
        if (narrow || selectedOrdinals is { Count: <= 4096 })
        {
            try { index = TryGetOffsetIndex(path); }
            catch (Exception ex) when (ex is IOException or InvalidDataException)
            {
                QuarantineIfStructural(path, ex);
                throw;
            }
        }
        if (index?.Blocks != null)
        {
            IEnumerable<QueryOffset> matching;
            if (selectedOrdinals != null && selectedOrdinals.Count <= index.Blocks.Count / 3)
                matching = selectedOrdinals.Order().Select(i => i >= 0 && i < index.Blocks.Count
                    ? index.Blocks[i] : throw new InvalidDataException("invalid selected column ordinal"));
            else
                matching = index.Select(measurement, allowedTagsCanonical);

            using var file = new FileStream(path, FileMode.Open, FileAccess.Read,
                FileShare.ReadWrite | FileShare.Delete, 16 * 1024, FileOptions.RandomAccess);
            using var reader = new BinaryReader(file, Encoding.UTF8);
            foreach (var meta in matching)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (selectedOrdinals != null && !selectedOrdinals.Contains(meta.Ordinal)) continue;
                if (!ShouldReadColumn(requestedFields, measurement, minTimeNs, maxTimeNs,
                    allowedTagsCanonical, meta.Measurement, meta.TagsCanonical, meta.Field, meta.MinTime, meta.MaxTime))
                    continue;
                SegmentTimestampColumn column;
                try
                {
                    file.Position = meta.PayloadOffset;
                    ReadPhaseProfile.Record(ReadPhaseProfile.Phase.OffsetIndexBlock);
                    column = ReadTimestampBody(reader, file, 4, path, index.Length, meta.Ordinal,
                        meta.Measurement, meta.TagsCanonical, meta.Field, meta.Kind,
                        meta.MinTime, meta.MaxTime, meta.PointCount, minTimeNs, maxTimeNs);
                }
                catch (Exception ex) when (ex is IOException or InvalidDataException)
                {
                    QuarantineIfStructural(path, ex);
                    throw;
                }
                yield return (meta.Ordinal, column);
            }
            yield break;
        }

        using var ms = OpenSegmentForSequentialRead(path, out var dataLength, out var fileLength);
        using var br = new BinaryReader(ms, Encoding.UTF8);
        if (br.ReadUInt32() != Magic) throw new InvalidDataException("invalid segment magic");
        var (version, count) = ReadVersionAndCount(br, ms);
        for (int i = 0; i < count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (ms.Position >= dataLength) break;
            var m = ReadString(br); var tags = ReadString(br); var f = ReadString(br);
            var k = (FieldKind)br.ReadByte();
            var min = br.ReadInt64(); var max = br.ReadInt64();
            var pointCount = br.ReadInt32();
            if ((selectedOrdinals != null && !selectedOrdinals.Contains(i))
                || !ShouldReadColumn(requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical, m, tags, f, min, max))
            {
                SkipColumnPayload(version, br, ms);
                continue;
            }
            yield return (i, ReadTimestampBody(br, ms, version, path, fileLength, i, m, tags, f, k,
                min, max, pointCount, minTimeNs, maxTimeNs));
        }
    }

    private static SegmentTimestampColumn ReadTimestampBody(BinaryReader br, Stream stream, byte version,
        string path, long length, int ordinal, string measurement, string tags, string field,
        FieldKind kind, long min, long max, int pointCount, long? minTimeNs, long? maxTimeNs)
    {
        if (version == 4 && pointCount <= 0) throw new InvalidDataException("invalid timestamp point count");
        var codecs = ReadCodecInfo(version, br);
        var (cached, _) = GetCachedColumn(path, length, ordinal);
        var tl = br.ReadInt32();
        if (tl < 0 || tl > stream.Length - stream.Position)
            throw new InvalidDataException("invalid timestamp payload length");
        byte[]? payload = null;
        if (cached != null) SkipBytes(stream, tl);
        else
        {
            payload = br.ReadBytes(tl);
            if (payload.Length != tl) throw new EndOfStreamException("truncated timestamp payload");
        }
        var vl = br.ReadInt32();
        if (vl < 0 || vl > stream.Length - stream.Position)
            throw new InvalidDataException("invalid value payload length");
        SkipBytes(stream, vl);
        if (version >= 2)
        {
            if (stream.Length - stream.Position < 28) throw new EndOfStreamException("truncated column stats");
            SkipBytes(stream, 28);
        }
        List<long> timestamps;
        if (cached != null) timestamps = cached;
        else
        {
            lock (ColumnDecodeLock(path, length, ordinal))
            {
                var (existing, _) = GetCachedColumn(path, length, ordinal);
                timestamps = existing ?? (version == 4
                    ? CompressionCodec.DecodeTimestamps(codecs.TimestampCodec, codecs.TimestampCompression, payload!, pointCount)
                    : CompressionCodec.DecodeTimestamps(codecs.TimestampCodec, codecs.TimestampCompression, payload!));
                if (version == 4 && timestamps.Count != pointCount)
                    throw new InvalidDataException("timestamp point count mismatch");
                if (existing == null) CacheColumn(path, length, ordinal, timestamps, values: null);
            }
        }
        if (version == 4 && timestamps.Count != pointCount)
            throw new InvalidDataException("timestamp point count mismatch");
        // Bounds must also be honored inside a partially overlapping column.
        if (minTimeNs.HasValue || maxTimeNs.HasValue)
        {
            var lo = minTimeNs ?? long.MinValue;
            var hi = maxTimeNs ?? long.MaxValue;
            if (lo > min || hi < max)
            {
                // Current segment writers emit sorted timestamps. Use bounds instead of
                // visiting every decoded timestamp for small windows, especially COUNT over
                // thousands of series. Older formats retain the established linear filter.
                if (version == 4)
                {
                    var first = TimestampBound(timestamps, lo, upper: false);
                    var end = TimestampBound(timestamps, hi, upper: true);
                    timestamps = end > first ? timestamps.GetRange(first, end - first) : [];
                }
                else timestamps = timestamps.FindAll(ts => ts >= lo && ts <= hi);
            }
        }
        return new SegmentTimestampColumn(measurement, tags, field, kind, min, max, timestamps);
    }

    private static int TimestampBound(List<long> timestamps, long value, bool upper)
    {
        int left = 0, right = timestamps.Count;
        while (left < right)
        {
            var middle = left + ((right - left) >> 1);
            var timestamp = timestamps[middle];
            if (timestamp < value || (upper && timestamp == value)) left = middle + 1;
            else right = middle;
        }
        return left;
    }

    public static List<SegmentColumnMeta> ReadMetadata(string path)
    {
        return ReadMetadataWithInfo(path).Metadata;
    }

    public static SegmentMetadataReadResult ReadMetadataWithInfo(string path) => ReadMetadataWithInfo(path, null);

    internal static SegmentMetadataReadResult ReadMetadataWithInfo(string path, FooterStrings? strings)
    {
        try
        {
            if (TryReadFooterMetadata(path, strings, out var metadata))
                return new SegmentMetadataReadResult(metadata, true);
            return ReadMetadataByFullScan(path);
        }
        catch (Exception ex) when (ex is InvalidDataException or IOException)
        {
            // Truncated payloads surface as EndOfStreamException (an IOException) rather than
            // InvalidDataException; both indicate a structurally broken file, so quarantine them
            // so queries stop re-reading the same file. Other IOExceptions (sharing violations,
            // transient disk errors) are NOT structural: the file may be perfectly healthy, and
            // quarantining it would silently drop its data from every later query.
            QuarantineIfStructural(path, ex);
            throw;
        }
    }

    private static SegmentMetadataReadResult ReadMetadataByFullScan(string path)
    {
        using var ms = OpenSegmentChecked(path, out var dataLength, out _);
        var result = new List<SegmentColumnMeta>();
        using var br = new BinaryReader(ms, Encoding.UTF8);
        if (br.ReadUInt32() != Magic) throw new InvalidDataException("invalid segment magic");

        var (version, count) = ReadVersionAndCount(br, ms);

        for (int i = 0; i < count; i++)
        {
            var m = ReadString(br); var tags = ReadString(br); var f = ReadString(br);
            var k = (FieldKind)br.ReadByte();
            var min = br.ReadInt64(); var max = br.ReadInt64(); var pc = br.ReadInt32();
            var codecs = ReadCodecInfo(version, br);
            var tl = br.ReadInt32();
            if (tl < 0 || tl > dataLength - ms.Position) throw new InvalidDataException("invalid timestamp payload length");
            ms.Position += tl;
            var vl = br.ReadInt32();
            if (vl < 0 || vl > dataLength - ms.Position) throw new InvalidDataException("invalid value payload length");
            ms.Position += vl;
            BlockStats? stats = null;
            if (version >= 2) { stats = new BlockStats(br.ReadDouble(), br.ReadDouble(), br.ReadDouble(), br.ReadInt32()); }
            result.Add(new SegmentColumnMeta(m, tags, f, k, min, max, pc, stats,
                codecs.TimestampCodec, codecs.ValueCodec, codecs.TimestampCompression, codecs.ValueCompression));
        }
        return new SegmentMetadataReadResult(result, false);
    }

    private static bool TryReadFooterMetadata(string path, FooterStrings? strings, out List<SegmentColumnMeta> metadata)
    {
        metadata = [];
        using var fs = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var end = fs.Length - 4 - MetadataFooterSize;
        if (end < 9) return false;
        fs.Position = end;
        Span<byte> footer = stackalloc byte[MetadataFooterSize];
        fs.ReadExactly(footer);
        if (BinaryPrimitives.ReadUInt32LittleEndian(footer[12..]) != MetadataFooterMagic) return false;

        var offset = BinaryPrimitives.ReadInt64LittleEndian(footer);
        var length = BinaryPrimitives.ReadInt32LittleEndian(footer[8..]);
        if (offset < 9 || length < 8 || offset > end || length != end - offset)
            throw new InvalidDataException("invalid segment metadata footer bounds");

        // Bound pooled memory; large footers are not retained by the shared pool after parsing.
        var pooled = length <= 4 * 1024 * 1024;
        var bytes = pooled ? ArrayPool<byte>.Shared.Rent(length) : GC.AllocateUninitializedArray<byte>(length);
        try
        {
            var data = bytes.AsSpan(0, length);
            fs.Position = offset;
            fs.ReadExactly(data);
            var reader = new FooterReader(data);
            if (reader.UInt32() != MetadataMagic) throw new InvalidDataException("invalid segment metadata magic");
            int count = reader.Int32();
            if (count < 0 || count > (length - 8) / 65)
                throw new InvalidDataException("invalid segment metadata column count");
            var result = new List<SegmentColumnMeta>(count);
            for (int i = 0; i < count; i++)
                result.Add(reader.ReadEntry(strings));
            if (!reader.AtEnd) throw new InvalidDataException("unexpected bytes in segment metadata footer");
            metadata = result;
            return true;
        }
        finally
        {
            if (pooled) ArrayPool<byte>.Shared.Return(bytes);
        }
    }

    // Startup-scoped: canonicalize repeated metadata strings before allocating managed copies.
    internal sealed class FooterStrings
    {
        private readonly Dictionary<string, string> _strings = new(StringComparer.Ordinal);

        public string Decode(ReadOnlySpan<byte> bytes)
        {
            if (bytes.Length == 0) return string.Empty;
            if (bytes.Length > 256) return Encoding.UTF8.GetString(bytes);
            Span<char> chars = stackalloc char[256];
            var text = chars[..Encoding.UTF8.GetChars(bytes, chars)];
            var lookup = _strings.GetAlternateLookup<ReadOnlySpan<char>>();
            if (lookup.TryGetValue(text, out var value)) return value;
            value = new string(text);
            if (_strings.Count < 65_536) _strings.Add(value, value);
            return value;
        }
    }

    private ref struct FooterReader(ReadOnlySpan<byte> remaining)
    {
        private ReadOnlySpan<byte> _remaining = remaining;

        public readonly bool AtEnd => _remaining.IsEmpty;
        private ReadOnlySpan<byte> Take(int bytes)
        {
            if (bytes < 0 || bytes > _remaining.Length) throw new InvalidDataException("truncated segment metadata");
            var part = _remaining[..bytes];
            _remaining = _remaining[bytes..];
            return part;
        }

        public uint UInt32() => BinaryPrimitives.ReadUInt32LittleEndian(Take(4));
        public int Int32() => BinaryPrimitives.ReadInt32LittleEndian(Take(4));
        private long Int64() => BinaryPrimitives.ReadInt64LittleEndian(Take(8));
        private double Double() => BitConverter.Int64BitsToDouble(Int64());
        private byte Byte() => Take(1)[0];

        private string String(FooterStrings? strings)
        {
            int length = Int32();
            if (length < 0 || length > MaxSegmentStringBytes) throw new InvalidDataException("invalid segment metadata string length");
            var bytes = Take(length);
            return strings == null ? Encoding.UTF8.GetString(bytes) : strings.Decode(bytes);
        }

        public SegmentColumnMeta ReadEntry(FooterStrings? strings)
        {
            var measurement = String(strings);
            var tags = String(strings);
            var field = String(strings);
            var kind = (FieldKind)Byte();
            var min = Int64();
            var max = Int64();
            var points = Int32();
            var timestampCodec = (TimestampCodecKind)Byte();
            var timestampCompression = (BlockCompressionKind)Byte();
            var valueCodec = (ValueCodecKind)Byte();
            var valueCompression = (BlockCompressionKind)Byte();
            var stats = new BlockStats(Double(), Double(), Double(), Int32());
            if (points < 0 || min > max) throw new InvalidDataException("invalid segment metadata point count or time range");
            return new SegmentColumnMeta(measurement, tags, field, kind, min, max, points, stats,
                timestampCodec, valueCodec, timestampCompression, valueCompression);
        }
    }

    private static byte[] ReadAllBytesShared(string path)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete);
        var bytes = new byte[stream.Length];
        stream.ReadExactly(bytes);
        return bytes;
    }

    /// <summary>
    /// Open a segment's column area for sequential reading.
    /// <para>
    /// Small segments keep the original behaviour: the whole file is buffered and its CRC verified up
    /// front. Large segments are streamed through a buffered <see cref="FileStream"/>; their trailing
    /// CRC is verified once per (path, length, mtime) with a chunked sequential pass (see
    /// <see cref="VerifyLargeSegmentCrc"/>), so column skipping still works after the first read.
    /// </para>
    /// </summary>

    /// <summary>
    /// Bound the verification cache: compaction constantly creates new segment paths, so stale
    /// entries (replaced or deleted files) are swept first, then an arbitrary entry is dropped.
    /// Sampled sweep avoids 4096 stat calls on every insert at capacity.
    /// </summary>
    private static void RememberCrcVerified(string path, long length, DateTime lastWriteUtc)
    {
        if (s_crcVerified.Count >= MaxCrcVerifiedEntries && !s_crcVerified.ContainsKey(path))
        {
            // Sample up to 16 entries for stale-file eviction instead of scanning the whole table
            var sampled = 0;
            foreach (var kv in s_crcVerified)
            {
                if (sampled++ >= 16) break;
                if (kv.Key == path) continue;
                var info = new FileInfo(kv.Key);
                if (!info.Exists || info.Length != kv.Value.Length || info.LastWriteTimeUtc != kv.Value.LastWriteUtc)
                    s_crcVerified.TryRemove(kv.Key, out _);
            }
            if (s_crcVerified.Count >= MaxCrcVerifiedEntries)
            {
                var first = s_crcVerified.Keys.FirstOrDefault();
                if (first != null) s_crcVerified.TryRemove(first, out _);
            }
        }
        s_crcVerified[path] = (length, lastWriteUtc);
        // Bound quarantine as well to avoid unbounded growth under pathological corruption
        if (s_quarantined.Count > MaxQuarantinedEntries)
        {
            var first = s_quarantined.Keys.FirstOrDefault();
            if (first != null) s_quarantined.TryRemove(first, out _);
        }
    }

    private static Stream OpenSegmentForSequentialRead(string path, out long dataLength, out long fileLength)
    {
        try
        {
            return OpenSegmentChecked(path, out dataLength, out fileLength);
        }
        catch (Exception ex) when (ex is InvalidDataException or IOException)
        {
            // Structural corruption (bad magic/size/CRC/metadata, truncated payload) is
            // quarantined so later reads skip the file. Transient IOExceptions are re-thrown
            // untouched: the caller skips the segment for this read only and retries next time.
            QuarantineIfStructural(path, ex);
            throw;
        }
    }

    private static Stream OpenSegmentChecked(string path, out long dataLength, out long fileLength)
    {
        using var phaseTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.OpenSegment);
        var info = new FileInfo(path);
        fileLength = info.Length;
        if (fileLength < 8) throw new InvalidDataException("segment file too small");

        if (fileLength > StreamingReadThresholdBytes)
        {
            dataLength = fileLength - 4;
            VerifyLargeSegmentCrc(path, info, fileLength);
            return new FileStream(path, FileMode.Open, FileAccess.Read,
                FileShare.ReadWrite | FileShare.Delete, StreamingBufferBytes, FileOptions.SequentialScan);
        }

        var allBytes = ReadAllBytesShared(path);
        if (allBytes.Length < 8) throw new InvalidDataException("segment file too small");
        dataLength = allBytes.Length - 4;
        // Segments are immutable: verify the CRC once per (path, length, mtime) instead of on
        // every query that reads the file.
        if (!(s_crcVerified.TryGetValue(path, out var stamp)
              && stamp.Length == allBytes.Length && stamp.LastWriteUtc == info.LastWriteTimeUtc))
        {
            using var crcTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.VerifyCrc);
            var storedCrc = BitConverter.ToUInt32(allBytes, (int)dataLength);
            if (storedCrc != Crc32.Compute(allBytes.AsSpan(0, (int)dataLength)))
                throw new InvalidDataException("segment CRC mismatch");
            RememberCrcVerified(path, allBytes.Length, info.LastWriteTimeUtc);
        }
        return new MemoryStream(allBytes, 0, (int)dataLength, writable: false);
    }

    /// <summary>
    /// Large segments are streamed with column skipping, so a corrupt payload may otherwise never be
    /// read and silently return wrong results. Verify the trailing CRC once per (path, length, mtime)
    /// with a chunked sequential pass; later reads of the same immutable file skip it entirely.
    /// </summary>
    private static void VerifyLargeSegmentCrc(string path, FileInfo info, long fileLength)
    {
        if (s_crcVerified.TryGetValue(path, out var stamp)
            && stamp.Length == fileLength && stamp.LastWriteUtc == info.LastWriteTimeUtc)
            return;

        var gate = s_crcReadLocks[(uint)StringComparer.Ordinal.GetHashCode(path) % (uint)s_crcReadLocks.Length];
        lock (gate)
        {
            if (s_crcVerified.TryGetValue(path, out stamp)
                && stamp.Length == fileLength && stamp.LastWriteUtc == info.LastWriteTimeUtc)
                return;
            using var crcTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.VerifyCrc);
            var dataLength = fileLength - 4;
            var crc = IncrementalCrc32.Create();
            var buffer = new byte[StreamingBufferBytes];
            uint storedCrc;
            using (var stream = new FileStream(path, FileMode.Open, FileAccess.Read,
                FileShare.ReadWrite | FileShare.Delete, StreamingBufferBytes, FileOptions.SequentialScan))
            {
                long remaining = dataLength;
                while (remaining > 0)
                {
                    var chunk = (int)Math.Min(buffer.Length, remaining);
                    stream.ReadExactly(buffer, 0, chunk);
                    crc.Append(buffer.AsSpan(0, chunk));
                    remaining -= chunk;
                }
                stream.ReadExactly(buffer, 0, 4);
                storedCrc = BitConverter.ToUInt32(buffer, 0);
            }

            if (storedCrc != crc.GetResult())
                throw new InvalidDataException("segment CRC mismatch");
            RememberCrcVerified(path, fileLength, info.LastWriteTimeUtc);
        }
    }

    /// <summary>
    /// Advance a segment stream by <paramref name="count"/> bytes. <see cref="MemoryStream"/> and
    /// <see cref="FileStream"/> are both seekable, so this is a cheap position adjustment; for the
    /// streaming case it also means the skipped payload is never materialized.
    /// </summary>
    private static void SkipBytes(Stream stream, long count)
    {
        if (count <= 0) return;
        stream.Seek(count, SeekOrigin.Current);
    }

    private static (TimestampCodecKind TimestampCodec, BlockCompressionKind TimestampCompression, ValueCodecKind ValueCodec, BlockCompressionKind ValueCompression) ReadCodecInfo(byte version, BinaryReader br)
    {
        if (version < 3)
            return (TimestampCodecKind.DeltaOfDeltaVarint, BlockCompressionKind.Brotli, ValueCodecKind.Legacy, BlockCompressionKind.Brotli);

        return (
            (TimestampCodecKind)br.ReadByte(),
            (BlockCompressionKind)br.ReadByte(),
            (ValueCodecKind)br.ReadByte(),
            (BlockCompressionKind)br.ReadByte());
    }

    private static (byte Version, int Count) ReadVersionAndCount(BinaryReader br, Stream ms)
    {
        Span<byte> next = stackalloc byte[4];
        ms.ReadExactly(next);
        if (next[0] is >= 2 and <= 4)
        {
            Span<byte> countBytes = stackalloc byte[4];
            next[1..].CopyTo(countBytes);
            countBytes[3] = br.ReadByte();
            return (next[0], BinaryPrimitives.ReadInt32LittleEndian(countBytes));
        }
        // v1: no version byte; the first 4 bytes are the column count.
        return (1, BinaryPrimitives.ReadInt32LittleEndian(next));
    }

    private static bool ShouldReadColumn(
        HashSet<string>? requestedFields,
        string? measurement,
        long? minTimeNs,
        long? maxTimeNs,
        HashSet<string>? allowedTagsCanonical,
        string columnMeasurement,
        string tagsCanonical,
        string field,
        long columnMinTimeNs,
        long columnMaxTimeNs)
    {
        if (requestedFields != null && !requestedFields.Contains(field))
            return false;
        if (measurement != null && !string.Equals(columnMeasurement, measurement, StringComparison.Ordinal))
            return false;
        if (minTimeNs.HasValue && columnMaxTimeNs < minTimeNs.Value)
            return false;
        if (maxTimeNs.HasValue && columnMinTimeNs > maxTimeNs.Value)
            return false;
        if (allowedTagsCanonical != null && !allowedTagsCanonical.Contains(tagsCanonical))
            return false;
        return true;
    }

    private static void SkipColumnPayload(byte version, BinaryReader br, Stream ms)
    {
        if (version >= 3)
            SkipBytes(ms, 4); // timestamp/value codec + compression ids
        var skipTl = br.ReadInt32();
        SkipBytes(ms, skipTl);
        var skipVl = br.ReadInt32();
        SkipBytes(ms, skipVl);
        if (version >= 2)
            SkipBytes(ms, 28); // 3 doubles + 1 int
    }

    private static string ReadString(BinaryReader br)
    {
        int len = br.ReadInt32();
        // Validate the length prefix so a corrupt file fails as InvalidDataException (which
        // quarantines the file as structural corruption) instead of ArgumentOutOfRangeException
        // (negative len) or an oversized allocation that escapes the corruption filters.
        if (len < 0 || len > MaxSegmentStringBytes)
            throw new InvalidDataException($"invalid segment string length: {len}");
        return Encoding.UTF8.GetString(br.ReadBytes(len));
    }

    internal static SegmentColumnMeta ReadMetadataEntry(BinaryReader br)
    {
        var measurement = ReadString(br);
        var tags = ReadString(br);
        var field = ReadString(br);
        var kind = (FieldKind)br.ReadByte();
        var min = br.ReadInt64();
        var max = br.ReadInt64();
        var count = br.ReadInt32();
        var timestampCodec = (TimestampCodecKind)br.ReadByte();
        var timestampCompression = (BlockCompressionKind)br.ReadByte();
        var valueCodec = (ValueCodecKind)br.ReadByte();
        var valueCompression = (BlockCompressionKind)br.ReadByte();
        var stats = new BlockStats(br.ReadDouble(), br.ReadDouble(), br.ReadDouble(), br.ReadInt32());
        return new SegmentColumnMeta(measurement, tags, field, kind, min, max, count, stats,
            timestampCodec, valueCodec, timestampCompression, valueCompression);
    }
}
