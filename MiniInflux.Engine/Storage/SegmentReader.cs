using System.Buffers;
using System.Buffers.Binary;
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
    private const long OffsetEntryBudget = 4L * 1024 * 1024;
    private static readonly object s_offsetLock = new();
    private static readonly Dictionary<string, OffsetIndex> s_offsets = new(StringComparer.Ordinal);
    private static long s_offsetBytes;
    private sealed record OffsetIndex(long Length, DateTime Modified, long Bytes, List<OfflineBlock>? Blocks);

    private static OffsetIndex? TryGetOffsetIndex(string path)
    {
        if (!Path.GetFileName(path).StartsWith("l2-", StringComparison.Ordinal)) return null;
        var info = new FileInfo(path);
        if (info.Length < 2L * 1024 * 1024) return null;
        lock (s_offsetLock)
            if (s_offsets.TryGetValue(path, out var existing) &&
                existing.Length == info.Length && existing.Modified == info.LastWriteTimeUtc)
                return existing.Blocks == null ? null : existing;

        // Existing data may contain a legacy file. Fall back to the established decoder for
        // older formats, or when the per-file offset index would be too large.
        List<OfflineBlock>? blocks = null;
        long bytes = 0;
        using (var f = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete))
        {
            f.Position = 4;
            if (f.ReadByte() == 4)
            {
                blocks = [];
                foreach (var block in ScanOfflineBlocks(path))
                {
                    var m = block.Meta;
                    bytes += 256L + 2L * (m.Measurement.Length + m.TagsCanonical.Length + m.Field.Length);
                    if (bytes > OffsetEntryBudget) { blocks = null; break; }
                    blocks.Add(block);
                }
            }
        }

        var next = new OffsetIndex(info.Length, info.LastWriteTimeUtc, blocks == null ? 128 : bytes, blocks);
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

    private static List<SegmentColumn>? ReadIndexedColumns(string path, HashSet<string>? fields,
        string? measurement, long? min, long? max, HashSet<string>? tags)
    {
        if (min == null && max == null && tags == null) return null;
        try
        {
            var index = TryGetOffsetIndex(path);
            if (index?.Blocks == null) return null;
            var result = new List<SegmentColumn>();
            using var file = new FileStream(path, FileMode.Open, FileAccess.Read,
                FileShare.ReadWrite | FileShare.Delete, 16 * 1024, FileOptions.RandomAccess);
            using var reader = new BinaryReader(file, Encoding.UTF8);
            foreach (var block in index.Blocks)
            {
                var m = block.Meta;
                if (!ShouldReadColumn(fields, measurement, min, max, tags, m.Measurement, m.TagsCanonical, m.Field,
                        m.MinTime, m.MaxTime)) continue;
                file.Position = block.PayloadOffset;
                result.Add(ReadColumnBody(reader, file, 4, path, index.Length, block.Ordinal,
                    m.Measurement, m.TagsCanonical, m.Field, m.Kind, m.MinTime, m.MaxTime));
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
        return indexed ?? EnumerateSegmentColumns(path, requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical)
            .Select(block => block.Column).ToList();
    }

    internal sealed record DescendingIndex(long[] Offsets, int[] NewestFirst);

    internal static DescendingIndex? BuildDescendingIndex(string path, IReadOnlyList<SegmentColumnMeta> metadata,
        CancellationToken cancellationToken)
    {
        if (metadata.Count > OffsetEntryBudget / (sizeof(long) + sizeof(int))) return null;
        var offsets = new long[metadata.Count];
        var order = new int[metadata.Count];
        var count = 0;
        foreach (var block in ScanOfflineBlocks(path))
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (count >= offsets.Length || block.Meta != metadata[count])
                throw new InvalidDataException("segment metadata does not match column headers");
            offsets[count] = block.PayloadOffset;
            order[count] = count;
            count++;
        }
        if (count != offsets.Length) throw new InvalidDataException("segment metadata count does not match column count");
        Array.Sort(order, (a, b) =>
        {
            var cmp = metadata[b].MaxTime.CompareTo(metadata[a].MaxTime);
            if (cmp != 0) return cmp;
            cmp = string.CompareOrdinal(metadata[a].TagsCanonical, metadata[b].TagsCanonical);
            return cmp != 0 ? cmp : a.CompareTo(b);
        });
        return new DescendingIndex(offsets, order);
    }

    internal static IEnumerable<(SegmentColumn Column, int Ordinal)> EnumerateNewestColumns(
        string path, IReadOnlyList<SegmentColumnMeta> metadata, DescendingIndex index,
        HashSet<string>? fields, string measurement, long? min, long? max, HashSet<string>? tags,
        Func<string, long, long, bool> canReadColumn, Func<long> cutoff, Action<long> checkMemory,
        CancellationToken cancellationToken)
    {
        using var stream = OpenSegmentForSequentialRead(path, out _, out var fileLength);
        using var reader = new BinaryReader(stream, Encoding.UTF8);
        foreach (var ordinal in index.NewestFirst)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var m = metadata[ordinal];
            if (m.MaxTime < cutoff()) break;
            if (!ShouldReadColumn(fields, measurement, min, max, tags, m.Measurement, m.TagsCanonical, m.Field,
                m.MinTime, m.MaxTime) || !canReadColumn(m.TagsCanonical, m.MinTime, m.MaxTime)) continue;
            stream.Position = index.Offsets[ordinal];
            yield return (ReadColumnBody(reader, stream, 4, path, fileLength, ordinal, m.Measurement,
                m.TagsCanonical, m.Field, m.Kind, m.MinTime, m.MaxTime, m.PointCount, checkMemory), ordinal);
        }
    }

    internal static IEnumerable<(SegmentColumn Column, int Ordinal)> EnumerateSegmentColumns(
        string path, HashSet<string>? requestedFields, string? measurement,
        long? minTimeNs, long? maxTimeNs, HashSet<string>? allowedTagsCanonical,
        Func<string, long, long, bool>? canReadColumn = null, CancellationToken cancellationToken = default,
        Action<long>? checkMemory = null)
    {
        using var ms = OpenSegmentForSequentialRead(path, out var dataLength, out var fileLength);
        using var br = new BinaryReader(ms, Encoding.UTF8);
        if (br.ReadUInt32() != Magic) throw new InvalidDataException("invalid segment magic");

        var (version, count) = ReadVersionAndCount(br, ms);

        for (int i = 0; i < count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            // The metadata block follows the columns, so never decode past the column area.
            if (ms.Position >= dataLength) break;

            var m = ReadString(br); var tags = ReadString(br); var f = ReadString(br);
            var k = (FieldKind)br.ReadByte();
            var min = br.ReadInt64(); var max = br.ReadInt64();
            var points = br.ReadInt32();

            // Projection and predicate pushdown: skip reading compressed data for irrelevant columns.
            if (!ShouldReadColumn(requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical, m, tags, f, min, max) ||
                (canReadColumn != null && !canReadColumn(tags, min, max)))
            {
                SkipColumnPayload(version, br, ms);
                continue;
            }

            yield return (ReadColumnBody(br, ms, version, path, fileLength, i, m, tags, f, k, min, max,
                points, checkMemory), i);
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
            br.ReadInt32(); // point count (unused)

            if (!columnSelector(m, tags, f))
            {
                SkipColumnPayload(version, br, ms);
                continue;
            }

            result.Add(ReadColumnBody(br, ms, version, path, fileLength, i, m, tags, f, k, min, max));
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
        var ts = CompressionCodec.DecodeTimestamps(codecs.TimestampCodec, codecs.TimestampCompression, tb);
        var vs = CompressionCodec.DecodeValues(kind, codecs.ValueCodec, codecs.ValueCompression, vb);
        if (ts.Count != points || vs.Count != points || ts[0] != min || ts[^1] != max)
            throw new InvalidDataException($"invalid decoded block: {block.Path}");
        return new SegmentColumn(m, tags, f, kind, min, max, ts, vs);
    }

    /// <summary>Shared decode of one selected column's payload (codecs, blocks, cache, stats).</summary>
    private static SegmentColumn ReadColumnBody(
        BinaryReader br, Stream ms, byte version, string path, long fileLength, int ordinal,
        string m, string tags, string f, FieldKind k, long min, long max, int pointCount = 0,
        Action<long>? checkMemory = null)
    {
        var codecs = ReadCodecInfo(version, br);
        var (cachedTimestamps, cachedValues) = GetCachedColumn(path, fileLength, ordinal);

        var tl = br.ReadInt32();
        var valueSize = System.Runtime.CompilerServices.Unsafe.SizeOf<FieldValue>();
        var decodedBytes = checkMemory == null ? 0 : 256 + pointCount * (8L + valueSize);
        checkMemory?.Invoke(decodedBytes + (cachedTimestamps == null ? tl : 0));
        byte[]? tb = null;
        if (cachedTimestamps != null) SkipBytes(ms, tl);
        else tb = br.ReadBytes(tl);

        var vl = br.ReadInt32();
        var encodedBytes = (cachedTimestamps == null ? (long)tl : 0) + (cachedValues == null ? vl : 0);
        checkMemory?.Invoke(decodedBytes + encodedBytes);
        byte[]? vb = null;
        if (cachedValues != null) SkipBytes(ms, vl);
        else vb = br.ReadBytes(vl);

        BlockStats? stats = null;
        if (version >= 2) { stats = new BlockStats(br.ReadDouble(), br.ReadDouble(), br.ReadDouble(), br.ReadInt32()); }

        var timestamps = cachedTimestamps
            ?? CompressionCodec.DecodeTimestamps(codecs.TimestampCodec, codecs.TimestampCompression, tb!);
        var values = cachedValues
            ?? CompressionCodec.DecodeValues(k, codecs.ValueCodec, codecs.ValueCompression, vb!);
        if (checkMemory != null)
        {
            decodedBytes = 256 + timestamps.Capacity * 8L + values.Capacity * (long)valueSize;
            if (k == FieldKind.String)
                decodedBytes += values.Select(value => value.String).Distinct<string?>(ReferenceEqualityComparer.Instance)
                    .Sum(value => 24L + (value?.Length ?? 0) * 2L);
            checkMemory(decodedBytes + encodedBytes);
        }
        if (tb != null || vb != null)
            CacheColumn(path, fileLength, ordinal, timestamps, values);

        return new SegmentColumn(m, tags, f, k, min, max,
            timestamps, values, stats,
            codecs.TimestampCodec, codecs.ValueCodec, codecs.TimestampCompression, codecs.ValueCompression);
    }

    /// <summary>
    /// Read only timestamp columns from a segment, skipping the expensive value block decoding.
    /// This is used by the fast count path where field values are not needed.
    /// </summary>
    public static List<SegmentTimestampColumn> ReadSegmentTimestampsOnly(
        string path,
        HashSet<string>? requestedFields,
        string? measurement,
        long? minTimeNs,
        long? maxTimeNs,
        HashSet<string>? allowedTagsCanonical)
    {
        var result = new List<SegmentTimestampColumn>();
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
            br.ReadInt32(); // point count (unused)

            // Projection and predicate pushdown: skip reading compressed data for irrelevant columns.
            if (!ShouldReadColumn(requestedFields, measurement, minTimeNs, maxTimeNs, allowedTagsCanonical, m, tags, f, min, max))
            {
                SkipColumnPayload(version, br, ms);
                continue;
            }

            var codecs = ReadCodecInfo(version, br);
            var (cachedTimestamps, _) = GetCachedColumn(path, fileLength, i);

            var tl = br.ReadInt32();
            byte[]? tb = null;
            if (cachedTimestamps != null) SkipBytes(ms, tl);
            else tb = br.ReadBytes(tl);
            // Skip value block instead of decoding it.
            var vl = br.ReadInt32(); SkipBytes(ms, vl);
            // Skip stats block if present.
            if (version >= 2) SkipBytes(ms, 28); // 3 doubles + 1 int

            var timestamps = cachedTimestamps
                ?? CompressionCodec.DecodeTimestamps(codecs.TimestampCodec, codecs.TimestampCompression, tb!);
            if (tb != null)
                CacheColumn(path, fileLength, i, timestamps, values: null);

            // The column-level predicate only skips columns that are entirely outside the window;
            // a column that straddles the window must still have its timestamps trimmed or callers
            // (for example retention-aware counts) would see points outside the requested range.
            if (minTimeNs.HasValue || maxTimeNs.HasValue)
            {
                var lo = minTimeNs ?? long.MinValue;
                var hi = maxTimeNs ?? long.MaxValue;
                timestamps = timestamps.FindAll(ts => ts >= lo && ts <= hi);
            }

            result.Add(new SegmentTimestampColumn(m, tags, f, k, min, max, timestamps));
        }
        return result;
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
