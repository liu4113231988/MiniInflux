using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.Text;
using MiniInflux.Net10.Model;
using Block = MiniInflux.Net10.Storage.SegmentReader.OfflineBlock;

namespace MiniInflux.Net10.Storage;

internal readonly record struct ShardRepackResult(int Shards, long FilesBefore, long FilesAfter, long BytesBefore, long BytesAfter);

/// <summary>Final packing for a private staged offline directory; never call on the live data tree.</summary>
internal static class OfflineShardRepacker
{
    internal const int DefaultTargetMiB = 512;
    private const long WorkingBytes = 192L * 1024 * 1024;
    private const int MaxCatalogBlocks = 500_000;
    private const int MergePoints = 32 * 1024;
    // Limit added read amplification from coalescing short historical blocks.
    private const int ReencodePoints = 8192;
    private const int ReencodeInputBytes = 512 * 1024;
    private readonly record struct Input(Block Block, int Precedence);

    internal static ShardRepackResult Run(TsdbEngine engine, string? db, string? rp, int targetMiB,
        bool importOrdering = false, int catalogBlockLimit = MaxCatalogBlocks, bool reencode = false,
        bool highCompression = false, int? queryBlockPoints = null, Action<string>? progress = null)
    {
        if (queryBlockPoints is { } points)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(points, 256);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(points, ReencodePoints);
            if (highCompression)
                throw new ArgumentException("query-block-points cannot be combined with high-compression");
        }
        ArgumentOutOfRangeException.ThrowIfLessThan(targetMiB, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(targetMiB, 512);
        var target = (long)targetMiB * 1024 * 1024;
        var manifest = engine.Meta;
        var manager = new ShardManager(engine.RootPath, manifest);
        var dbs = manifest.ListDatabases().Where(name => db == null || name == db).ToArray();
        if (db != null && dbs.Length == 0) throw new ArgumentException($"database not found: {db}");
        if (rp != null && !dbs.Any(name => manifest.ListRetentionPolicies(name).Any(p => p.Name == rp)))
            throw new ArgumentException($"retention policy not found: {rp}");

        var shards = 0;
        long before = 0, after = 0, bytesBefore = 0, bytesAfter = 0;
        var recompressor = highCompression ? new BlockRecompressor() : null;
        var rewriteSingleFile = reencode || highCompression || queryBlockPoints.HasValue;
        foreach (var name in dbs)
        foreach (var policy in manifest.ListRetentionPolicies(name).Where(p => rp == null || p.Name == rp))
        {
            var ordered = manager.ListSegments(name, policy.Name).GroupBy(x => x.Shard.Id).ToDictionary(g => g.Key);
            foreach (var shard in manifest.GetShards(name, policy.Name))
            {
                var dir = manager.ShardDir(name, policy.Name, shard.Id);
                foreach (var file in shard.SegmentFiles)
                    if (!File.Exists(Path.Combine(dir, file)))
                        throw new IOException($"registered segment is missing: {name}/{policy.Name}/{shard.Id}/{file}");
                if (!ordered.TryGetValue(shard.Id, out var entries)) continue;

                var files = entries.Select(e => e.SegPath).ToArray();
                if (importOrdering)
                {
                    // Flush append order is authoritative for freshly imported L0 segments,
                    // even when multiple flushes get the same millisecond in the file name.
                    files = files.Where(p => Path.GetFileName(p).StartsWith("l1-", StringComparison.Ordinal))
                        .Concat(shard.SegmentFiles.Where(p => !p.StartsWith("l1-", StringComparison.Ordinal))
                            .Select(p => Path.Combine(dir, p))).ToArray();
                }
                var size = files.Sum(path => new FileInfo(path).Length);
                progress?.Invoke($"target_shard={name}/{policy.Name}/{shard.Id} input_files={files.Length} input_bytes={size}");
                before += files.Length;
                bytesBefore += size;
                if (!rewriteSingleFile && files.Length < 2)
                {
                    foreach (var _ in SegmentReader.ScanOfflineBlocks(files[0])) { }
                    after += files.Length;
                    bytesAfter += size;
                    continue;
                }

                var drivePath = OperatingSystem.IsWindows() ? Path.GetPathRoot(files[0])! : dir;
                using var writer = new PackedWriter(dir, target, new DriveInfo(drivePath), recompressor,
                    cold: reencode && !queryBlockPoints.HasValue);
                using (var reader = new BlockSource())
                    PackShard(files, writer, reader, catalogBlockLimit, reencode || queryBlockPoints.HasValue,
                        queryBlockPoints: queryBlockPoints);

                writer.Finish();
                var packedSize = writer.Paths.Sum(path => new FileInfo(path).Length);
                // Size-oriented repacks never replace with a larger layout. The explicit
                // query-block mode trades additional headers for less decode amplification.
                if (!queryBlockPoints.HasValue && rewriteSingleFile &&
                    (packedSize > size || (packedSize == size && writer.Paths.Count >= files.Length)))
                {
                    foreach (var path in writer.Paths) File.Delete(path);
                    after += files.Length;
                    bytesAfter += size;
                    continue;
                }
                if (!manifest.ReplaceSegmentsInShard(name, policy.Name, shard.Id, files, writer.Paths))
                    throw new IOException($"shard disappeared while repacking: {name}/{policy.Name}/{shard.Id}");
                foreach (var path in files) File.Delete(path);
                shards++;
                after += writer.Paths.Count;
                bytesAfter += packedSize;
            }
        }

        // No retention pruning or tombstone retirement here. The copied catalog and tombstones
        // remain authoritative; compaction never drops historical points based on wall clock time.
        return new(shards, before, after, bytesBefore, bytesAfter);
    }

    internal sealed class BlockRecompressor
    {
        internal const int StatsBytes = 3 * sizeof(double) + sizeof(int);
        private const int BufferBytes = 4 * 1024 * 1024;
        private const int Quality = 6;
        private const int Window = 22;
        private readonly byte[] _decoded = new byte[BufferBytes];
        private readonly byte[] _compressed = new byte[BufferBytes];
        private readonly ArrayBufferWriter<byte> _column = new();

        public ReadOnlySpan<byte> Rewrite(ReadOnlySpan<byte> body, int headerLength, SegmentColumnMeta meta)
        {
            if (body.Length > BufferBytes ||
                (meta.TimestampCompression != BlockCompressionKind.Brotli && meta.ValueCompression != BlockCompressionKind.Brotli))
                return body;

            var payload = body[headerLength..^StatsBytes];
            var timestampLength = BinaryPrimitives.ReadInt32LittleEndian(payload);
            var timestamps = payload.Slice(sizeof(int), timestampLength);
            var valueBlock = payload[(sizeof(int) + timestampLength)..];
            var valueLength = BinaryPrimitives.ReadInt32LittleEndian(valueBlock);
            var values = valueBlock[sizeof(int)..];
            if (values.Length != valueLength)
                throw new InvalidDataException("invalid value payload length during repack");

            var newTimestamps = _compressed.AsSpan(0, timestampLength);
            var newValues = _compressed.AsSpan(timestampLength, valueLength);
            int tsSize = Compress(timestamps, newTimestamps, meta.TimestampCompression);
            int valueSize = Compress(values, newValues, meta.ValueCompression);
            if (tsSize == 0 && valueSize == 0)
                return body;

            _column.ResetWrittenCount();
            _column.Write(body[..headerLength]);
            WritePayload(tsSize == 0 ? timestamps : newTimestamps[..tsSize]);
            WritePayload(valueSize == 0 ? values : newValues[..valueSize]);
            _column.Write(body[^StatsBytes..]);
            return _column.WrittenSpan;
        }

        private int Compress(ReadOnlySpan<byte> source, Span<byte> destination, BlockCompressionKind compression)
        {
            // Only retune payloads that already use Brotli so readers keep the same decode path.
            if (compression != BlockCompressionKind.Brotli || source.Length <= 1)
                return 0;

            using var decoder = new BrotliDecoder();
            var status = decoder.Decompress(source, _decoded, out var consumed, out var decodedLength);
            if (status == OperationStatus.DestinationTooSmall)
                return 0;
            if (status != OperationStatus.Done || consumed != source.Length)
                throw new InvalidDataException("invalid Brotli payload during repack");

            return BrotliEncoder.TryCompress(_decoded.AsSpan(0, decodedLength), destination[..^1],
                out var written, Quality, Window) ? written : 0;
        }

        private void WritePayload(ReadOnlySpan<byte> payload)
        {
            BinaryPrimitives.WriteInt32LittleEndian(_column.GetSpan(sizeof(int)), payload.Length);
            _column.Advance(sizeof(int));
            _column.Write(payload);
        }
    }

    // Reuse the checked v4 block copy/short-block coalescing path for clean L2 history.
    internal static void PackCleanHistory(string[] files, PackedWriter writer, int pointBudget = ReencodePoints)
    {
        using var reader = new BlockSource();
        PackShard(files, writer, reader, MaxCatalogBlocks, reencode: true, coalescePoints: pointBudget);
    }

    private static void PackShard(string[] files, PackedWriter writer, BlockSource reader, int catalogBlockLimit, bool reencode,
        int coalescePoints = ReencodePoints, int? queryBlockPoints = null)
    {
        // If the per-shard catalog cannot fit, spill descriptors by series/field hash. All
        // blocks of the same field stay together; each bucket is processed in bounded memory.
        var catalog = new BlockCatalog(catalogBlockLimit);
        BinaryWriter[]? spill = null;
        string? spillDir = null;
        const int buckets = 64;

        void AddSpill(Input input)
        {
            var m = input.Block.Meta;
            var bucket = (int)((uint)HashCode.Combine(m.Measurement, m.TagsCanonical, m.Field) % buckets);
            var w = spill![bucket];
            w.Write(input.Precedence);
            w.Write(input.Block.Ordinal);
            w.Write(input.Block.Offset);
            w.Write(input.Block.Length);
            SegmentWriter.WriteMetadata(w, m);
        }

        try
        {
            for (var i = 0; i < files.Length; i++)
            foreach (var block in SegmentReader.ScanOfflineBlocks(files[i]))
            {
                var input = new Input(block, i);
                if (spill is null && catalog.TryAdd(input)) continue;
                if (spill == null)
                {
                    spillDir = Path.Combine(Path.GetDirectoryName(files[0])!, ".repack-blocks-" + Guid.NewGuid().ToString("N"));
                    Directory.CreateDirectory(spillDir);
                    spill = new BinaryWriter[buckets];
                    for (var b = 0; b < buckets; b++)
                        spill[b] = new BinaryWriter(File.Create(Path.Combine(spillDir, b.ToString("D2"))));
                    foreach (var previous in catalog.Groups.Values.SelectMany(x => x)) AddSpill(previous);
                    catalog = new BlockCatalog(catalogBlockLimit);
                }
                AddSpill(input);
            }
            if (spill == null)
            {
                WriteCatalog(catalog, writer, reader, reencode, queryBlockPoints ?? coalescePoints, queryBlockPoints.HasValue);
                return;
            }
            foreach (var w in spill) w.Dispose();
            spill = null;
            foreach (var path in Directory.EnumerateFiles(spillDir!).Order(StringComparer.Ordinal))
            {
                catalog = new BlockCatalog(catalogBlockLimit);
                using var r = new BinaryReader(File.OpenRead(path));
                while (r.BaseStream.Position < r.BaseStream.Length)
                {
                    var index = r.ReadInt32();
                    var ordinal = r.ReadInt32();
                    var offset = r.ReadInt64();
                    var length = r.ReadInt32();
                    var m = SegmentReader.ReadMetadataEntry(r);
                    if (!catalog.TryAdd(new Input(new Block(files[index], ordinal, offset, 0, length, m,
                            m.Kind == FieldKind.String), index)))
                        throw new IOException("a repack bucket exceeds the offline block-index budget");
                }
                WriteCatalog(catalog, writer, reader, reencode, queryBlockPoints ?? coalescePoints, queryBlockPoints.HasValue);
            }
        }
        finally
        {
            if (spill != null) foreach (var w in spill) w?.Dispose();
            if (spillDir != null) Directory.Delete(spillDir, recursive: true);
        }
    }

    private sealed class BlockCatalog(int blockLimit)
    {
        private long _bytes;
        private int _count;
        internal readonly Dictionary<(string M, string T, string F), List<Input>> Groups = [];

        internal bool TryAdd(Input input)
        {
            var m = input.Block.Meta;
            var size = 360L + 2L * (m.Measurement.Length + m.TagsCanonical.Length + m.Field.Length);
            if (_count >= blockLimit || _bytes + size > WorkingBytes) return false;
            _bytes += size;
            _count++;
            if (!Groups.TryGetValue((m.Measurement, m.TagsCanonical, m.Field), out var group))
                Groups[(m.Measurement, m.TagsCanonical, m.Field)] = group = [];
            group.Add(input);
            return true;
        }
    }

    private static void WriteCatalog(BlockCatalog catalog, PackedWriter writer, BlockSource reader, bool reencode,
        int pointBudget, bool splitForQueries)
    {
        foreach (var group in catalog.Groups.OrderBy(g => g.Key.M, StringComparer.Ordinal)
                     .ThenBy(g => g.Key.T, StringComparer.Ordinal).ThenBy(g => g.Key.F, StringComparer.Ordinal))
        {
            var blocks = group.Value;
            blocks.Sort(static (a, b) => a.Block.Meta.MinTime.CompareTo(b.Block.Meta.MinTime));
            var pending = new List<Block>();
            int pendingPoints = 0, pendingBytes = 0;

            void FlushPending()
            {
                if (pending.Count > 1)
                    ReencodeNonOverlapping(pending, pendingPoints, writer, reader, cold: !splitForQueries);
                else if (pending.Count == 1)
                    writer.Append(reader.Read(pending[0]), pending[0].Meta);
                pending.Clear();
                pendingPoints = 0;
                pendingBytes = 0;
            }

            for (int start = 0, end; start < blocks.Count; start = end)
            {
                var max = blocks[start].Block.Meta.MaxTime;
                end = start + 1;
                while (end < blocks.Count && blocks[end].Block.Meta.MinTime <= max)
                    max = Math.Max(max, blocks[end++].Block.Meta.MaxTime);

                if (end == start + 1)
                {
                    var block = blocks[start].Block;
                    if (splitForQueries && block.Meta.PointCount > pointBudget)
                    {
                        FlushPending();
                        SplitBlock(block, reader, writer, pointBudget);
                    }
                    else if (reencode && !block.StringPayload &&
                        block.Meta.PointCount <= pointBudget && block.Length <= ReencodeInputBytes)
                    {
                        if (pending.Count > 0 && (pending[0].Meta.Kind != block.Meta.Kind ||
                            pendingPoints + block.Meta.PointCount > pointBudget ||
                            pendingBytes + block.Length > ReencodeInputBytes ||
                            !NearEnough(pending[^1].Meta, block.Meta)))
                            FlushPending();
                        pending.Add(block);
                        pendingPoints += block.Meta.PointCount;
                        pendingBytes += block.Length;
                    }
                    else
                    {
                        FlushPending();
                        writer.Append(reader.Read(block), block.Meta);
                    }
                }
                else
                {
                    FlushPending();
                    MergeOverlap(blocks, start, end, reader, writer, splitForQueries ? pointBudget : MergePoints);
                }
            }
            FlushPending();
        }
    }

    private static bool NearEnough(SegmentColumnMeta a, SegmentColumnMeta b)
    {
        // Widening a block over a large sampling gap makes time-window pruning worse.
        // Decimal avoids timestamp subtraction overflow at either Int64 endpoint.
        var gap = (decimal)b.MinTime - a.MaxTime;
        var left = a.PointCount > 1 ? ((decimal)a.MaxTime - a.MinTime) / (a.PointCount - 1) : 0;
        var right = b.PointCount > 1 ? ((decimal)b.MaxTime - b.MinTime) / (b.PointCount - 1) : 0;
        return gap <= 4 * Math.Max(1, Math.Max(left, right));
    }

    private static void SplitBlock(Block block, BlockSource reader, PackedWriter writer, int pointBudget)
    {
        if (block.Meta.PointCount * 64L + block.Length > WorkingBytes)
            throw new IOException("block exceeds the offline re-encoding memory budget");
        var decoded = SegmentReader.DecodeOfflineBlock(block, reader.Read(block));
        if (block.StringPayload && decoded.Values.Sum(v => 2L * (v.String?.Length ?? 0))
            + block.Meta.PointCount * 64L + block.Length > WorkingBytes)
            throw new IOException("string block exceeds the offline re-encoding memory budget");
        for (var i = 1; i < decoded.Timestamps.Count; i++)
            if (decoded.Timestamps[i] <= decoded.Timestamps[i - 1])
                throw new InvalidDataException("unordered timestamps in segment block");
        for (var at = 0; at < decoded.Timestamps.Count; at += pointBudget)
        {
            var count = Math.Min(pointBudget, decoded.Timestamps.Count - at);
            writer.Append(decoded with
            {
                MinTime = decoded.Timestamps[at],
                MaxTime = decoded.Timestamps[at + count - 1],
                Timestamps = decoded.Timestamps.GetRange(at, count),
                Values = decoded.Values.GetRange(at, count),
                Stats = null
            });
        }
    }

    private static void ReencodeNonOverlapping(List<Block> blocks, int points, PackedWriter writer, BlockSource reader, bool cold)
    {
        var first = blocks[0].Meta;
        var timestamps = new List<long>(points);
        var values = new List<FieldValue>(points);
        var original = new List<byte[]>(blocks.Count);
        long oldBytes = 0;
        foreach (var block in blocks)
        {
            var raw = reader.Read(block);
            var decoded = SegmentReader.DecodeOfflineBlock(block, raw);
            original.Add(raw);
            oldBytes += raw.Length + PackedWriter.FooterEntryBytes(block.Meta);
            foreach (var ts in decoded.Timestamps)
            {
                if (timestamps.Count > 0 && ts <= timestamps[^1])
                    throw new InvalidDataException("unordered timestamps in segment block");
                timestamps.Add(ts);
            }
            values.AddRange(decoded.Values);
        }

        using var encoded = new MemoryStream();
        using var encoder = new BinaryWriter(encoded, Encoding.UTF8, leaveOpen: true);
        var meta = SegmentWriter.WriteColumn(encoder, new SegmentColumn(first.Measurement, first.TagsCanonical,
            first.Field, first.Kind, timestamps[0], timestamps[^1], timestamps, values), cold: cold);
        if (encoded.Length + PackedWriter.FooterEntryBytes(meta) < oldBytes)
        {
            writer.Append(encoded.GetBuffer().AsSpan(0, checked((int)encoded.Length)), meta);
        }
        else
        {
            for (int i = 0; i < blocks.Count; i++) writer.Append(original[i], blocks[i].Meta);
        }
    }

    private static void MergeOverlap(List<Input> blocks, int start, int end, BlockSource reader, PackedWriter writer, int pointBudget)
    {
        var first = blocks[start].Block.Meta;
        var kind = first.Kind;
        var timestamps = new List<long>(pointBudget);
        var values = new List<FieldValue>(pointBudget);
        long activeBytes = 0, outputBytes = 0;
        var queue = new PriorityQueue<(Input Input, SegmentColumn Column, int At, long Bytes), long>();

        void Flush()
        {
            if (timestamps.Count == 0) return;
            writer.Append(new SegmentColumn(first.Measurement, first.TagsCanonical, first.Field, kind,
                timestamps[0], timestamps[^1], timestamps, values));
            timestamps.Clear();
            values.Clear();
            outputBytes = 0;
        }

        for (var cursor = start; cursor < end || queue.Count > 0;)
        {
            while (cursor < end && (!queue.TryPeek(out _, out var next) || blocks[cursor].Block.Meta.MinTime <= next))
            {
                var input = blocks[cursor++];
                var b = input.Block;
                if (b.Meta.Kind != kind) throw new InvalidDataException("conflicting field types in overlapping blocks");
                var estimate = b.Meta.PointCount * 48L + b.Length;
                if (estimate + activeBytes > WorkingBytes)
                    throw new IOException("overlapping blocks exceed the offline memory budget");
                var col = SegmentReader.DecodeOfflineBlock(b, reader.Read(b));
                if (b.StringPayload) estimate += col.Values.Sum(v => 2L * (v.String?.Length ?? 0));
                activeBytes += estimate;
                if (activeBytes > WorkingBytes) throw new IOException("overlapping string blocks exceed the offline memory budget");
                queue.Enqueue((input, col, 0, estimate), col.Timestamps[0]);
            }
            if (!queue.TryPeek(out _, out var ts)) continue;
            FieldValue value = default;
            var latest = (-1, -1);
            while (queue.TryPeek(out _, out var at) && at == ts)
            {
                var item = queue.Dequeue();
                var precedence = (item.Input.Precedence, item.Input.Block.Ordinal);
                if (precedence.CompareTo(latest) >= 0)
                {
                    latest = precedence;
                    value = item.Column.Values[item.At];
                }
                if (item.At + 1 < item.Column.Timestamps.Count)
                {
                    var next = item.Column.Timestamps[item.At + 1];
                    if (next <= ts) throw new InvalidDataException("unordered timestamps in segment block");
                    queue.Enqueue((item.Input, item.Column, item.At + 1, item.Bytes), next);
                }
                else activeBytes -= item.Bytes;
            }
            timestamps.Add(ts);
            values.Add(value);
            outputBytes += 48 + 2L * (value.String?.Length ?? 0);
            if (timestamps.Count >= pointBudget || outputBytes >= 8L * 1024 * 1024) Flush();
        }
        Flush();
    }

    private sealed class BlockSource : IDisposable
    {
        private readonly Dictionary<string, FileStream> _open = new(StringComparer.Ordinal);

        public byte[] Read(Block block)
        {
            if (block.Length > WorkingBytes) throw new IOException("encoded block exceeds offline memory budget");
            if (!_open.TryGetValue(block.Path, out var file))
            {
                if (_open.Count == 64)
                {
                    var oldest = _open.First();
                    _open.Remove(oldest.Key);
                    oldest.Value.Dispose();
                }
                _open[block.Path] = file = new FileStream(block.Path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
            }
            file.Position = block.Offset;
            var buf = new byte[block.Length];
            file.ReadExactly(buf);
            return buf;
        }

        public void Dispose()
        {
            foreach (var file in _open.Values) file.Dispose();
            _open.Clear();
        }
    }

    // v4 writer with actual encoded lengths. Only one encoded block and the output footer
    // metadata are retained; CRC is streamed after patching the column count in the header.
    internal sealed class PackedWriter(string dir, long targetBytes, DriveInfo? drive, BlockRecompressor? recompressor, int level = 2, long? sequenceOverride = null, bool cold = false, Action<long>? onFileWritten = null) : IDisposable
    {
        private readonly List<SegmentColumnMeta> _metadata = [];
        private readonly byte[] _crcBuffer = new byte[128 * 1024];
        private long _footerBytes;
        private FileStream? _file;
        private BinaryWriter? _binary;
        private string? _path;
        internal List<string> Paths { get; } = [];

        public void Append(SegmentColumn column)
        {
            using var stream = new MemoryStream();
            using var writer = new BinaryWriter(stream, Encoding.UTF8, leaveOpen: true);
            var meta = SegmentWriter.WriteColumn(writer, column, cold);
            Append(stream.GetBuffer().AsSpan(0, (int)stream.Length), meta);
        }

        internal static long FooterEntryBytes(SegmentColumnMeta meta) =>
            65L + Encoding.UTF8.GetByteCount(meta.Measurement) +
            Encoding.UTF8.GetByteCount(meta.TagsCanonical) + Encoding.UTF8.GetByteCount(meta.Field);

        public void Append(ReadOnlySpan<byte> body, SegmentColumnMeta meta)
        {
            var footerSize = FooterEntryBytes(meta);
            // The footer entry stores the same metadata as the body header plus the trailing stats.
            if (recompressor != null)
                body = recompressor.Rewrite(body, (int)footerSize - BlockRecompressor.StatsBytes, meta);
            if (_metadata.Count > 0 && _file!.Position + body.Length + _footerBytes + footerSize + 28 > targetBytes)
                Finish();
            if (_file == null)
            {
                // Leave a safety reserve while the current shard's source files are still present.
                if (drive != null && drive.AvailableFreeSpace < Math.Max(targetBytes, body.Length) + 128L * 1024 * 1024)
                    throw new IOException("insufficient free disk space to repack shard");
                var sequence = sequenceOverride ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                _path = Path.Combine(dir, $"l{level}-{sequence}-{Guid.NewGuid():N}.seg");
                _file = new FileStream(_path + ".tmp", FileMode.CreateNew, FileAccess.ReadWrite, FileShare.None, 128 * 1024);
                _binary = new BinaryWriter(_file, Encoding.UTF8, leaveOpen: true);
                _binary.Write(0x4D545344u);
                _binary.Write((byte)4);
                _binary.Write(0);
            }
            _binary!.Write(body);
            _metadata.Add(meta);
            _footerBytes += footerSize;
        }

        public void Finish()
        {
            if (_file == null) return;
            var file = _file;
            var writer = _binary!;
            var path = _path!;
            var footerAt = file.Position;
            writer.Write(0x4D455441u);
            writer.Write(_metadata.Count);
            foreach (var meta in _metadata) SegmentWriter.WriteMetadata(writer, meta);
            writer.Write(footerAt);
            writer.Write(checked((int)(file.Position - footerAt - 8)));
            writer.Write(0x4D455446u);
            var length = file.Position;
            file.Position = 5;
            writer.Write(_metadata.Count);
            writer.Flush();
            file.Position = 0;
            var crc = IncrementalCrc32.Create();
            while (length > 0)
            {
                var count = (int)Math.Min(_crcBuffer.Length, length);
                file.ReadExactly(_crcBuffer.AsSpan(0, count));
                crc.Append(_crcBuffer.AsSpan(0, count));
                length -= count;
            }
            writer.Write(crc.GetResult());
            file.Flush(flushToDisk: true);
            writer.Dispose();
            file.Dispose();
            File.Move(path + ".tmp", path);
            Paths.Add(path);
            _path = null;
            _file = null;
            _binary = null;
            _metadata.Clear();
            _footerBytes = 0;
            onFileWritten?.Invoke(new FileInfo(path).Length);
        }

        public void Dispose()
        {
            _binary?.Dispose();
            _file?.Dispose();
            if (_path != null) File.Delete(_path + ".tmp");
        }
    }
}
