using System.Runtime.InteropServices;
using Microsoft.Extensions.Logging;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Protocol;

namespace MiniInflux.Net10.Storage;

public class TsdbEngine : IDisposable
{
    public sealed record SegmentMetadataQueryResult(List<SegmentColumnMeta> Metas, int FooterHits, int FullReads);
    public sealed record DescendingSeriesReadResult(List<Point> Points, int SegmentColumnsRead, int PointsMaterialized, string? LimitPushdownStopReason);
    public sealed record DescendingFieldReadResult(List<long> Timestamps, List<FieldValue> Values, int SegmentColumnsRead, string? LimitPushdownStopReason);
    public sealed record DescendingFieldsReadResult(List<long> Timestamps, List<FieldValue?[]> Rows, int SegmentColumnsRead, string? LimitPushdownStopReason);

    private sealed record BufferedPoint(CompactPoint Compact, SeriesDescriptor Series, WalPosition Position, SeriesKey SeriesKey, long Seq)
    {
        public Point ToPoint(HashSet<string>? requestedFields = null) =>
            Compact.ToPoint(Series, requestedFields);
    }

    // Immutable snapshot of a buffer generation handed off to a background flush. Writers keep
    // appending to a fresh active generation while this one is encoded outside the write lock; on
    // success it is retired as a whole (no per-point scan, no series-index rebuild). Reads consult
    // both the active generation and any in-flight flushing generation so LWW semantics hold.
    private sealed class FlushGeneration
    {
        public List<BufferedPoint> Points = [];
        public Dictionary<SeriesKey, List<BufferedPoint>> BySeries = new();
        public WalPosition ReplayFloor;
        public long MinTimestamp;
        public long MaxTimestamp;
        public long SnapshotBytes;
        public Task Task = Task.CompletedTask;
    }

    private struct PendingPoint(Point point, SeriesKey seriesKey)
    {
        public Point Point = point;
        public readonly SeriesKey SeriesKey = seriesKey;
        public bool Cloned;
        public int SeriesIndex;
    }

    private sealed record IndexedSegmentMetadata(List<SegmentColumnMeta> Metas, bool UsedFooter);
    private sealed record CachedSegmentMetadata(List<SegmentColumnMeta> Metas, bool UsedFooter, long Bytes)
    {
        public volatile bool Indexed;
        public string? IndexedDbRp;
    }

    private readonly string _root;
    private readonly WalManager _wal;
    private readonly StorageHealth _health = new();
    private readonly SchemaRegistry _schema;
    private readonly Manifest _manifest;
    private readonly ShardManager _shards;
    private readonly TombstoneStore _tombstones;
    private readonly Compactor _compactor;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, ReaderWriterLockSlim> _locks = new(StringComparer.Ordinal);
    private readonly ReaderWriterLockSlim _globalLock = new();
    // DROP retention policy pauses writes across its flush/delete/catalog sequence so no writer
    // can append data after the RP buffer has been drained but before the RP is removed.
    private readonly ReaderWriterLockSlim _writeCatalogGate = new();
    // Serializes WAL append + buffer-floor publication against checkpoint advancement. Writes take
    // the read side (they can proceed concurrently); checkpoint takes the write side and therefore
    // never observes a WAL record that has been appended but whose replay floor is not visible yet.
    private readonly ReaderWriterLockSlim _walAppendGate = new();
    // ponytail: global concurrency gate for slow read paths. Without it, N concurrent slow queries each
    // spawn up to 8 reader threads, exhausting the thread pool so *every* query times out together.
    private readonly SemaphoreSlim _queryGate;
    private readonly int _readDecodeParallelism;
    private readonly SegmentPublicationGate _segmentPublication = new();

    /// <summary>Keep compaction inputs and metadata stable until the read is disposed.</summary>
    public IDisposable AcquireSegmentRead(CancellationToken cancellationToken = default) =>
        _segmentPublication.Read(cancellationToken);

    // Only independent entry points use publisher-priority admission. Nested reads
    // within an existing lease retain the non-blocking admission contract.
    internal IDisposable AcquireQuerySegmentRead(CancellationToken cancellationToken = default) =>
        _segmentPublication.Read(cancellationToken, fairAdmission: true);
    // ponytail: per-query materialization budget. ReadAllPoints enforces this *while* reading segments
    // (not just after, as the QueryExecutor layer does) so a huge LIMIT-less query cannot blow up the
    // process heap before the executor's post-hoc memory check ever runs.
    private readonly long _maxQueryMemoryBytes;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, CachedSegmentMetadata> _segmentMetadataCache = new(StringComparer.OrdinalIgnoreCase);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<(string DbRp, string Measurement, string Tags), System.Collections.Concurrent.ConcurrentDictionary<string, IndexedSegmentMetadata>> _segmentMetadataBySeries = new();
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _segmentMetadataIndexReady = new(StringComparer.Ordinal);
    // A capped admission must never advertise an incomplete series index as
    // complete. Keep already admitted immutable files until normal compaction
    // or catalog invalidation; large RPs fall back to footer reads.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _segmentMetadataIndexIncomplete = new(StringComparer.Ordinal);
    private readonly object _segmentMetadataBudgetGate = new();
    private readonly long _maxSegmentMetadataCacheBytes;
    private long _segmentMetadataCacheBytes;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, List<BufferedPoint>> _buf = new(StringComparer.Ordinal);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, Dictionary<SeriesKey, List<BufferedPoint>>> _bufBySeries = new(StringComparer.Ordinal);
    // Bounds are maintained under the same per-RP lock as the list. Keep the
    // generation identity so a missing/stale entry can only disable pruning.
    private sealed record BufferTimeBounds(List<BufferedPoint> Points, int Count, long Min, long Max);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, BufferTimeBounds> _bufferTimeBounds = new(StringComparer.Ordinal);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, WalPosition> _bufferReplayFloors = new(StringComparer.Ordinal);
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, long> _lastBufferWriteTicks = new(StringComparer.Ordinal);
    private readonly int _threshold;
    private readonly long _flushColdTicks;
    private readonly long _maxSegmentFileBytes;
    private readonly long _minSegmentFileBytes;
    private readonly double _segmentFillRatio;
    private readonly long _maxSeriesPerDb;
    private readonly long _maxBufferPoints;
    private readonly long _maxBufferBytes;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, HashSet<SeriesKey>> _seriesKeys = new(StringComparer.Ordinal);
    // Guards every read/write of the per-database HashSet values above. ConcurrentDictionary only
    // protects the map itself; without this gate concurrent writers can corrupt the sets (missed
    // inserts or dropped series), which used to skip manifest index updates for new series.
    private readonly object _seriesKeysGate = new();
    // Databases/rps whose manifest entries and directories were already ensured this session.
    // Skips the per-write-batch manifest lock + Directory.CreateDirectory syscall.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, byte> _ensuredDbRp = new(StringComparer.Ordinal);
    private long _bufferedPointCount;
    private long _bufferedByteCount;
    // Monotonic sequence stamped on buffered points so an in-flight async flush can identify
    // exactly its snapshot points later, even if DROP paths removed some of them meanwhile.
    private long _bufferSeq;
    // Per (db|rp) in-flight background flush. While present, the write path keeps appending to
    // the buffer instead of flushing synchronously — segment encoding/CRC/fsync no longer stall
    // writers. Points stay in the buffer (and WAL) until the flush completes, so reads keep
    // seeing them and crash recovery is unaffected.
    private readonly long _minFreeDiskBytes;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, Task> _flushInFlight = new(StringComparer.Ordinal);
    // Bounds concurrent background flushes so a burst of writes across many (db|rp) keys cannot
    // saturate the disk or thread pool. Flush is disk-bound; a small fixed cap is enough.
    private readonly SemaphoreSlim _flushConcurrencyGate = new(Math.Min(Environment.ProcessorCount, 4));
    // Immutable flushing generation per (db|rp), swapped with the active buffer under the write
    // lock, encoded outside the lock, and retired as a whole on success.
    private readonly System.Collections.Concurrent.ConcurrentDictionary<string, FlushGeneration> _flushing = new(StringComparer.Ordinal);
    // Points/bytes currently held by in-flight async flush snapshots. They stay in the buffer
    // (and thus in _bufferedPointCount/_bufferedByteCount) until the flush publishes, so these
    // counters let observability split "active buffer" from "snapshot being encoded".
    private long _flushSnapshotPointCount;
    private long _flushSnapshotByteCount;
    private readonly LastValueCache _lastValueCache;
    private Timer? _rpExpiryTimer;
    private Timer? _compactionTimer;
    private Timer? _flushTimer;
    private readonly (int Retention, int Compaction, int Flush) _maintenanceIntervals;
    private int _maintenanceStarted;

    public TsdbEngine(string rootPath, int flushThreshold = 50000,
        long maxWalFileBytes = 16 * 1024 * 1024, bool walFsync = true, int walFsyncIntervalMs = 1000,
        int rpCheckIntervalMs = 60000, long maxSeriesPerDb = 10_000_000, int maxFieldsPerMeasurement = 1024,
        int flushIntervalMs = 5000, long maxBufferPoints = 1_000_000, long maxBufferBytes = 0, int compactionIntervalMs = 30000,
        int flushColdDurationMs = 600_000, long compactionTargetBytes = 512L * 1024 * 1024,
        int maxConcurrentQueries = 0,
        long maxQueryMemoryBytes = 0,
        long maxSegmentFileBytes = 0,
        long minSegmentFileBytes = 0,
        double segmentFillRatio = 0.5,
        long compactionMaxWriteBytesPerSecond = 0,
        long minFreeDiskBytes = 0,
        int lastValueCacheMaxEntries = 0,
        ILogger? logger = null,
        bool walSyncOnWrite = false,
        bool deferMaintenance = false,
        int compactionBlockPoints = 8192,
        int readDecodeParallelism = 1, long maxSegmentMetadataCacheBytes = 256L << 20)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(maxSegmentMetadataCacheBytes);
        _maxSegmentMetadataCacheBytes = maxSegmentMetadataCacheBytes;
        ArgumentOutOfRangeException.ThrowIfLessThan(readDecodeParallelism, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(readDecodeParallelism, 8);
        _readDecodeParallelism = readDecodeParallelism;
        ArgumentOutOfRangeException.ThrowIfLessThan(compactionBlockPoints, 256);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(compactionBlockPoints, 8192);
        _root = rootPath; _threshold = flushThreshold; _maxSeriesPerDb = maxSeriesPerDb; _maxBufferPoints = maxBufferPoints; _maxBufferBytes = maxBufferBytes;
        _lastValueCache = new LastValueCache(lastValueCacheMaxEntries);
        _queryGate = new SemaphoreSlim(maxConcurrentQueries > 0 ? maxConcurrentQueries : Math.Min(Environment.ProcessorCount, 8), int.MaxValue);
        _maxQueryMemoryBytes = maxQueryMemoryBytes > 0 ? maxQueryMemoryBytes : 512L * 1024 * 1024;
        _maxSegmentFileBytes = maxSegmentFileBytes > 0 ? maxSegmentFileBytes : 512L * 1024 * 1024;
        _minSegmentFileBytes = minSegmentFileBytes > 0 ? minSegmentFileBytes : 0;
        _minFreeDiskBytes = minFreeDiskBytes;
        _health.SetDiskSpaceProbe(
            () => new DriveInfo(Path.GetPathRoot(Path.GetFullPath(_root))!).AvailableFreeSpace,
            minFreeDiskBytes);
        // ponytail: tail-merge ratio. When the remaining pending points fit under
        // (maxSegmentFileBytes * segmentFillRatio), they are merged into the current file instead of
        // being split off into a tiny trailing .seg. This caps the file count on HDD/network storage
        // without forcing exact size alignment. Clamped to (0,1]; 1 means "always split at the cap"
        // (old strict behavior).
        _segmentFillRatio = segmentFillRatio is > 0 and <= 1 ? segmentFillRatio : 0.5;
        _flushColdTicks = TimeSpan.FromMilliseconds(Math.Max(0, flushColdDurationMs)).Ticks;
        Directory.CreateDirectory(_root);
        _wal = new WalManager(Path.Combine(_root, "wal"), maxWalFileBytes, walFsync, walFsyncIntervalMs, _health, walSyncOnWrite);
        _manifest = new Manifest(_root, logger);
        _schema = new SchemaRegistry(_root, maxFieldsPerMeasurement);
        _shards = new ShardManager(_root, _manifest);
        _tombstones = new TombstoneStore(_root, _health);
        _compactor = new Compactor(_manifest, _shards, _tombstones, _schema,
            maxL0Segments: 6, maxL1Segments: 3,                    // 更积极的segment数量阈值
            maxL0Bytes: compactionTargetBytes, maxL1Bytes: compactionTargetBytes,
            minFilesPerCompaction: 2, maxPassesPerRun: 12,        // 更多合并轮次
            health: _health,
            maxSegmentFileBytes: _maxSegmentFileBytes,
            segmentFillRatio: _segmentFillRatio,
            maxWriteBytesPerSecond: compactionMaxWriteBytesPerSecond,
            inFlightFlushMinTs: GetInFlightFlushMinTs,
            beginPublish: () => _segmentPublication.Publish(),
            mergedColumnPointBudget: compactionBlockPoints,
            segmentsReplaced: InvalidateCompactedSegments);
        _maintenanceIntervals = (rpCheckIntervalMs, compactionIntervalMs, flushIntervalMs);
        if (!deferMaintenance) StartMaintenance();
    }

    public void StartMaintenance()
    {
        if (Interlocked.Exchange(ref _maintenanceStarted, 1) != 0) return;
        var (rpCheckIntervalMs, compactionIntervalMs, flushIntervalMs) = _maintenanceIntervals;
        if (rpCheckIntervalMs > 0) _rpExpiryTimer = new Timer(_ => CleanupExpiredShards(), null, rpCheckIntervalMs, rpCheckIntervalMs);
        if (compactionIntervalMs > 0) _compactionTimer = new Timer(_ => RunCompaction(), null, compactionIntervalMs, compactionIntervalMs);
        if (flushIntervalMs > 0) _flushTimer = new Timer(_ => PeriodicFlush(), null, flushIntervalMs, flushIntervalMs);
    }

    public RecoveryResult Recover()
    {
        var result = new RecoveryResult();
        var timer = System.Diagnostics.Stopwatch.StartNew();

        // Phase 1: Replay WAL records into buffer with schema validation.
        // Records are grouped per (db, rp) first so each group acquires the global + per-key locks
        // once instead of once per point — a large WAL previously made startup O(points x locks).
        // Append order within a group is preserved, which is all the buffer's seq/dedup logic needs.
        var walGroups = new Dictionary<(string Db, string Rp), List<WalReplayPoint>>();
        var walDatabases = new HashSet<string>(StringComparer.Ordinal);
        foreach (var replayPoint in _wal.ReplayWithPositions())
        {
            result.WalRecordsReplayed++;
            if (walDatabases.Add(replayPoint.Db)) CreateDatabase(replayPoint.Db);
            var groupKey = (replayPoint.Db, replayPoint.Rp);
            if (!walGroups.TryGetValue(groupKey, out var group)) walGroups[groupKey] = group = [];
            group.Add(replayPoint);
        }

        foreach (var ((db, rp), records) in walGroups)
        {
            var validPoints = new List<BufferedPoint>(records.Count);
            foreach (var replayPoint in records)
            {
                // Validate schema for replayed points (skip conflicting records instead of aborting startup)
                try
                {
                    _schema.ValidateAndRegister(db, replayPoint.Point.Measurement, [replayPoint.Point]);
                    var seriesKey = SeriesKey.From(replayPoint.Point);
                    var desc = replayPoint.Point.ToSeriesDescriptor();
                    var compact = replayPoint.Point.ToCompactPoint(0, desc);
                    validPoints.Add(new BufferedPoint(compact, desc, replayPoint.Position, seriesKey, Interlocked.Increment(ref _bufferSeq)));
                }
                catch (FieldConflictException) { result.SchemaConflictsSkipped++; }
            }

            if (validPoints.Count == 0) continue;

            List<SeriesKey> newSeriesKeys;
            _globalLock.EnterWriteLock();
            try
            {
                var key = K(db, rp);
                var lk = GetLock(key, alreadyHoldingGlobalWrite: true);
                lk.EnterWriteLock();
                try
                {
                    if (!_buf.TryGetValue(key, out var list)) { list = []; _buf[key] = list; }
                    AddBufferedPoints(key, list, validPoints); newSeriesKeys = TrackSeriesKeys(db, validPoints);
                    _lastBufferWriteTicks[key] = DateTime.UtcNow.Ticks;
                    UpdateBufferReplayFloor(key, list);
                }
                finally { lk.ExitWriteLock(); }
            }
            finally { _globalLock.ExitWriteLock(); }

            // WAL-only series must be visible to SHOW SERIES / tag lookups before the first flush,
            // exactly like series added through the live write path.
            if (newSeriesKeys.Count > 0)
                _manifest.UpdateIndexes(db, newSeriesKeys
                    .Select(k => (k.Measurement, k.TagsCanonical, ParseTags(k.TagsCanonical)))
                    .ToList());
        }

        result.WalReplayMilliseconds = timer.Elapsed.TotalMilliseconds;
        timer.Restart();

        // Build the complete index before serving traffic, but add each distinct series/field only
        // once per database; weeks of history typically repeat the same identities in every block.
        foreach (var db in _manifest.ListDatabases())
        {
            var recoveredSeries = new HashSet<SeriesKey>();
            var recoveredFields = new Dictionary<string, Dictionary<string, FieldKind>>(StringComparer.Ordinal);
            var strings = new SegmentReader.FooterStrings();
            var incompleteRps = new HashSet<string>(StringComparer.Ordinal);
            foreach (var (shardRp, shard) in _manifest.GetAllShards(db))
            {
                var shardDir = _shards.ShardDir(db, shardRp, shard.Id);
                if (!Directory.Exists(shardDir)) continue;
                var registered = new HashSet<string>(shard.SegmentFiles, StringComparer.Ordinal);

                foreach (var segFile in Directory.EnumerateFiles(shardDir, "*.seg"))
                {
                    result.SegmentsScanned++;
                    try
                    {
                        var read = SegmentReader.ReadMetadataWithInfo(segFile, strings);
                        if (read.UsedFooter) result.FooterSegments++;
                        Interlocked.Increment(ref _metadataCacheMisses);
                        if (!PublishSegmentMetadata(db, shardRp, segFile, read.Metadata, read.UsedFooter))
                            incompleteRps.Add(shardRp);
                        foreach (var m in read.Metadata)
                        {
                            recoveredSeries.Add(new SeriesKey(m.Measurement, m.TagsCanonical));
                            if (!recoveredFields.TryGetValue(m.Measurement, out var fields))
                                recoveredFields[m.Measurement] = fields = new(StringComparer.Ordinal);
                            fields.TryAdd(m.Field, m.Kind);
                        }

                        // The disk scan still finds a segment published just before a crash; avoid
                        // searching the manifest's shard list for each already registered segment.
                        if (!registered.Contains(Path.GetFileName(segFile)))
                            _manifest.AddSegmentToShard(db, shardRp, shard.Id, segFile);
                    }
                    catch (Exception ex) when (ex is InvalidDataException or IOException)
                    {
                        if (SegmentReader.IsQuarantined(segFile))
                            result.SegmentsCorrupted++;
                        else
                            incompleteRps.Add(shardRp); // retry transient errors when queried
                    }
                }
            }

            lock (_seriesKeysGate)
            {
                if (!_seriesKeys.TryGetValue(db, out var keys)) _seriesKeys[db] = recoveredSeries;
                else keys.UnionWith(recoveredSeries);
            }
            _manifest.UpdateIndexes(db, recoveredSeries.Select(s => (s.Measurement, s.TagsCanonical, ParseTags(s.TagsCanonical))));
            foreach (var (measurement, fields) in recoveredFields)
                _schema.RecoverFromSegments(db, measurement, fields.Select(f => (f.Key, f.Value)));
            foreach (var rp in _manifest.ListRetentionPolicies(db))
                if (!incompleteRps.Contains(rp.Name))
                    TryMarkMetadataIndexReady(K(db, rp.Name));
        }

        _schema.SaveIfDirty();
        result.SegmentRecoveryMilliseconds = timer.Elapsed.TotalMilliseconds;
        return result;
    }

    public Task WriteAsync(string db, string rp, List<Point> pts) => WriteInternalAsync(db, rp, pts);

    // Synchronous write path for callers that already run on a worker thread (e.g. SELECT ... INTO
    // inside the query executor). WriteInternalCore performs no real async I/O and always returns a
    // completed task, so this avoids the sync-over-async anti-pattern without duplicating logic.
    public void Write(string db, string rp, List<Point> pts) => WriteInternalAsync(db, rp, pts).GetAwaiter().GetResult();

    public virtual Task WriteInternalAsync(string db, string rp, List<Point> pts)
    {
        _writeCatalogGate.EnterReadLock();
        try
        {
            return WriteInternalCore(db, rp, pts);
        }
        finally
        {
            _writeCatalogGate.ExitReadLock();
        }
    }

    private Task WriteInternalCore(string db, string rp, List<Point> pts)
    {
        WriteInternal(db, rp, pts);
        return Task.CompletedTask;
    }

    private void WriteInternal(string db, string rp, List<Point> pts)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rp);
        if (!_health.WriteAvailable)
            throw new IOException("write path is unavailable after a WAL persistence failure");
        if (!_health.IsDiskSpaceSufficient())
            throw new DiskSpaceExceededException($"insufficient disk space: below the configured minimum of {_minFreeDiskBytes} bytes");
        // EnsureDatabase/EnsureRp/CreateDirectory are idempotent; do them once per (db,rp) per
        // session instead of on every write batch.
        var key = K(db, rp);
        if (_ensuredDbRp.TryAdd(key, 0))
        {
            CreateDatabase(db);
            _manifest.EnsureRp(db, rp);
            Directory.CreateDirectory(Path.Combine(_root, "db", db, rp));
        }
        
        // 提前过滤掉重复点，减少不必要的处理
        var pending = DeduplicateWritePoints(pts);
        if (pending.Count == 0) return;
        
        var writePoints = pending.Count == pts.Count ? pts : MaterializePendingPoints(pending);
        ValidateSchema(db, writePoints);

        // Build the compact batch (shared series descriptors + per-point value arrays, with per-series
        // field unions) once and feed it to both the WAL and the memory buffer, so series derivation
        // and field-union computation happen a single time instead of twice.
        var (compactPoints, seriesDescs, latestBySeries) = BuildCompactBatch(pending);

        // Use per-db|rp lock only; the global lock is no longer needed for writes because
        // _locks is a ConcurrentDictionary and _seriesKeys/_bufferedPointCount are updated under the per-key lock.
        var lk = GetLock(key);
        using (WriteDiagnostics.Measure(WriteDiagnostics.Stage.WriteLockWait))
            lk.EnterWriteLock();
        try
        {
            using var writeTiming = WriteDiagnostics.Measure(WriteDiagnostics.Stage.WriteLocked);
            // Cardinality check inside the write lock to avoid a TOCTOU race.
            CheckCardinalityLocked(db, latestBySeries);
            // CheckBufferLimit inside the lock to prevent concurrent writes from exceeding limits.
            CheckBufferLimit(compactPoints);
            
            // 优化的写入批处理：更大的写入批次减少WAL开销
            List<BufferedPoint> list;
            _walAppendGate.EnterReadLock();
            try
            {
                var walPosition = _wal.AppendBatch(db, rp, compactPoints, seriesDescs);
                if (!_buf.TryGetValue(key, out var existing))
                {
                    existing = [];
                    _buf[key] = existing;
                }
                list = existing;

                // 批量添加写入点，减少锁持有时间内的操作
                AddWrittenPoints(db, key, list, pending, compactPoints, seriesDescs, latestBySeries, walPosition);
                _lastBufferWriteTicks[key] = DateTime.UtcNow.Ticks;
                UpdateBufferReplayFloor(key, list);
            }
            finally { _walAppendGate.ExitReadLock(); }
            
            // 基于大小而不仅仅是计数的flush触发器。
            // ponytail: use the incrementally-maintained _bufferedByteCount instead of re-summing the
            // whole buffer list on every write batch (O(N) per write when MaxBufferBytes > 0).
            if (list.Count >= _threshold ||
                (_maxBufferBytes > 0 && Interlocked.Read(ref _bufferedByteCount) >= _maxBufferBytes * 0.8))
            {
                // Double-buffered async flush: snapshot the buffer and let a background task do
                // the encode/CRC/fsync work, so writers no longer stall for the whole segment
                // write. If a flush is already draining this key we simply keep appending; the
                // maxBufferPoints limit provides backpressure if disk can't keep up.
                TryScheduleAsyncFlush(db, rp, key, list);
            }
        }
        finally { lk.ExitWriteLock(); }
    }

    private static List<Point> MaterializePendingPoints(List<PendingPoint> pending)
    {
        var points = new List<Point>(pending.Count);
        foreach (var p in pending)
            points.Add(p.Point);
        return points;
    }

    private void ValidateSchema(string db, List<Point> pts)
    {
        if (pts.Count == 0) return;
        var measurement = pts[0].Measurement;
        for (var i = 1; i < pts.Count; i++)
        {
            if (pts[i].Measurement == measurement) continue;
            foreach (var group in pts.GroupBy(p => p.Measurement))
                _schema.ValidateAndRegister(db, group.Key, group);
            return;
        }

        _schema.ValidateAndRegister(db, measurement, pts);
    }

    private static List<PendingPoint> DeduplicateWritePoints(List<Point> pts)
    {
        if (pts.Count == 0) return [];

        var pending = new List<PendingPoint>(pts.Count);
        var first = pts[0];
        pending.Add(new PendingPoint(first, FastSeriesKey(first)));
        if (pts.Count == 1) return pending;

        var strictlyIncreasingTimestamps = true;
        var nonDecreasingTimestamps = true;
        var lastTimestamp = first.TimestampNs;
        for (var i = 1; i < pts.Count; i++)
        {
            var point = pts[i];
            if (point.TimestampNs <= lastTimestamp) strictlyIncreasingTimestamps = false;
            if (point.TimestampNs < lastTimestamp) nonDecreasingTimestamps = false;
            lastTimestamp = point.TimestampNs;
            pending.Add(new PendingPoint(point, FastSeriesKey(point)));
        }

        if (strictlyIncreasingTimestamps) return pending;

        // In timestamp-ordered telemetry, repeated timestamps across different series are
        // common. Only tied groups can contain duplicates; keep the scratch map scoped to
        // one group. Unordered input still uses a batch-wide map.
        var rows = CollectionsMarshal.AsSpan(pending);
        var written = 0;
        if (nonDecreasingTimestamps)
        {
            Dictionary<SeriesKey, int>? tied = null;
            for (var i = 0; i < rows.Length;)
            {
                var end = i + 1;
                var timestamp = rows[i].Point.TimestampNs;
                while (end < rows.Length && rows[end].Point.TimestampNs == timestamp) end++;
                if (end == i + 1)
                {
                    rows[written++] = rows[i++];
                    continue;
                }
                tied ??= new();
                for (; i < end; i++)
                {
                    var candidate = rows[i];
                    ref var existing = ref CollectionsMarshal.GetValueRefOrAddDefault(tied, candidate.SeriesKey, out var found);
                    if (found) MergePendingPoint(ref rows[existing], candidate.Point);
                    else
                    {
                        existing = written;
                        rows[written++] = candidate;
                    }
                }
                tied.Clear();
            }
        }
        else
        {
            var map = new Dictionary<(SeriesKey, long), int>();
            for (var i = 0; i < rows.Length; i++)
            {
                var candidate = rows[i];
                var key = (candidate.SeriesKey, candidate.Point.TimestampNs);
                ref var existing = ref CollectionsMarshal.GetValueRefOrAddDefault(map, key, out var found);
                if (found) MergePendingPoint(ref rows[existing], candidate.Point);
                else
                {
                    existing = written;
                    rows[written++] = candidate;
                }
            }
        }

        if (written < pending.Count)
            pending.RemoveRange(written, pending.Count - written);
        return pending;
    }

    private static void MergePendingPoint(ref PendingPoint existing, Point incoming)
    {
        if (!existing.Cloned)
        {
            existing.Point = new Point
            {
                Measurement = existing.Point.Measurement,
                Tags = existing.Point.Tags,
                Fields = new Dictionary<string, FieldValue>(existing.Point.Fields, StringComparer.Ordinal),
                TimestampNs = existing.Point.TimestampNs,
                TagsCanonical = existing.Point.TagsCanonical
            };
            existing.Cloned = true;
        }
        foreach (var field in incoming.Fields)
            existing.Point.Fields[field.Key] = field.Value;
    }

    /// <summary>
    /// Fast SeriesKey creation: skip tag sorting when TagsCanonical is already set by the parser.
    /// </summary>
    private static SeriesKey FastSeriesKey(Point p)
    {
        // LineProtocolParser pre-computes TagsCanonical when tags are already sorted.
        // Only fall back to SeriesKey.From (which sorts) when canonical form is not available.
        if (p.TagsCanonical != null)
            return new SeriesKey(p.Measurement, p.TagsCanonical);
        return SeriesKey.From(p);
    }

    private static string QuerySeriesIdentity(Point point)
    {
        var tags = SeriesKey.From(point).TagsCanonical;
        if (tags.Length == 0
            && point.Fields.TryGetValue("tag", out var legacyTag)
            && legacyTag.Kind == FieldKind.String)
            return $"tag={legacyTag.String}";
        return tags;
    }

    public void CreateDatabase(string db)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        _manifest.EnsureDatabase(db);
        _manifest.EnsureRp(db, "autogen");
        Directory.CreateDirectory(Path.Combine(_root, "db", db, "autogen"));
    }

    public void CreateDatabaseWithRp(string db, long durationNs, long shardDurationNs, int replication, string rpName)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rpName);
        if (_manifest.HasDatabase(db)) return;
        _manifest.EnsureDatabase(db);
        _manifest.EnsureRpWithDuration(db, rpName, durationNs, shardDurationNs, replication, isDefault: true);
        Directory.CreateDirectory(Path.Combine(_root, "db", db, rpName));
    }

    /// <summary>
    /// Forget the cached "database/rp ensured" marker, e.g. after DROP RETENTION POLICY, so the
    /// next write re-creates the manifest entry and directory.
    /// </summary>
    public void InvalidateEnsuredDbRp(string db, string rp) => _ensuredDbRp.TryRemove(K(db, rp), out _);

    public IReadOnlyList<string> ListDatabases() => _manifest.ListDatabases();

    public string GetDefaultRpName(string db) => _manifest.GetDefaultRp(db).Name;
    public IReadOnlyList<string> ListSeries(string db, string? measurement) => _manifest.GetSeries(db, measurement);
    public int GetMeasurementCardinality(string db) => _manifest.ListMeasurements(db).Count;
    public int GetTagValueCardinality(string db, string? measurement, string? tagKey) => _manifest.GetTagValueCardinality(db, measurement, tagKey);

    /// <summary>
    /// Deduplicate and merge buffered + segment points by (measurement, seriesIdentity, timestamp),
    /// keeping buffered writes as the last-write-wins source. Returns points ordered by timestamp
    /// ascending. When <paramref name="limit"/> is provided, stops collecting once reached so a
    /// <c>LIMIT</c> no longer forces a full scan of every segment (ponytail).
    /// </summary>
    private List<Point> MergeAndDeduplicate(IEnumerable<Point> buffered, IEnumerable<List<Point>> segmentBatches, int? limit, long maxMemoryBytes)
    {
        // Series identity is cached per (measurement, canonical tags) so the canonical tag string is
        // not rebuilt for every point. Points with no tags are NOT cached: QuerySeriesIdentity falls
        // back to the legacy "tag" *field value* in that case, so identity then depends on Fields and
        // caching by tags alone would collapse distinct legacy series into one.
        var identityCache = new Dictionary<(string Meas, string Tags), string>();
        string IdentityOf(Point p)
        {
            // Mirror SeriesKey.From: it yields "" whenever Tags is empty (ignoring TagsCanonical),
            // which is exactly when the legacy "tag" field fallback kicks in.
            var tagsCanonical = p.Tags.Count == 0 ? null : p.TagsCanonical;
            if (string.IsNullOrEmpty(tagsCanonical))
                return QuerySeriesIdentity(p);

            var cacheKey = (p.Measurement, tagsCanonical);
            if (!identityCache.TryGetValue(cacheKey, out var id))
                identityCache[cacheKey] = id = QuerySeriesIdentity(p);
            return id;
        }

        // The points handed to us may be the engine's live buffer objects. We store them directly
        // (zero-copy) and only clone lazily when a merge would actually mutate Fields, which is
        // rare for well-formed data; the final result is read-only downstream.
        static Point Clone(Point p) => new()
        {
            Measurement = p.Measurement,
            Tags = p.Tags,
            TagsCanonical = p.TagsCanonical,
            TimestampNs = p.TimestampNs,
            Fields = new Dictionary<string, FieldValue>(p.Fields, StringComparer.Ordinal)
        };

        var map = new Dictionary<(string Meas, string Tags, long Ts), Point>(capacity: limit ?? 1024);

        // ponytail: materialization budget. We track (map bytes) + (sum of all segment batch list
        // bytes already in memory) so we reject a LIMIT-less or huge query *during* the scan instead
        // of only after the whole working set has been paged in (the QueryExecutor layer also checks
        // this, but only post-hoc). EstimatePointBytes mirrors the formula QueryExecutor uses so the
        // two layers see consistent numbers.
        long estimatedBytes = 0;
        long EstimatePointBytes(Point p)
        {
            long size = 96 + (p.Measurement?.Length ?? 0) * 2L + 8;
            foreach (var tag in p.Tags)
                size += 32 + (tag.Key.Length + tag.Value.Length) * 2L;
            foreach (var field in p.Fields)
            {
                size += 48 + field.Key.Length * 2L;
                size += field.Value.Kind switch
                {
                    FieldKind.Float => 24,
                    FieldKind.Integer => 24,
                    FieldKind.Boolean => 24,
                    FieldKind.String => 24 + (field.Value.String?.Length ?? 0) * 2L,
                    _ => 24
                };
            }
            return size;
        }
        void CheckMemory()
        {
            if (maxMemoryBytes > 0 && estimatedBytes > maxMemoryBytes)
                throw new InvalidOperationException(
                    $"query memory limit exceeded: {estimatedBytes} > {maxMemoryBytes} (reduce the time range, add a LIMIT, or raise Storage:MaxQueryMemoryBytes)");
        }

        // Tracks map entries that still reference the original point so a merge can
        // clone-on-write before touching Fields.
        var uncloned = new HashSet<Point>(ReferenceEqualityComparer.Instance);
        // storeClone: segment points come from Rebuild with freshly allocated Fields dictionaries,
        // so they can be stored zero-copy; buffered points are live engine objects and must always
        // be copied, otherwise caller-side mutation of a returned point would corrupt the buffer.
        void Merge(Point p, bool storeClone)
        {
            var key = (p.Measurement, IdentityOf(p), p.TimestampNs);
            if (map.TryGetValue(key, out var existing))
            {
                if (uncloned.Remove(existing))
                {
                    existing = Clone(existing);
                    map[key] = existing;
                }
                // Last writer wins, matching InfluxDB field-merge semantics.
                foreach (var kv in p.Fields) existing.Fields[kv.Key] = kv.Value;
            }
            else
            {
                if (storeClone)
                {
                    map[key] = Clone(p);
                }
                else
                {
                    map[key] = p;
                    uncloned.Add(p);
                }
                // Sampled size accounting: estimating every point walks all its tags/fields and
                // dominated merge time on wide rows; every 32nd insert charges 32x instead.
                if ((map.Count & 31) == 1)
                    estimatedBytes += EstimatePointBytes(p) * 32;
                CheckMemory();
            }
        }

        // Order matters for last-write-wins. Segments arrive from ListSegments ordered by level
        // descending, i.e. older compacted levels first and the newest L0 segments last; the write
        // buffer holds the very newest points and therefore must be merged last of all. Materialize
        // segmentBatches once so we can also count each batch list's own footprint in the memory
        // budget (those lists are live in memory for the whole merge, not just until iterated).
        var materializedBatches = segmentBatches as IList<List<Point>> ?? segmentBatches.ToList();
        foreach (var batch in materializedBatches)
        {
            // ponytail: include the segment batch list itself in the estimate, not just the points
            // it eventually moves into the map. A parallel path with N huge segments has them all
            // pinned in memory until this loop ends; we must account for them to enforce the limit.
            // Sample the first point (if any) as a per-point size estimate; this is conservative-ish
            // since FieldValue sizes vary little but string tags can vary. Empty batches contribute
            // only their list overhead which we model with the base constant.
            long perPoint = batch.Count > 0 ? EstimatePointBytes(batch[0]) : 96;
            estimatedBytes += batch.Count * perPoint;
            CheckMemory();
            foreach (var p in batch)
            {
                if (limit.HasValue && map.Count >= limit.Value) break;
                Merge(p, storeClone: false);
            }
        }

        foreach (var p in buffered)
        {
            // Buffered points must always be applied so they can override stale segment values, even
            // once the limit is reached; only *new* keys are gated by the limit.
            if (limit.HasValue && map.Count >= limit.Value
                && !map.ContainsKey((p.Measurement, IdentityOf(p), p.TimestampNs))) continue;
            Merge(p, storeClone: true);
        }

        // Points are already mostly time-ordered within each segment; a single stable sort is the
        // only ordering step (replaces the old DeduplicatePoints + ToList + OrderBy + spread copy).
        var result = map.Values.ToList();
        result.Sort(static (a, b) => a.TimestampNs.CompareTo(b.TimestampNs));
        return result;
    }

    public List<Point> ReadAllPoints(string db, string rp, string? meas, long? min, long? max,
        HashSet<string>? requestedFields = null, HashSet<string>? allowedTagsCanonical = null, List<FieldFilter>? fieldFilters = null,
        CancellationToken cancellationToken = default, int? limit = null)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rp);
        min = ApplyRetentionMin(db, rp, min);
        using var segmentRead = AcquireSegmentRead(cancellationToken);
        // ponytail: throttle concurrent slow queries to protect the thread pool.
        _queryGate.Wait(cancellationToken);
        try
        {
        var buffered = new List<Point>();
        var lk = GetLock(K(db, rp));
        lk.EnterReadLock();
        try
        {
            var key = K(db, rp);
            var bufMatched = BufferedCandidates(key, meas, allowedTagsCanonical, min, max)
                .Where(p => Match(p, meas, min, max))
                .Select(p => p.ToPoint());
            if (requestedFields != null)
                bufMatched = bufMatched.Select(p => new Point
                {
                    Measurement = p.Measurement, Tags = p.Tags, TimestampNs = p.TimestampNs,
                    Fields = SelectFields(p.Fields, requestedFields),
                    TagsCanonical = p.TagsCanonical
                });
            buffered.AddRange(bufMatched);
        }
        finally { lk.ExitReadLock(); }

        var segments = ListReadableSegments(db, rp, min, max);

        // Fast path: single segment — read sequentially and merge with buffer (limit-aware).
        if (segments.Count <= 1)
        {
            var batch = new List<Point>();
            var perSegBudget = limit.HasValue ? Math.Max(0, limit.Value - buffered.Count) : int.MaxValue;
            foreach (var (segPath, _) in segments)
            {
                cancellationToken.ThrowIfCancellationRequested();
                ReadSegmentInto(batch, db, rp, segPath, requestedFields, meas, min, max, allowedTagsCanonical, fieldFilters, perSegBudget);
                if (limit.HasValue && batch.Count + buffered.Count >= limit.Value) break;
            }
            return MergeAndDeduplicate(buffered, new[] { batch }, limit, _maxQueryMemoryBytes);
        }

        // Parallel path: multiple segments — read concurrently, then merge with buffer (limit-aware).
        var segmentResults = new List<Point>[segments.Count];
        var options = new ParallelOptions
        {
            CancellationToken = cancellationToken,
            MaxDegreeOfParallelism = Math.Min(Environment.ProcessorCount, 8)
        };
        // Tracks how many points have been gathered so far so the remaining segments can be skipped
        // once a pushed-down limit is already satisfied. Uses an interlocked counter rather than
        // summing segmentResults, which other threads are concurrently writing to.
        var gathered = buffered.Count;
        Parallel.For(0, segments.Count, options, i =>
        {
            if (limit.HasValue && Volatile.Read(ref gathered) >= limit.Value) return;
            var segPath = segments[i].SegPath;
            cancellationToken.ThrowIfCancellationRequested();
            var list = new List<Point>();
            // ponytail: each segment stops at the remaining budget so a giant segment cannot alone
            // materialize the whole dataset; the budget is shared across segments via `gathered`.
            var budget = limit.HasValue
                ? Math.Max(0, limit.Value - Volatile.Read(ref gathered))
                : int.MaxValue;
            ReadSegmentInto(list, db, rp, segPath, requestedFields, meas, min, max, allowedTagsCanonical, fieldFilters, budget);
            segmentResults[i] = list;
            if (limit.HasValue) Interlocked.Add(ref gathered, list.Count);
        });

        var merged = MergeAndDeduplicate(buffered, segmentResults.Where(b => b != null)!, limit, _maxQueryMemoryBytes);
        return merged;
        }
        finally { _queryGate.Release(); }
    }

    /// <summary>
    /// Read a single segment into the target list, applying metadata pushdown to skip irrelevant segments.
    /// </summary>
    private void ReadSegmentInto(List<Point> target, string db, string rp, string segPath,
        HashSet<string>? requestedFields, string? meas, long? min, long? max,
        HashSet<string>? allowedTagsCanonical, List<FieldFilter>? fieldFilters, int budget = int.MaxValue)
    {
        // ponytail: budget<=0 means the shared LIMIT has already been satisfied elsewhere, so
        // skip ReadSegmentColumns entirely — it would load every column's timestamps/values arrays
        // into memory (the dominant cost for big segments) just to throw them away.
        if (budget <= 0) return;
        try
        {
            if (meas != null || (min.HasValue && max.HasValue) || (fieldFilters != null && fieldFilters.Count > 0) || allowedTagsCanonical != null)
            {
                try
                {
                    var metas = ReadSegmentMetadataCached(segPath).Metas;

                    // Single pass over the metadata instead of four independent LINQ traversals
                    // (each of which used to walk the whole column list separately).
                    var hasMeas = meas == null;
                    var hasMinOk = !min.HasValue;
                    var hasMaxOk = !max.HasValue;
                    var hasTag = allowedTagsCanonical == null;
                    for (var mi = 0; mi < metas.Count; mi++)
                    {
                        var m = metas[mi];
                        if (!hasMeas && m.Measurement == meas) hasMeas = true;
                        if (!hasMinOk && m.MaxTime >= min!.Value) hasMinOk = true;
                        if (!hasMaxOk && m.MinTime <= max!.Value) hasMaxOk = true;
                        if (!hasTag && allowedTagsCanonical!.Contains(m.TagsCanonical)) hasTag = true;
                        if (hasMeas && hasMinOk && hasMaxOk && hasTag) break;
                    }
                    if (!hasMeas || !hasMinOk || !hasMaxOk || !hasTag) return;

                    if (fieldFilters != null && fieldFilters.Count > 0 && !CouldSegmentMatchFieldFilters(metas, meas, allowedTagsCanonical, fieldFilters))
                        return;
                }
                catch (Exception ex) when (ex is InvalidDataException or IOException)
                {
                    // Metadata unreadable (corrupt/mid-compaction file): fall through to the full
                    // read, which has its own error handling.
                }
            }

            // ponytail: Rebuild is lazy. Drain it but stop at `budget` matching points so a giant
            // segment costs memory proportional to LIMIT, not to its total matched size.
            foreach (var p in Rebuild(ReadSegmentColumns(db, rp, segPath, requestedFields, meas, min, max, allowedTagsCanonical), min, max))
            {
                target.Add(p);
                if (target.Count >= budget) break;
            }
        }
        catch (InvalidDataException) { }
        catch (FileNotFoundException) { }
        catch (IOException ex)
        {
            // Transient IO failure (sharing violation, disk hiccup). SegmentReader quarantines
            // structural corruption before re-throwing, so anything reaching here is a healthy
            // file that just could not be read this time: skip it for this read only and record
            // the failure for observability. A later read retries the same file.
            _health.RecordFailure("segment_read", ex, blocksWrites: false);
        }
    }

    public bool HasSegments(string db, string rp, long? min, long? max) =>
        ListReadableSegments(db, rp, ApplyRetentionMin(db, rp, min), max).Count > 0;

    /// <summary>
    /// Retention cutoff (now - duration) for a bounded RP, or null for infinite retention.
    /// Reads apply this so expired points disappear without waiting for compaction.
    /// </summary>
    public long? GetRetentionCutoffNs(string db, string rp)
    {
        var rpInfo = _manifest.GetRp(db, rp);
        if (rpInfo == null || rpInfo.DurationNs <= 0) return null;
        var nowNs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000;
        return rpInfo.DurationNs >= nowNs ? 0 : nowNs - rpInfo.DurationNs;
    }

    /// <summary>Raises a read's lower time bound to the RP retention cutoff.</summary>
    private long? ApplyRetentionMin(string db, string rp, long? min)
    {
        var cutoff = GetRetentionCutoffNs(db, rp);
        if (!cutoff.HasValue) return min;
        return min.HasValue && min.Value >= cutoff.Value ? min : cutoff;
    }

    public DescendingSeriesReadResult? TryReadBufferedSeriesDescending(string db, string rp, string measurement, string tagsCanonical,
        long? min, long? max, HashSet<string>? requestedFields = null, int? limit = null, CancellationToken cancellationToken = default)
    {
        min = ApplyRetentionMin(db, rp, min);
        var key = K(db, rp);
        var seriesKey = new SeriesKey(measurement, tagsCanonical);
        var lk = GetLock(key);
        lk.EnterReadLock();
        try
        {
            var buffered = new List<BufferedPoint>();
            if (_flushing.TryGetValue(key, out var fg) && fg.BySeries.TryGetValue(seriesKey, out var flushPts))
                buffered.AddRange(flushPts);
            if (_bufBySeries.TryGetValue(key, out var bySeries) && bySeries.TryGetValue(seriesKey, out var activePts))
                buffered.AddRange(activePts);
            if (buffered.Count == 0)
                return new DescendingSeriesReadResult([], 0, 0, "buffer-empty");

            for (var i = 1; i < buffered.Count; i++)
                if (buffered[i].Compact.TimestampNs < buffered[i - 1].Compact.TimestampNs)
                    return null;

            var result = new Dictionary<long, Point>();
            HashSet<long>? cloned = null;
            for (var i = buffered.Count - 1; i >= 0; i--)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var bp = buffered[i];
                if (!Match(bp, measurement, min, max)) continue;

                var point = bp.ToPoint();

                if (requestedFields != null)
                {
                    point = new Point
                    {
                        Measurement = point.Measurement,
                        Tags = point.Tags,
                        Fields = SelectFields(point.Fields, requestedFields),
                        TimestampNs = point.TimestampNs,
                        TagsCanonical = point.TagsCanonical
                    };
                }

                if (result.TryGetValue(point.TimestampNs, out var existing))
                {
                    cloned ??= [];
                    if (cloned.Add(point.TimestampNs))
                    {
                        existing = new Point
                        {
                            Measurement = existing.Measurement,
                            Tags = existing.Tags,
                            Fields = new Dictionary<string, FieldValue>(existing.Fields, StringComparer.Ordinal),
                            TimestampNs = existing.TimestampNs,
                            TagsCanonical = existing.TagsCanonical
                        };
                        result[point.TimestampNs] = existing;
                    }

                    foreach (var field in point.Fields)
                        if (!existing.Fields.ContainsKey(field.Key))
                            existing.Fields[field.Key] = field.Value;
                }
                else
                {
                    // Store a copy: segment columns are merged into Fields downstream (outside
                    // this read lock), so a live buffer point must never escape into the result.
                    result[point.TimestampNs] = requestedFields != null
                        ? point // already a fresh projection
                        : new Point
                        {
                            Measurement = point.Measurement,
                            Tags = point.Tags,
                            Fields = new Dictionary<string, FieldValue>(point.Fields, StringComparer.Ordinal),
                            TimestampNs = point.TimestampNs,
                            TagsCanonical = point.TagsCanonical
                        };
                }

                if (limit.HasValue && result.Count >= limit.Value)
                    break;
            }

            return new DescendingSeriesReadResult(
                result.Values.ToList(),
                0,
                result.Count,
                limit.HasValue && result.Count >= limit.Value ? "buffer-limit" : "buffer-exhausted");
        }
        finally { lk.ExitReadLock(); }
    }

    public DescendingSeriesReadResult? TryReadSeriesDescending(string db, string rp, string measurement, string tagsCanonical,
        long? min, long? max, HashSet<string>? requestedFields = null, int? limit = null, CancellationToken cancellationToken = default)
    {
        // A segment may contain many disjoint chronological blocks, and late
        // writes can lie before disk history. Use the bounded global merge, not
        // "first column/first buffer rows win" by iteration order.
        return TryReadGlobalDescending(db, rp, measurement, min, max, requestedFields,
            new HashSet<string>(StringComparer.Ordinal) { tagsCanonical },
            limit ?? int.MaxValue, cancellationToken);
    }

    public DescendingFieldReadResult? TryReadFlushedFieldDescending(string db, string rp, string measurement, string tagsCanonical,
        string field, long? min, long? max, int? limit = null, CancellationToken cancellationToken = default)
    {
        var read = TryReadFlushedFieldsDescending(db, rp, measurement, tagsCanonical,
            [field], min, max, limit, cancellationToken);
        if (read == null) return null;
        return new DescendingFieldReadResult(read.Timestamps,
            read.Rows.Select(row => row[0]!.Value).ToList(), read.SegmentColumnsRead, read.LimitPushdownStopReason);
    }

    public DescendingFieldsReadResult? TryReadFlushedFieldsDescending(string db, string rp, string measurement, string tagsCanonical,
        IReadOnlyList<string> fields, long? min, long? max, int? limit = null, CancellationToken cancellationToken = default)
    {
        min = ApplyRetentionMin(db, rp, min);
        using var segmentRead = AcquireSegmentRead(cancellationToken);
        if (fields.Count == 0) return null;
        var key = K(db, rp);
        var seriesKey = new SeriesKey(measurement, tagsCanonical);
        var lk = GetLock(key);
        lk.EnterReadLock();
        try
        {
            if ((_bufBySeries.TryGetValue(key, out var bySeries)
                    && bySeries.TryGetValue(seriesKey, out var buffered)
                    && buffered.Count > 0)
                || (_flushing.TryGetValue(key, out var fg)
                    && fg.BySeries.TryGetValue(seriesKey, out var flushBuffered)
                    && flushBuffered.Count > 0))
                return null;
        }
        finally { lk.ExitReadLock(); }

        var fieldSet = new HashSet<string>(fields, StringComparer.Ordinal);
        var segments = new List<(string Path, long MinTime, long MaxTime)>();
        foreach (var (segPath, indexedMetas) in EnumerateSeriesSegmentMetadata(db, rp, measurement, tagsCanonical, min, max, cancellationToken))
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                var metas = indexedMetas.Metas
                    .Where(m => m.Measurement == measurement
                        && m.TagsCanonical == tagsCanonical
                        && fieldSet.Contains(m.Field)
                        && (!min.HasValue || m.MaxTime >= min.Value)
                        && (!max.HasValue || m.MinTime <= max.Value))
                    .ToList();
                if (metas.Count == 0) continue;
                if (metas.Select(m => (m.MinTime, m.MaxTime, m.PointCount)).Distinct().Count() != 1)
                    return null;
                if (metas.Select(m => m.Field).Distinct(StringComparer.Ordinal).Count() != metas.Count)
                    return null;
                segments.Add((segPath, metas.Min(m => m.MinTime), metas.Max(m => m.MaxTime)));
            }
            catch (InvalidDataException) { }
            catch (FileNotFoundException) { }
        }

        segments.Sort((a, b) => a.MinTime.CompareTo(b.MinTime));
        for (var i = 1; i < segments.Count; i++)
            if (segments[i].MinTime <= segments[i - 1].MaxTime) return null;

        var timestamps = new List<long>(Math.Min(limit ?? 0, 4096));
        var rows = new List<FieldValue?[]>(Math.Min(limit ?? 0, 4096));
        var rowIndex = new Dictionary<long, int>();
        var allowed = new HashSet<string>(StringComparer.Ordinal) { tagsCanonical };
        var fieldIndexes = fields.Select((field, index) => (field, index)).ToDictionary(x => x.field, x => x.index, StringComparer.Ordinal);
        var segmentColumnsRead = 0;
        foreach (var seg in segments.OrderByDescending(s => s.MaxTime))
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                var columns = ReadSegmentColumns(db, rp, seg.Path, fieldSet, measurement, min, max, allowed);
                segmentColumnsRead += columns.Count;
                // Equal footer endpoints/counts do not prove equal timestamps.
                // Sparse fields with the same endpoints can have different interior rows.
                if (columns.Count > 1 && columns.Skip(1).Any(c => !c.Timestamps.SequenceEqual(columns[0].Timestamps)))
                    return null;
                if (columns.Count > 0)
                    for (var i = 1; i < columns[0].Timestamps.Count; i++)
                        if (columns[0].Timestamps[i] <= columns[0].Timestamps[i - 1]) return null;
                foreach (var column in columns)
                {
                    var fieldIndex = fieldIndexes[column.Field];
                    for (var i = column.Timestamps.Count - 1; i >= 0; i--)
                    {
                        var ts = column.Timestamps[i];
                        if (min.HasValue && ts < min.Value) break;
                        if (max.HasValue && ts > max.Value) continue;
                        if (!rowIndex.TryGetValue(ts, out var index))
                        {
                            if (limit.HasValue && timestamps.Count >= limit.Value) continue;
                            index = timestamps.Count;
                            rowIndex[ts] = index;
                            timestamps.Add(ts);
                            rows.Add(new FieldValue?[fields.Count]);
                        }
                        rows[index][fieldIndex] = column.Values[i];
                    }
                }
                if (limit.HasValue && timestamps.Count >= limit.Value)
                    return new DescendingFieldsReadResult(timestamps, rows, segmentColumnsRead, "segment-limit");
            }
            catch (InvalidDataException) { }
            catch (FileNotFoundException) { }
        }

        return new DescendingFieldsReadResult(timestamps, rows, segmentColumnsRead, "segments-exhausted");
    }

    /// <summary>
    /// Single-pass global descending read across all series in a measurement for
    /// "ORDER BY time DESC ... LIMIT n" queries. Uses cached segment metadata to walk segments
    /// newest-first and stops as soon as the limit is satisfied, rejecting points older than the
    /// current kth-newest cutoff. This avoids the per-series scan and the full-scan fallback that
    /// previously materialized far more points than needed on high-cardinality measurements with
    /// many segments or field-misaligned columns.
    /// Returns null when no bounded limit is provided so callers can fall back.
    /// </summary>
    public DescendingSeriesReadResult? TryReadGlobalDescending(
        string db, string rp, string measurement, long? min, long? max,
        HashSet<string>? requestedFields, HashSet<string>? allowedTagsCanonical,
        int? limit, CancellationToken cancellationToken)
    {
        min = ApplyRetentionMin(db, rp, min);
        using var segmentRead = AcquireSegmentRead(cancellationToken);
        if (!limit.HasValue || limit.Value <= 0)
            return null;

        var key = K(db, rp);
        var lk = GetLock(key);
        lk.EnterReadLock();
        List<(string Tags, long Ts, Point Point)> bufferRows;
        try
        {
            bufferRows = ReadGlobalBufferedPoints(key, measurement, min, max, requestedFields, allowedTagsCanonical);
        }
        finally { lk.ExitReadLock(); }

        // Buffer holds the newest writes and wins over segments for the same field.
        var result = new Dictionary<(string Tags, long Ts), Point>();
        foreach (var (tags, ts, point) in bufferRows)
        {
            if (result.TryGetValue((tags, ts), out var existing))
            {
                foreach (var field in point.Fields)
                    existing.Fields[field.Key] = field.Value;
            }
            else
            {
                result[(tags, ts)] = point;
            }
        }

        long cutoff = limit.HasValue && result.Count >= limit.Value ? KthLargestTimestamp(result, limit.Value) : long.MinValue;

        var candidates = RawReadCandidates(db, rp, measurement, min, max, requestedFields,
            allowedTagsCanonical, cancellationToken, descending: true);

        var segmentColumnsRead = 0;
        var stopReason = "segments-exhausted";
        foreach (var candidate in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (result.Count >= limit.Value && candidate.MaxTime < cutoff)
            {
                stopReason = "segment-limit";
                continue;
            }

            List<SegmentColumn> columns;
            try { columns = ReadSegmentColumns(db, rp, candidate.Path, requestedFields, measurement,
                cutoff == long.MinValue ? min : Math.Max(min ?? long.MinValue, cutoff), max, allowedTagsCanonical); }
            catch (InvalidDataException) { continue; }
            catch (FileNotFoundException) { continue; }
            segmentColumnsRead += columns.Count;

            AddGlobalSegmentColumns(result, columns, Math.Max(min ?? long.MinValue, cutoff), max);
            if (result.Count >= limit.Value)
            {
                cutoff = KthLargestTimestamp(result, limit.Value);
                TrimResultBelowCutoff(result, cutoff);
            }
        }

        if (result.Count >= limit.Value)
            stopReason = "segment-limit";

        var ordered = result.OrderByDescending(kv => kv.Key.Item2)
            .ThenBy(kv => kv.Key.Item1, StringComparer.Ordinal)
            .ToList();
        var points = new List<Point>(Math.Min(ordered.Count, limit.Value));
        for (var i = 0; i < ordered.Count && i < limit.Value; i++)
            points.Add(ordered[i].Value);

        return new DescendingSeriesReadResult(points, segmentColumnsRead, 0, stopReason);
    }

    /// <summary>
    /// Single-pass global ascending read across all series in a measurement for raw
    /// "SELECT ... FROM m LIMIT n" queries (no ORDER BY DESC). Uses cached segment metadata to walk
    /// segments oldest-first and stops as soon as the limit is satisfied, rejecting points newer
    /// than the current kth-smallest cutoff. This avoids the full-scan materialization that
    /// ReadAllPoints performs when a raw LIMIT query spans many segments.
    /// Returns null when no bounded limit is provided so callers can fall back.
    /// </summary>
    public DescendingSeriesReadResult? TryReadGlobalAscending(
        string db, string rp, string measurement, long? min, long? max,
        HashSet<string>? requestedFields, HashSet<string>? allowedTagsCanonical,
        int? limit, CancellationToken cancellationToken)
    {
        min = ApplyRetentionMin(db, rp, min);
        using var segmentRead = AcquireSegmentRead(cancellationToken);
        if (!limit.HasValue || limit.Value <= 0)
            return null;

        var key = K(db, rp);
        var lk = GetLock(key);
        List<(string Tags, long Ts, Point Point)> bufferRows;
        lk.EnterReadLock();
        try
        {
            bufferRows = ReadGlobalBufferedPoints(key, measurement, min, max, requestedFields, allowedTagsCanonical);
        }
        finally { lk.ExitReadLock(); }

        var result = new Dictionary<(string Tags, long Ts), Point>();
        foreach (var (tags, ts, point) in bufferRows)
        {
            if (result.TryGetValue((tags, ts), out var existing))
            {
                foreach (var field in point.Fields)
                    existing.Fields[field.Key] = field.Value;
            }
            else
            {
                result[(tags, ts)] = point;
            }
        }

        long cutoff = limit.HasValue && result.Count >= limit.Value ? KthSmallestTimestamp(result, limit.Value) : long.MaxValue;

        var candidates = RawReadCandidates(db, rp, measurement, min, max, requestedFields,
            allowedTagsCanonical, cancellationToken, descending: false);

        var segmentColumnsRead = 0;
        var stopReason = "segments-exhausted";
        foreach (var candidate in candidates)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (result.Count >= limit.Value && candidate.MinTime > cutoff)
            {
                stopReason = "segment-limit";
                continue;
            }

            List<SegmentColumn> columns;
            try { columns = ReadSegmentColumns(db, rp, candidate.Path, requestedFields, measurement,
                min, cutoff == long.MaxValue ? max : Math.Min(max ?? long.MaxValue, cutoff), allowedTagsCanonical); }
            catch (InvalidDataException) { continue; }
            catch (FileNotFoundException) { continue; }
            segmentColumnsRead += columns.Count;

            AddGlobalSegmentColumnsAscending(result, columns, min, Math.Min(max ?? long.MaxValue, cutoff));
            if (result.Count >= limit.Value)
            {
                cutoff = KthSmallestTimestamp(result, limit.Value);
                TrimResultAboveCutoff(result, cutoff);
            }
        }

        if (result.Count >= limit.Value)
            stopReason = "segment-limit";

        var ordered = result.OrderBy(kv => kv.Key.Item2)
            .ThenBy(kv => kv.Key.Item1, StringComparer.Ordinal)
            .ToList();
        var points = new List<Point>(Math.Min(ordered.Count, limit.Value));
        for (var i = 0; i < ordered.Count && i < limit.Value; i++)
            points.Add(ordered[i].Value);

        return new DescendingSeriesReadResult(points, segmentColumnsRead, 0, stopReason);
    }

    private sealed record RawSegmentCandidate(string Path, long MinTime, long MaxTime, int Precedence);

    // Intervals that cannot share a timestamp stay eligible for chronological
    // pruning. Within every connected overlap component use latest-write
    // precedence (reverse manifest read order), not the segment end timestamp.
    private List<RawSegmentCandidate> RawReadCandidates(string db, string rp, string measurement,
        long? min, long? max, HashSet<string>? requestedFields, HashSet<string>? tags,
        CancellationToken cancellationToken, bool descending)
    {
        var candidates = new List<RawSegmentCandidate>();
        var paths = ListReadableSegments(db, rp, min, max);
        var key = K(db, rp);
        System.Collections.Concurrent.ConcurrentDictionary<string, IndexedSegmentMetadata>? indexed = null;
        bool useIndex = tags is { Count: 1 } && _segmentMetadataIndexReady.ContainsKey(key);
        if (useIndex) _segmentMetadataBySeries.TryGetValue((key, measurement, tags!.First()), out indexed);
        for (var i = 0; i < paths.Count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var path = paths[i].SegPath;
            long? first = null, last = null;
            try
            {
                IReadOnlyList<SegmentColumnMeta> metas;
                if (useIndex)
                {
                    if (indexed == null || !indexed.TryGetValue(path, out var entry)) continue;
                    metas = entry.Metas;
                }
                else metas = ReadSegmentMetadataCached(path, db, rp).Metas;
                foreach (var m in metas)
                {
                    if (m.Measurement != measurement || (tags != null && !tags.Contains(m.TagsCanonical))
                        || (requestedFields != null && !requestedFields.Contains(m.Field))
                        || (min.HasValue && m.MaxTime < min.Value)
                        || (max.HasValue && m.MinTime > max.Value))
                        continue;
                    first = first.HasValue ? Math.Min(first.Value, m.MinTime) : m.MinTime;
                    last = last.HasValue ? Math.Max(last.Value, m.MaxTime) : m.MaxTime;
                }
            }
            catch (InvalidDataException) { continue; }
            catch (FileNotFoundException) { continue; }
            if (first.HasValue) candidates.Add(new(path, first.Value, last!.Value, i));
        }
        candidates.Sort(static (a, b) => a.MinTime.CompareTo(b.MinTime));
        var components = new List<List<RawSegmentCandidate>>();
        long lastMax = long.MinValue;
        foreach (var candidate in candidates)
        {
            if (components.Count == 0 || candidate.MinTime > lastMax)
            {
                components.Add([]);
                lastMax = candidate.MaxTime;
            }
            else lastMax = Math.Max(lastMax, candidate.MaxTime);
            components[^1].Add(candidate);
        }
        if (descending) components.Reverse();
        var ordered = new List<RawSegmentCandidate>(candidates.Count);
        foreach (var component in components)
        {
            component.Sort(static (a, b) => b.Precedence.CompareTo(a.Precedence));
            ordered.AddRange(component);
        }
        return ordered;
    }

    private static void AddGlobalSegmentColumnsAscending(Dictionary<(string, long), Point> result, List<SegmentColumn> columns, long? min, long cutoff)
    {
        var tagCache = new Dictionary<string, KeyValuePair<string, string>[]>(StringComparer.Ordinal);
        for (var ci = columns.Count - 1; ci >= 0; ci--)
        {
            var column = columns[ci];
            var tags = ParseTagsCached(column.TagsCanonical, tagCache);
            for (var i = 0; i < column.Timestamps.Count; i++)
            {
                var ts = column.Timestamps[i];
                if (min.HasValue && ts < min.Value) continue;
                if (i + 1 < column.Timestamps.Count && column.Timestamps[i + 1] == ts) continue;
                if (ts > cutoff) break; // timestamps ascend within a column, so the rest are newer
                if (result.TryGetValue((column.TagsCanonical, ts), out var existing))
                {
                    if (!existing.Fields.ContainsKey(column.Field))
                        existing.Fields[column.Field] = column.Values[i];
                }
                else
                {
                    result[(column.TagsCanonical, ts)] = new Point
                    {
                        Measurement = column.Measurement,
                        Tags = tags,
                        TimestampNs = ts,
                        Fields = new Dictionary<string, FieldValue>(StringComparer.Ordinal) { [column.Field] = column.Values[i] }
                    };
                }
            }
        }
    }

    private static long KthSmallestTimestamp(Dictionary<(string, long), Point> result, int limit)
    {
        var ts = new long[result.Count];
        var i = 0;
        foreach (var kv in result) ts[i++] = kv.Key.Item2;
        Array.Sort(ts);
        return ts[limit - 1];
    }

    private static void TrimResultAboveCutoff(Dictionary<(string, long), Point> result, long cutoff)
    {
        List<(string, long)>? toRemove = null;
        foreach (var kv in result)
            if (kv.Key.Item2 > cutoff)
                (toRemove ??= []).Add(kv.Key);
        if (toRemove == null) return;
        foreach (var key in toRemove)
            result.Remove(key);
    }

    private List<(string Tags, long Ts, Point Point)> ReadGlobalBufferedPoints(
        string key, string measurement, long? min, long? max,
        HashSet<string>? requestedFields, HashSet<string>? allowedTagsCanonical)
    {
        var result = new List<(string, long, Point)>();
        foreach (var buffered in BufferedCandidates(key, measurement, allowedTagsCanonical, min, max))
        {
            if (!Match(buffered, measurement, min, max)
                || (allowedTagsCanonical != null && !allowedTagsCanonical.Contains(buffered.SeriesKey.TagsCanonical))) continue;
            // Materialize only the requested fields. Compact rows have no mutable dictionary
            // to share, so this is already an owned projection for downstream field merges.
            var point = buffered.ToPoint(requestedFields);
            if (requestedFields != null && point.Fields.Count == 0) continue;
            result.Add((buffered.SeriesKey.TagsCanonical, point.TimestampNs, point));
        }
        return result;
    }

    private static void AddGlobalSegmentColumns(Dictionary<(string, long), Point> result, List<SegmentColumn> columns, long cutoff, long? max)
    {
        var tagCache = new Dictionary<string, KeyValuePair<string, string>[]>(StringComparer.Ordinal);
        for (var ci = columns.Count - 1; ci >= 0; ci--)
        {
            var column = columns[ci];
            var tags = ParseTagsCached(column.TagsCanonical, tagCache);
            for (var i = column.Timestamps.Count - 1; i >= 0; i--)
            {
                var ts = column.Timestamps[i];
                if (max.HasValue && ts > max.Value) continue;
                if (ts < cutoff) break; // timestamps ascend within a column, so the rest are older
                if (result.TryGetValue((column.TagsCanonical, ts), out var existing))
                {
                    if (!existing.Fields.ContainsKey(column.Field))
                        existing.Fields[column.Field] = column.Values[i];
                }
                else
                {
                    result[(column.TagsCanonical, ts)] = new Point
                    {
                        Measurement = column.Measurement,
                        Tags = tags,
                        TimestampNs = ts,
                        Fields = new Dictionary<string, FieldValue>(StringComparer.Ordinal) { [column.Field] = column.Values[i] }
                    };
                }
            }
        }
    }

    private static long KthLargestTimestamp(Dictionary<(string, long), Point> result, int limit)
    {
        var ts = new long[result.Count];
        var i = 0;
        foreach (var kv in result) ts[i++] = kv.Key.Item2;
        Array.Sort(ts);
        return ts[ts.Length - limit];
    }

    private static void TrimResultBelowCutoff(Dictionary<(string, long), Point> result, long cutoff)
    {
        List<(string, long)>? toRemove = null;
        foreach (var kv in result)
            if (kv.Key.Item2 < cutoff)
                (toRemove ??= []).Add(kv.Key);
        if (toRemove == null) return;
        foreach (var key in toRemove)
            result.Remove(key);
    }

    /// <summary>
    /// Read one projected field without reconstructing Point objects. Only immutable,
    /// non-overlapping columns are eligible; buffered writes, tombstones and ambiguous
    /// block ranges retain the ordinary last-write-wins merge path.
    /// </summary>
    internal List<SegmentColumn>? TryReadDisjointFieldColumns(string db, string rp, string measurement,
        string field, long? min, long? max, HashSet<string>? allowedTags, CancellationToken cancellationToken)
    {
        using var projectionTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.Projection);
        min = ApplyRetentionMin(db, rp, min);
        using var lease = AcquireSegmentRead(cancellationToken);
        if (_tombstones.HasTombstones(db)) return null;
        if (allowedTags?.Count == 0) return [];
        var key = K(db, rp);
        var lk = GetLock(key);
        lk.EnterReadLock();
        try
        {
            // The publication lease prevents a captured buffer generation from being
            // retired into a segment while the immutable snapshot is read.
            foreach (var point in BufferedCandidates(key, measurement, allowedTags, min, max))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (Match(point, measurement, min, max)) return null;
            }
        }
        finally { lk.ExitReadLock(); }

        var paths = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        var ranges = new List<SegmentColumnMeta>();
        long estimatedBytes = 0;
        long decodedBytes = 0;
        // Keep the eager column path bounded, including list capacity and decoder
        // scratch space. Larger scans continue to use the streaming merge.
        var budget = _maxQueryMemoryBytes > 0 ? Math.Min(_maxQueryMemoryBytes / 2, 128L << 20) : 128L << 20;
        try
        {
            IEnumerable<(string Path, IReadOnlyList<SegmentColumnMeta> Metas)> Candidates()
            {
                if (allowedTags is { Count: <= 32 } && _segmentMetadataIndexReady.ContainsKey(key))
                {
                    foreach (var tags in allowedTags)
                        if (_segmentMetadataBySeries.TryGetValue((key, measurement, tags), out var indexed))
                            foreach (var pair in indexed)
                                yield return (pair.Key, pair.Value.Metas);
                    yield break;
                }
                foreach (var (path, _) in ListReadableSegments(db, rp, min, max))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    yield return (path, ReadSegmentMetadataCached(path, db, rp).Metas);
                }
            }

            using (ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.Planning))
            {
                foreach (var (path, metas) in Candidates())
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var matched = false;
                    foreach (var meta in metas)
                    {
                        if (meta.Measurement != measurement || meta.Field != field
                            || (allowedTags != null && !allowedTags.Contains(meta.TagsCanonical))
                            || (min.HasValue && meta.MaxTime < min.Value)
                            || (max.HasValue && meta.MinTime > max.Value))
                            continue;
                        // Strings have unbounded payload size, and legacy blocks may not
                        // have complete metadata. Do not use the eager numeric path.
                        if (meta.Kind == FieldKind.String || meta.Stats == null) return null;
                        var blockBytes = 96L * meta.PointCount + 256;
                        if (blockBytes > budget) return null;
                        decodedBytes += blockBytes;
                        // Fully covered blocks cannot be trimmed; reject an oversized
                        // full scan before decoding. Partial windows are charged for
                        // their actual retained rows after decoding one block at a time.
                        if ((!min.HasValue || min.Value <= meta.MinTime)
                            && (!max.HasValue || max.Value >= meta.MaxTime))
                            estimatedBytes += blockBytes;
                        if (estimatedBytes > budget) return null;
                        ranges.Add(meta);
                        matched = true;
                    }
                    if (matched) paths.Add(path);
                }
                ranges.Sort(static (a, b) =>
                {
                    var c = string.CompareOrdinal(a.TagsCanonical, b.TagsCanonical);
                    return c != 0 ? c : a.MinTime.CompareTo(b.MinTime);
                });
                for (var i = 1; i < ranges.Count; i++)
                    if (ranges[i].TagsCanonical == ranges[i - 1].TagsCanonical
                        && ranges[i].MinTime <= ranges[i - 1].MaxTime)
                        return null;
            }

            var fields = new HashSet<string>(StringComparer.Ordinal) { field };
            var columns = new List<SegmentColumn>(ranges.Count);
            long retainedBytes = 0;
            foreach (var path in paths)
            {
                cancellationToken.ThrowIfCancellationRequested();
                IEnumerable<SegmentColumn> read = allowedTags is { Count: <= 32 } && decodedBytes <= budget
                    ? ReadSegmentColumns(db, rp, path, fields, measurement, min, max, allowedTags)
                    : SegmentReader.EnumerateProjectedColumns(path, fields, measurement, min, max, allowedTags,
                        ranges.Count >= 64 ? _readDecodeParallelism : 1, ranges.Count >= 64 ? Math.Min(8L << 20, budget / 8) : 0, cancellationToken);
                foreach (var column in read)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (column.Kind == FieldKind.String || column.Timestamps.Count != column.Values.Count)
                        return null;
                    // Confirm actual ordering before relying on binary search or
                    // using the disjoint fast path. Never mutate a cached column.
                    for (var i = 1; i < column.Timestamps.Count; i++)
                        if (column.Timestamps[i] <= column.Timestamps[i - 1]) return null;
                    var first = min.HasValue ? column.Timestamps.BinarySearch(min.Value) : 0;
                    if (first < 0) first = ~first;
                    var last = max.HasValue ? column.Timestamps.BinarySearch(max.Value) : column.Timestamps.Count - 1;
                    if (last < 0) last = ~last - 1;
                    var count = last - first + 1;
                    if (count <= 0) continue;
                    retainedBytes += 96L * count + 256;
                    if (retainedBytes > budget) return null;
                    columns.Add(count == column.Timestamps.Count ? column : column with
                    {
                        MinTime = column.Timestamps[first], MaxTime = column.Timestamps[last],
                        Timestamps = column.Timestamps.GetRange(first, count),
                        Values = column.Values.GetRange(first, count)
                    });
                }
            }
            columns.Sort(static (a, b) =>
            {
                var c = string.CompareOrdinal(a.TagsCanonical, b.TagsCanonical);
                return c != 0 ? c : a.MinTime.CompareTo(b.MinTime);
            });
            for (var i = 1; i < columns.Count; i++)
                if (columns[i].TagsCanonical == columns[i - 1].TagsCanonical
                    && columns[i].MinTime <= columns[i - 1].MaxTime)
                    return null;
            // Deletes are not excluded by the publication lease. If a delete
            // arrived during decoding, discard the speculative result and let
            // the normal tombstone-aware reader handle it.
            return _tombstones.HasTombstones(db) ? null : columns;
        }
        catch (InvalidDataException) { return null; }
        catch (FileNotFoundException) { return null; }
    }

    public IEnumerable<Point> EnumeratePoints(string db, string rp, string? meas, long? min, long? max,
        HashSet<string>? requestedFields = null, HashSet<string>? allowedTagsCanonical = null, List<FieldFilter>? fieldFilters = null,
        CancellationToken cancellationToken = default)
    {
        min = ApplyRetentionMin(db, rp, min);
        using var segmentRead = AcquireSegmentRead(cancellationToken);
        // Streaming k-way merge across the write buffer and segment column iterators, replacing
        // the old ReadAllPoints materialization. Peak memory is the buffer snapshot plus the
        // decoded columns of segments overlapping the consumed time window — not the whole
        // result set. Segment sources are seeded from metadata time bounds and only read their
        // columns when the merge actually reaches them, so consumers that stop early (chunked
        // responses, LIMIT) never touch later segments. Last-write-wins: sources pop in recency
        // order (oldest segment level first, write buffer last) and fields merge in pop order.
        var streamContext = new StreamMergeContext();
        var heap = new PriorityQueue<PointCursor, CursorKey>(CursorKeyComparer.Instance);

        var buffered = SnapshotBufferedForStream(db, rp, meas, min, max, allowedTagsCanonical, cancellationToken);
        streamContext.EstimatedBytes += buffered.Count * 128L;
        CheckStreamMemoryBudget(streamContext.EstimatedBytes);
        var segments = ListReadableSegments(db, rp, min, max);

        // Priority encodes recency: ListSegments yields oldest (most compacted) first; the buffer
        // holds the newest writes and always wins.
        for (var i = 0; i < segments.Count; i++)
        {
            var bound = GetSegmentStreamLowerBound(db, rp, segments[i].SegPath, meas, min, max, requestedFields, allowedTagsCanonical, fieldFilters);
            if (bound == null) continue;
            heap.Enqueue(
                new SegmentPointCursor(this, db, rp, segments[i].SegPath, meas, min, max, requestedFields, allowedTagsCanonical, streamContext, cancellationToken),
                new CursorKey(bound.Value, "", "", i, IsSeed: true));
        }
        if (buffered.Count > 0)
        {
            var bufferCursor = new BufferPointCursor(buffered, requestedFields);
            if (bufferCursor.Advance())
                heap.Enqueue(bufferCursor, new CursorKey(bufferCursor.Ts, bufferCursor.Measurement, bufferCursor.TagsCanonical, segments.Count, IsSeed: false));
        }

        var tagCache = new Dictionary<string, KeyValuePair<string, string>[]>(StringComparer.Ordinal);
        while (heap.Count > 0)
        {
            cancellationToken.ThrowIfCancellationRequested();
            heap.TryPeek(out _, out var key);

            // Seed markers carry a metadata-derived lower bound; resolve them lazily so a segment
            // is only read when the merge reaches its time range.
            if (key.IsSeed)
            {
                var seed = heap.Dequeue();
                if (seed.Advance())
                    heap.Enqueue(seed, new CursorKey(seed.Ts, seed.Measurement, seed.TagsCanonical, key.Priority, IsSeed: false));
                continue;
            }

            var groupTs = key.Ts;
            var groupMeas = key.Meas;
            var groupTags = key.Tags;
            var fields = new Dictionary<string, FieldValue>(StringComparer.Ordinal);
            while (heap.TryPeek(out var cursor, out var other)
                   && other.Ts == groupTs && other.Meas == groupMeas && other.Tags == groupTags && !other.IsSeed)
            {
                heap.Dequeue();
                foreach (var kv in cursor.Fields)
                    fields[kv.Key] = kv.Value;
                if (cursor.Advance())
                    heap.Enqueue(cursor, new CursorKey(cursor.Ts, cursor.Measurement, cursor.TagsCanonical, other.Priority, IsSeed: false));
            }

            yield return new Point
            {
                Measurement = groupMeas,
                Tags = ParseTagsCached(groupTags, tagCache),
                Fields = fields,
                TimestampNs = groupTs,
                TagsCanonical = groupTags
            };
        }
    }

    private sealed class StreamMergeContext
    {
        public long EstimatedBytes;
    }

    private readonly record struct CursorKey(long Ts, string Meas, string Tags, int Priority, bool IsSeed);

    private sealed class CursorKeyComparer : IComparer<CursorKey>
    {
        public static readonly CursorKeyComparer Instance = new();

        public int Compare(CursorKey x, CursorKey y)
        {
            var c = x.Ts.CompareTo(y.Ts);
            if (c != 0) return c;
            c = string.CompareOrdinal(x.Meas, y.Meas);
            if (c != 0) return c;
            c = string.CompareOrdinal(x.Tags, y.Tags);
            if (c != 0) return c;
            return x.Priority.CompareTo(y.Priority);
        }
    }

    /// <summary>
    /// One input of the k-way merge: yields points of a single source ordered by
    /// (timestamp, measurement, tagsCanonical) with fields pre-merged within the source.
    /// </summary>
    private abstract class PointCursor
    {
        public string Measurement = "";
        public string TagsCanonical = "";
        public long Ts;
        public readonly Dictionary<string, FieldValue> Fields = new(StringComparer.Ordinal);

        public abstract bool Advance();
    }

    private sealed class BufferPointCursor(List<BufferedPoint> points, HashSet<string>? requestedFields) : PointCursor
    {
        private int _index;

        public override bool Advance()
        {
            if (_index >= points.Count) return false;
            var first = points[_index];
            var ts = first.Compact.TimestampNs;
            var seriesKey = first.SeriesKey;
            Fields.Clear();
            while (_index < points.Count)
            {
                var p = points[_index];
                if (p.Compact.TimestampNs != ts || p.SeriesKey != seriesKey)
                    break;
                // Snapshot rows share immutable field arrays. Apply append sequence order so
                // later writes win, without creating a Point or tag/field dictionaries per row.
                var names = p.Series.FieldNames;
                for (var f = 0; f < names.Length; f++)
                {
                    if (p.Compact.Values[f] is { } value && (requestedFields == null || requestedFields.Contains(names[f])))
                        Fields[names[f]] = value;
                }
                _index++;
            }
            Measurement = seriesKey.Measurement;
            TagsCanonical = seriesKey.TagsCanonical;
            Ts = ts;
            return true;
        }
    }

    private sealed class SegmentPointCursor(
        TsdbEngine engine,
        string db,
        string rp,
        string segPath,
        string? meas,
        long? min,
        long? max,
        HashSet<string>? requestedFields,
        HashSet<string>? allowedTagsCanonical,
        StreamMergeContext context,
        CancellationToken cancellationToken) : PointCursor
    {
        private List<SegmentColumn>? _columns;
        private (string Meas, string Tags)[]? _series;
        private int[]? _columnSeriesOrdinals;
        private PriorityQueue<(int Col, int Row), (long Ts, int SeriesOrd, int Col)>? _heap;

        public override bool Advance()
        {
            if (!EnsureLoaded()) return false;
            if (!_heap!.TryPeek(out _, out var groupKey)) return false;

            var (ts, seriesOrd, _) = groupKey;
            Fields.Clear();
            while (_heap.TryPeek(out var entry, out var key) && key.Ts == ts && key.SeriesOrd == seriesOrd)
            {
                _heap.Dequeue();
                var column = _columns![entry.Col];
                Fields[column.Field] = column.Values[entry.Row];
                PushNext(entry.Col, entry.Row + 1);
            }

            var series = _series![seriesOrd];
            Measurement = series.Meas;
            TagsCanonical = series.Tags;
            Ts = ts;
            return true;
        }

        private bool EnsureLoaded()
        {
            if (_columns != null) return _columns.Count > 0;
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                _columns = engine.ReadSegmentColumns(db, rp, segPath, requestedFields, meas, min, max, allowedTagsCanonical);
            }
            catch (InvalidDataException) { _columns = []; return false; }
            catch (FileNotFoundException) { _columns = []; return false; }

            long points = 0;
            foreach (var column in _columns) points += column.Timestamps.Count;
            context.EstimatedBytes += points * 24;
            engine.CheckStreamMemoryBudget(context.EstimatedBytes);

            var seriesSet = new SortedSet<(string Meas, string Tags)>(SeriesOrdinalComparer.Instance);
            foreach (var column in _columns)
                seriesSet.Add((column.Measurement, column.TagsCanonical));
            _series = [.. seriesSet];
            var ordinals = new Dictionary<(string, string), int>();
            for (var i = 0; i < _series.Length; i++)
                ordinals[_series[i]] = i;

            _columnSeriesOrdinals = new int[_columns.Count];
            _heap = new PriorityQueue<(int, int), (long, int, int)>();
            for (var i = 0; i < _columns.Count; i++)
            {
                var column = _columns[i];
                _columnSeriesOrdinals[i] = ordinals[(column.Measurement, column.TagsCanonical)];
                PushNext(i, 0);
            }
            return true;
        }

        private void PushNext(int colIndex, int row)
        {
            var column = _columns![colIndex];
            var timestamps = column.Timestamps;
            while (row < timestamps.Count)
            {
                var ts = timestamps[row];
                if (min.HasValue && ts < min.Value) { row++; continue; }
                if (max.HasValue && ts > max.Value) return; // ascending: the rest are out of range
                _heap!.Enqueue((colIndex, row), (ts, _columnSeriesOrdinals![colIndex], colIndex));
                return;
            }
        }
    }

    private sealed class SeriesOrdinalComparer : IComparer<(string Meas, string Tags)>
    {
        public static readonly SeriesOrdinalComparer Instance = new();

        public int Compare((string Meas, string Tags) x, (string Meas, string Tags) y)
        {
            var c = string.CompareOrdinal(x.Meas, y.Meas);
            return c != 0 ? c : string.CompareOrdinal(x.Tags, y.Tags);
        }
    }

    private void CheckStreamMemoryBudget(long estimatedBytes)
    {
        if (_maxQueryMemoryBytes > 0 && estimatedBytes > _maxQueryMemoryBytes)
            throw new InvalidOperationException(
                $"query memory limit exceeded: {estimatedBytes} > {_maxQueryMemoryBytes} (reduce the time range, add a LIMIT, or raise Storage:MaxQueryMemoryBytes)");
    }

    private List<BufferedPoint> SnapshotBufferedForStream(string db, string rp,
        string? meas, long? min, long? max, HashSet<string>? allowedTagsCanonical, CancellationToken cancellationToken)
    {
        var buffered = new List<BufferedPoint>();
        var key = K(db, rp);
        var lk = GetLock(key);
        lk.EnterReadLock();
        try
        {
            foreach (var bp in BufferedCandidates(key, meas, allowedTagsCanonical, min, max))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (Match(bp, meas, min, max)) buffered.Add(bp);
            }
        }
        finally { lk.ExitReadLock(); }

        for (var i = 1; i < buffered.Count; i++)
        {
            if (CompareBufferedRows(buffered[i - 1], buffered[i]) <= 0) continue;
            // Timestamp/series-ordered writes are already in stream order. Sort only when
            // a late write or differing tag order makes this snapshot unordered.
            buffered.Sort(CompareBufferedRows);
            break;
        }

        return buffered;
    }

    private static int CompareBufferedRows(BufferedPoint a, BufferedPoint b)
    {
        var c = a.Compact.TimestampNs.CompareTo(b.Compact.TimestampNs);
        if (c != 0) return c;
        c = string.CompareOrdinal(a.SeriesKey.Measurement, b.SeriesKey.Measurement);
        if (c != 0) return c;
        c = string.CompareOrdinal(a.SeriesKey.TagsCanonical, b.SeriesKey.TagsCanonical);
        // List.Sort is unstable, and the snapshot can span two buffer generations.
        return c != 0 ? c : a.Seq.CompareTo(b.Seq);
    }

    /// <summary>
    /// Lower bound on the first point a segment can contribute to the stream, or null when the
    /// segment is irrelevant. Used to seed the merge heap without reading the segment's columns.
    /// </summary>
    private long? GetSegmentStreamLowerBound(string db, string rp, string segPath,
        string? meas, long? min, long? max, HashSet<string>? requestedFields,
        HashSet<string>? allowedTagsCanonical, List<FieldFilter>? fieldFilters)
    {
        IReadOnlyList<SegmentColumnMeta> metas;
        try { metas = ReadSegmentMetadataCached(segPath, db, rp).Metas; }
        catch (InvalidDataException) { return null; }
        catch (FileNotFoundException) { return null; }

        var any = false;
        var bound = long.MaxValue;
        foreach (var m in metas)
        {
            if (meas != null && m.Measurement != meas) continue;
            if (allowedTagsCanonical != null && !allowedTagsCanonical.Contains(m.TagsCanonical)) continue;
            if (requestedFields != null && !requestedFields.Contains(m.Field)) continue;
            if (min.HasValue && m.MaxTime < min.Value) continue;
            if (max.HasValue && m.MinTime > max.Value) continue;
            any = true;
            var b = min.HasValue ? Math.Max(m.MinTime, min.Value) : m.MinTime;
            if (b < bound) bound = b;
        }
        if (!any) return null;
        if (fieldFilters != null && fieldFilters.Count > 0
            && !CouldSegmentMatchFieldFilters(metas, meas, allowedTagsCanonical, fieldFilters))
            return null;
        return bound;
    }

    public IReadOnlyList<string> ListMeasurements(string db)
    {
        var r = _manifest.ListMeasurements(db).Concat(_schema.ListMeasurements(db)).Distinct(StringComparer.Ordinal).ToList();
        // WAL-only writes to non-default retention policies must be visible too, not just the
        // default RP's buffer.
        var bufferedKeys = _buf.Keys.Where(key => key.StartsWith(db + "|", StringComparison.Ordinal))
            .Concat(_flushing.Keys.Where(key => key.StartsWith(db + "|", StringComparison.Ordinal)))
            .Distinct(StringComparer.Ordinal)
            .ToList();
        foreach (var key in bufferedKeys)
        {
            var lk = GetLock(key);
            lk.EnterReadLock();
            try
            {
                if (_buf.TryGetValue(key, out var buf))
                    foreach (var p in buf)
                        if (!r.Contains(p.Series.Measurement))
                            r.Add(p.Series.Measurement);
                if (_flushing.TryGetValue(key, out var fg))
                    foreach (var p in fg.Points)
                        if (!r.Contains(p.Series.Measurement))
                            r.Add(p.Series.Measurement);
            }
            finally { lk.ExitReadLock(); }
        }
        return r.Order().ToArray();
    }

    public IReadOnlyList<string> ListTagKeys(string db, string? m) => _manifest.GetTagKeys(db, m);
    public IReadOnlyList<(string Key, string Value)> ListTagValues(string db, string? m, string key) => _manifest.GetTagValues(db, m, key);
    public IReadOnlyList<(string Field, FieldKind Kind)> ListFieldKeys(string db, string? m) => _schema.GetFields(db, m);
    public SchemaRegistry Schema => _schema;
    public Manifest Meta => _manifest;
    public TombstoneStore Tombstones => _tombstones;
    public string RootPath => _root;
    public IReadOnlyList<string> GetSeriesForTagValue(string db, string measurement, string tagKey, string tagValue) =>
        _manifest.GetSeriesForTagValue(db, measurement, tagKey, tagValue);
    public IReadOnlyList<string> GetSeriesForTagKey(string db, string measurement, string tagKey) =>
        _manifest.GetSeriesForTagKey(db, measurement, tagKey);
    public IReadOnlyList<string> GetSeriesForTagRegex(string db, string measurement, string tagKey, string pattern, bool negate = false) =>
        _manifest.GetSeriesForTagRegex(db, measurement, tagKey, pattern, negate);

public long GetBufferedPointCount()
{
return Interlocked.Read(ref _bufferedPointCount);
}

public long GetBufferedByteCount()
{
return Interlocked.Read(ref _bufferedByteCount);
}

public long GetFlushSnapshotPointCount() => Interlocked.Read(ref _flushSnapshotPointCount);
public long GetFlushSnapshotByteCount() => Interlocked.Read(ref _flushSnapshotByteCount);

    public LastValueCache LastValueCache => _lastValueCache;

    public bool TryGetLastValue(string db, string rp, string measurement, string tagsCanonical, out Point point)
    {
        if (!_lastValueCache.TryGet(db, rp, measurement, tagsCanonical, out point)) return false;
        var cutoff = GetRetentionCutoffNs(db, rp);
        return !cutoff.HasValue || point.TimestampNs >= cutoff.Value;
    }

    public IReadOnlyList<Point> GetLastValuesForMeasurement(string db, string rp, string measurement, HashSet<string>? allowedTags = null)
    {
        var points = _lastValueCache.GetForMeasurement(db, rp, measurement, allowedTags);
        var cutoff = GetRetentionCutoffNs(db, rp);
        if (!cutoff.HasValue) return points;
        return points.Where(p => p.TimestampNs >= cutoff.Value).ToList();
    }

    public int GetLastValueCacheCount() => _lastValueCache.Count;

    public List<Point> ReadBufferedPoints(string db, string rp, string? meas, long? min, long? max,
        HashSet<string>? requestedFields = null, HashSet<string>? allowedTagsCanonical = null)
    {
        min = ApplyRetentionMin(db, rp, min);
        var res = new List<Point>();
        var lk = GetLock(K(db, rp));
        lk.EnterReadLock();
        try
        {
            var key = K(db, rp);
            var matched = BufferedCandidates(key, meas, allowedTagsCanonical, min, max)
                .Where(p => Match(p, meas, min, max))
                .Select(p => p.ToPoint());
            if (requestedFields != null)
            {
                matched = matched.Select(p => new Point
                {
                    Measurement = p.Measurement,
                    Tags = p.Tags,
                    TimestampNs = p.TimestampNs,
                    Fields = p.Fields.Where(f => requestedFields.Contains(f.Key)).ToDictionary(f => f.Key, f => f.Value)
                });
            }
            res.AddRange(matched);
        }
        finally { lk.ExitReadLock(); }
        return res;
    }

    public BufferedStatsSnapshot ReadBufferedStats(string db, string rp, string? meas, long? min, long? max,
        HashSet<string>? requestedFields = null, HashSet<string>? allowedTagsCanonical = null)
    {
        min = ApplyRetentionMin(db, rp, min);
        var fields = new Dictionary<string, BufferedFieldStats>(StringComparer.Ordinal);
        long matchedPoints = 0;
        long maxTime = 0;
        var lk = GetLock(K(db, rp));
        lk.EnterReadLock();
        try
        {
            var key = K(db, rp);
            foreach (var buffered in BufferedCandidates(key, meas, allowedTagsCanonical, min, max))
            {
                if (!Match(buffered, meas, min, max))
                    continue;

                matchedPoints++;
                var ts = buffered.Compact.TimestampNs;
                maxTime = Math.Max(maxTime, ts);
                var desc = buffered.Series;
                var vals = buffered.Compact.Values;
                for (var f = 0; f < desc.FieldNames.Length; f++)
                {
                    if (!vals[f].HasValue) continue;
                    var field = desc.FieldNames[f];
                    if (requestedFields != null && !requestedFields.Contains(field))
                        continue;
                    var number = vals[f]!.Value.AsDouble();
                    if (!number.HasValue)
                        continue;
                    fields[field] = fields.TryGetValue(field, out var stats)
                        ? stats.Add(number.Value)
                        : BufferedFieldStats.Single(number.Value);
                }
            }
        }
        finally { lk.ExitReadLock(); }
        return new BufferedStatsSnapshot(matchedPoints, maxTime, fields);
    }

    public List<SegmentColumnMeta> ReadSegmentMetadata(string db, string rp, string? meas, long? min, long? max,
        HashSet<string>? requestedFields = null, HashSet<string>? allowedTagsCanonical = null, CancellationToken cancellationToken = default)
    {
        return ReadSegmentMetadataWithStats(db, rp, meas, min, max, requestedFields, allowedTagsCanonical, cancellationToken).Metas;
    }

    public SegmentMetadataQueryResult ReadSegmentMetadataWithStats(string db, string rp, string? meas, long? min, long? max,
        HashSet<string>? requestedFields = null, HashSet<string>? allowedTagsCanonical = null, CancellationToken cancellationToken = default)
    {
        min = ApplyRetentionMin(db, rp, min);
        using var segmentRead = AcquireSegmentRead(cancellationToken);
        long retainedMetadataBytes = 0;
        // Conservative retained-record charge, including names. File-level
        // cache admission and per-query selection have independent budgets.
        void Charge(SegmentColumnMeta m)
        {
            var bytes = 384L + 2L * (m.Measurement.Length + m.TagsCanonical.Length + m.Field.Length);
            CheckStreamMemoryBudget(Interlocked.Add(ref retainedMetadataBytes, bytes));
        }
        if (meas != null && allowedTagsCanonical != null
            && (allowedTagsCanonical.Count <= 1 || _segmentMetadataIndexReady.ContainsKey(K(db, rp))))
        {
            // Only a complete RP index can answer directly. On a capped RP,
            // scan each file once and filter all selected tags together below
            // instead of rereading uncached footers for every selected series.
            // Many selected series may live in one physical segment. Keep
            // every series' metadata, while counting each file only once.
            // Assigning by path alone used to overwrite all but one series.
            var files = new Dictionary<string, bool>(StringComparer.OrdinalIgnoreCase);
            var indexedResult = new List<SegmentColumnMeta>();
            foreach (var tags in allowedTagsCanonical)
                foreach (var (path, metadata) in EnumerateSeriesSegmentMetadata(db, rp, meas, tags, min, max, cancellationToken))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    files[path] = metadata.UsedFooter;
                    foreach (var m in metadata.Metas)
                        if ((!min.HasValue || m.MaxTime >= min.Value)
                            && (!max.HasValue || m.MinTime <= max.Value)
                            && (requestedFields == null || requestedFields.Contains(m.Field)))
                        {
                            Charge(m);
                            indexedResult.Add(m);
                        }
                }
            return new SegmentMetadataQueryResult(indexedResult, files.Values.Count(usedFooter => usedFooter),
                files.Values.Count(usedFooter => !usedFooter));
        }

        var reads = new System.Collections.Concurrent.ConcurrentBag<(IReadOnlyList<SegmentColumnMeta> Metas, bool UsedFooter)>();
        Parallel.ForEach(
            ListReadableSegments(db, rp, min, max),
            new ParallelOptions { CancellationToken = cancellationToken,
                MaxDegreeOfParallelism = Math.Min(Environment.ProcessorCount,
                    _segmentMetadataIndexIncomplete.ContainsKey(K(db, rp)) ? 4 : 8) },
            segment =>
            {
                try
                {
                    var read = ReadSegmentMetadataCached(segment.SegPath, db, rp);
                    var filtered = read.Metas.Where(m => (meas == null || m.Measurement == meas)
                        && (!min.HasValue || m.MaxTime >= min.Value)
                        && (!max.HasValue || m.MinTime <= max.Value)
                        && (requestedFields == null || requestedFields.Contains(m.Field))
                        && (allowedTagsCanonical == null || allowedTagsCanonical.Contains(m.TagsCanonical))).ToList();
                    foreach (var meta in filtered) Charge(meta);
                    reads.Add((filtered, read.UsedFooter));
                }
                catch (InvalidDataException) { }
                catch (FileNotFoundException) { }
            });

        var result = new List<SegmentColumnMeta>();
        var footerHits = 0;
        var fullReads = 0;
        foreach (var metadata in reads)
        {
            if (metadata.UsedFooter) footerHits++;
            else fullReads++;
            result.AddRange(metadata.Metas);
        }
        return new SegmentMetadataQueryResult(result, footerHits, fullReads);
    }

    public sealed record PointCountResult(Dictionary<string, long> FieldCounts, long MaxTimestampNs,
        long ScannedPoints, long PeakEstimatedBytes = 0);

    private sealed class CountBlockPlan(SegmentColumnMeta meta)
    {
        public readonly SegmentColumnMeta Meta = meta;
        public CountOverlapCluster? Cluster;
    }

    private sealed record CountSegmentPlan(string Path, Dictionary<int, CountBlockPlan> Blocks);

    private sealed class CountOverlapCluster(string field, int blockCount, long upperPoints, List<long> buffered)
    {
        public readonly string Field = field;
        public readonly long UpperPoints = upperPoints;
        public readonly List<long> Buffered = buffered;
        public int Remaining = blockCount;
        public int Batch;
        public HashSet<long>? Timestamps;
    }

    /// <summary>
    /// Exact COUNT fallback when metadata aggregation cannot prove disjointness.
    /// Decode timestamps only; isolated blocks are counted and discarded one at
    /// a time. Only genuinely overlapping segment/buffer ranges need a timestamp
    /// union, and those clusters are processed in memory-budgeted batches.
    /// </summary>
    public PointCountResult? CountPointsByField(
        string db, string rp, string? measurement, long? min, long? max,
        HashSet<string>? requestedFields, HashSet<string>? allowedTagsCanonical,
        CancellationToken cancellationToken)
    {
        min = ApplyRetentionMin(db, rp, min);
        using var segmentRead = AcquireSegmentRead(cancellationToken);
        _queryGate.Wait(cancellationToken);
        try
        {
            return CountTimestampRanges(db, rp, measurement, min, max, requestedFields, allowedTagsCanonical, cancellationToken);
        }
        finally { _queryGate.Release(); }
    }

    private PointCountResult? CountTimestampRanges(string db, string rp, string? measurement, long? min, long? max,
        HashSet<string>? requestedFields, HashSet<string>? allowedTagsCanonical, CancellationToken cancellationToken)
    {
        var hasTombstones = _tombstones.HasTombstones(db);
        // Snapshot compact rows BEFORE listing segments. A concurrent flush
        // can publish afterwards (deduplicated by overlap planning), but
        // cannot make acknowledged rows disappear between the two snapshots.
        var key = K(db, rp);
        var buffered = new List<BufferedPoint>();
        var lk = GetLock(key);
        lk.EnterReadLock();
        try
        {
            foreach (var point in BufferedCandidates(key, measurement, allowedTagsCanonical, min, max))
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (!Match(point, measurement, min, max)) continue;
                buffered.Add(point);
                if ((buffered.Count & 1023) == 0) CheckStreamMemoryBudget(buffered.Count * 16L);
            }
        }
        finally { lk.ExitReadLock(); }

        // Account conservatively for List spare capacity and per-key/hash
        // overhead. No materialized Point/field dictionaries are needed.
        long planningBytes = 512 + buffered.Count * 16L;
        var peakBytes = planningBytes;
        CheckStreamMemoryBudget(planningBytes);
        var bufferByField = new Dictionary<(string Measurement, string Tags, string Field), HashSet<long>>();
        var groups = new Dictionary<(string Measurement, string Tags, string Field), List<CountBlockPlan>>();
        var totals = new Dictionary<string, long>(StringComparer.Ordinal);
        long scannedPoints = 0;
        long maxTime = 0;
        void AddTotal(string field, long count)
        {
            if (count > 0) totals[field] = checked(totals.GetValueOrDefault(field) + count);
        }

        foreach (var p in buffered)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var ts = p.Compact.TimestampNs;
            var meas = p.Series.Measurement;
            var tags = p.SeriesKey.TagsCanonical;
            if (hasTombstones && _tombstones.IsColumnDeleted(db, meas, tags, ts, ts, rp)) continue;
            maxTime = Math.Max(maxTime, ts);
            scannedPoints++;
            for (var i = 0; i < p.Series.FieldNames.Length; i++)
            {
                if (!p.Compact.Values[i].HasValue) continue;
                var field = p.Series.FieldNames[i];
                if (requestedFields != null && !requestedFields.Contains(field)) continue;
                var identity = (meas, tags, field);
                if (!bufferByField.TryGetValue(identity, out var times))
                {
                    bufferByField[identity] = times = [];
                    planningBytes += 192;
                }
                if (times.Add(ts)) planningBytes += 96; // set plus later sorted/buffer lists
                CheckStreamMemoryBudget(planningBytes);
            }
        }
        buffered.Clear();

        var plans = new List<CountSegmentPlan>();
        long blockScratch = 0;
        foreach (var (path, _) in ListReadableSegments(db, rp, min, max))
        {
            cancellationToken.ThrowIfCancellationRequested();
            IReadOnlyList<SegmentColumnMeta> metas;
            try { metas = ReadSegmentMetadataCached(path).Metas; }
            catch (InvalidDataException) { continue; }
            catch (FileNotFoundException) { continue; }

            var blocks = new Dictionary<int, CountBlockPlan>();
            for (var i = 0; i < metas.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var m = metas[i];
                if ((measurement != null && m.Measurement != measurement)
                    || (min.HasValue && m.MaxTime < min.Value)
                    || (max.HasValue && m.MinTime > max.Value)
                    || (requestedFields != null && !requestedFields.Contains(m.Field))
                    || (allowedTagsCanonical != null && !allowedTagsCanonical.Contains(m.TagsCanonical)))
                    continue;
                if (m.PointCount < 0 || m.MinTime > m.MaxTime) throw new InvalidDataException("invalid count metadata");
                // Decoder, bounds/tombstone slices and (rare unsorted legacy
                // block) an exact distinct set may coexist for one block.
                // Reserve conservatively before reading any selected block.
                blockScratch = Math.Max(blockScratch, 512 + 112L * m.PointCount);
                var identity = (m.Measurement, m.TagsCanonical, m.Field);
                if (!groups.TryGetValue(identity, out var refs))
                {
                    groups[identity] = refs = [];
                    planningBytes += 192;
                }
                var block = new CountBlockPlan(m);
                blocks.Add(i, block);
                refs.Add(block);
                // The plan holds the metadata itself if the shared cache could
                // not admit this file. Include strings/stats plus plan and
                // dictionary/list/ordinal storage conservatively.
                planningBytes += 512L + 2L * (m.Measurement.Length + m.TagsCanonical.Length + m.Field.Length);
                CheckStreamMemoryBudget(planningBytes + blockScratch);
            }
            if (blocks.Count > 0) plans.Add(new CountSegmentPlan(path, blocks));
        }

        var clusters = new List<CountOverlapCluster>();
        foreach (var (identity, refs) in groups)
        {
            cancellationToken.ThrowIfCancellationRequested();
            refs.Sort(static (a, b) => a.Meta.MinTime.CompareTo(b.Meta.MinTime));
            var bufferTimes = bufferByField.TryGetValue(identity, out var bufferSet)
                ? bufferSet.Order().ToList() : [];
            var bi = 0;
            for (var start = 0; start < refs.Count;)
            {
                var rangeMin = refs[start].Meta.MinTime;
                var rangeMax = refs[start].Meta.MaxTime;
                long upper = refs[start].Meta.PointCount;
                var end = start + 1;
                // Form transitive overlap clusters within exactly one
                // measurement/series/field. Touching endpoints also overlap.
                while (end < refs.Count && refs[end].Meta.MinTime <= rangeMax)
                {
                    rangeMax = Math.Max(rangeMax, refs[end].Meta.MaxTime);
                    upper = checked(upper + refs[end].Meta.PointCount);
                    end++;
                }
                var outside = bi;
                while (bi < bufferTimes.Count && bufferTimes[bi] < rangeMin) bi++;
                AddTotal(identity.Field, bi - outside);
                var inside = bi;
                while (bi < bufferTimes.Count && bufferTimes[bi] <= rangeMax) bi++;
                var bufferCount = bi - inside;
                if (end - start > 1 || bufferCount > 0)
                {
                    var cluster = new CountOverlapCluster(identity.Field, end - start,
                        checked(upper + bufferCount), bufferTimes.GetRange(inside, bufferCount));
                    clusters.Add(cluster);
                    for (var i = start; i < end; i++) refs[i].Cluster = cluster;
                    planningBytes += 192;
                    CheckStreamMemoryBudget(planningBytes + blockScratch);
                }
                // Single block and no buffered overlap: decode/count directly,
                // without ever retaining a database-wide set of timestamps.
                start = end;
            }
            AddTotal(identity.Field, bufferTimes.Count - bi);
        }
        // Buffer-only series never overlap a disk block.
        foreach (var (identity, times) in bufferByField)
            if (!groups.ContainsKey(identity)) AddTotal(identity.Field, times.Count);
        bufferByField.Clear();
        groups.Clear();

        // Each overlapping cluster is an independent union. Use bounded
        // batches when a collection of clusters cannot safely coexist.
        // 64 B/possible point conservatively covers HashSet storage/spare
        // capacity. A single pathological cluster is rejected explicitly
        // rather than allocating until the process runs out of memory.
        CheckStreamMemoryBudget(planningBytes + blockScratch);
        var allowance = _maxQueryMemoryBytes - planningBytes - blockScratch;
        var batch = 0;
        long batchBytes = 0;
        foreach (var cluster in clusters)
        {
            var estimated = checked(64L * cluster.UpperPoints);
            CheckStreamMemoryBudget(planningBytes + blockScratch + estimated);
            if (batchBytes + estimated > allowance)
            {
                batch++;
                batchBytes = 0;
            }
            cluster.Batch = batch;
            batchBytes += estimated;
            peakBytes = Math.Max(peakBytes, planningBytes + blockScratch + batchBytes);
        }
        peakBytes = Math.Max(peakBytes, planningBytes + blockScratch);

        for (var currentBatch = 0; currentBatch <= batch; currentBatch++)
        {
            foreach (var plan in plans)
            {
                cancellationToken.ThrowIfCancellationRequested();
                var selected = new HashSet<int>();
                foreach (var (ordinal, block) in plan.Blocks)
                    if ((block.Cluster?.Batch ?? 0) == currentBatch) selected.Add(ordinal);
                if (selected.Count == 0) continue;
                var seen = 0;
                foreach (var (ordinal, column) in SegmentReader.EnumerateTimestampColumns(plan.Path, requestedFields,
                    measurement, min, max, allowedTagsCanonical, selected, cancellationToken))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (!plan.Blocks.TryGetValue(ordinal, out var block) ||
                        block.Meta.Measurement != column.Measurement || block.Meta.TagsCanonical != column.TagsCanonical ||
                        block.Meta.Field != column.Field || block.Meta.MinTime != column.MinTime ||
                        block.Meta.MaxTime != column.MaxTime)
                        throw new InvalidDataException("count block metadata changed during read");
                    seen++;
                    var timestamps = column.Timestamps;
                    if (hasTombstones)
                        timestamps = _tombstones.FilterTimestampsDeleted(db, column.Measurement,
                            column.TagsCanonical, timestamps, rp);
                    scannedPoints += timestamps.Count;
                    if (block.Cluster is { } cluster)
                    {
                        cluster.Timestamps ??= new HashSet<long>(cluster.Buffered);
                        foreach (var ts in timestamps)
                        {
                            cancellationToken.ThrowIfCancellationRequested();
                            cluster.Timestamps.Add(ts);
                            maxTime = Math.Max(maxTime, ts);
                        }
                        if (--cluster.Remaining == 0)
                        {
                            AddTotal(cluster.Field, cluster.Timestamps.Count);
                            cluster.Timestamps = null;
                        }
                    }
                    else if (timestamps.Count != 0)
                    {
                        // Writer-produced blocks are sorted; retain exact
                        // distinct behavior even for legacy out-of-order data.
                        long distinct = 1;
                        var ordered = true;
                        maxTime = Math.Max(maxTime, timestamps[0]);
                        for (var i = 1; i < timestamps.Count; i++)
                        {
                            cancellationToken.ThrowIfCancellationRequested();
                            var ts = timestamps[i];
                            maxTime = Math.Max(maxTime, ts);
                            if (ts < timestamps[i - 1]) ordered = false;
                            if (ts != timestamps[i - 1]) distinct++;
                        }
                        if (!ordered)
                            distinct = timestamps.ToHashSet().Count;
                        AddTotal(column.Field, distinct);
                    }
                }
                // Don't report a partial count after an I/O/structural change
                // during enumeration. A previously quarantined segment was
                // excluded when the plan was built.
                if (seen != selected.Count) throw new InvalidDataException("incomplete count segment scan");
            }
        }

        if (clusters.Any(c => c.Remaining != 0))
            throw new InvalidDataException("incomplete count overlap cluster");
        return totals.Count == 0 ? null : new PointCountResult(totals, maxTime, scannedPoints, peakBytes);
    }

    public CompactionStatsSnapshot GetCompactionStats() => _compactor.GetStats();
    public StorageHealth Health => _health;
    public int CompactNow()
    {
        return _compactor.CompactAll();
    }

    internal void CompactImportSegments(string db, string rp, bool finish)
    {
        FlushAll();
        _compactor.CompactImportSegments(db, rp, finish);
    }

    private void RunCompaction()
    {
        if (IsBackupInProgress()) return; // a compaction during backup would delete/rename copied segments
        try
        {
            _compactor.CompactAll();
        }
        catch (Exception ex) { _health.RecordFailure("compaction", ex); }
    }

    public void DropDatabase(string db)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        FlushDatabase(db);
        var dbDir = Path.Combine(_root, "db", db);
        if (Directory.Exists(dbDir))
        {
            try { Directory.Delete(dbDir, true); }
            catch (Exception ex)
            {
                // A failed delete leaves an orphan directory on disk. Manifest has already dropped the
                // catalog entry, so the data becomes invisible but keeps occupying space; surface it
                // so an operator can clean up manually.
                _health.RecordFailure("drop_database_delete", ex);
            }
        }
        SegmentReader.ClearQuarantinedByPrefix(dbDir);
        InvalidateSegmentMetadataIndex();
        _manifest.DropDatabase(db); _manifest.SaveIfDirty(); _tombstones.DropDatabase(db);
        _schema.RemoveDatabase(db);
        _schema.SaveIfDirty();
        foreach (var ensured in _ensuredDbRp.Keys.Where(k => k.StartsWith(db + "|", StringComparison.Ordinal)).ToList())
            _ensuredDbRp.TryRemove(ensured, out _);
        _lastValueCache.ClearDb(db);
        _globalLock.EnterWriteLock();
        try { foreach (var k in _buf.Keys.Where(k => k.StartsWith(db + "|")).ToList()) { if (_buf[k].Count > 0) { Interlocked.Add(ref _bufferedPointCount, -_buf[k].Count); } _buf.TryRemove(k, out _); _bufBySeries.TryRemove(k, out _); _bufferTimeBounds.TryRemove(k, out _); // Do NOT dispose the removed lock: another thread may have obtained it via GetLock's
        // GetOrAdd right before the removal, and disposing it would pull an ObjectDisposedException
        // out from under that thread. The lock object is tiny and GC-collectable once unreferenced.
        _locks.TryRemove(k, out _); _bufferReplayFloors.TryRemove(k, out _); _lastBufferWriteTicks.TryRemove(k, out _); } if (_maxBufferBytes > 0) RecalculateBufferedBytes(); }
        finally { _globalLock.ExitWriteLock(); }
        lock (_seriesKeysGate) _seriesKeys.TryRemove(db, out _);
    }

    public void DropMeasurement(string db, string measurement)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        // One tombstone per retention policy: a database-wide tombstone could never be retired by
        // per-RP compaction, so deleted data would keep costing read-time filtering forever.
        foreach (var rp in _manifest.ListRetentionPolicies(db).Select(r => r.Name).DefaultIfEmpty("autogen"))
            _tombstones.AddMeasurementDelete(db, measurement, retentionPolicy: rp);
        _manifest.RemoveMeasurementIndex(db, measurement);
        RemoveTrackedSeriesKeys(db, key => key.Measurement == measurement);
        _schema.RemoveMeasurement(db, measurement);
        _schema.SaveIfDirty();
        _lastValueCache.RemoveMeasurement(db, measurement);
        foreach (var rp in _manifest.ListRetentionPolicies(db).Select(r => r.Name).DefaultIfEmpty("autogen"))
        {
            var key = K(db, rp);
            _globalLock.EnterWriteLock();
            try
            {
                var lk = GetLock(key, alreadyHoldingGlobalWrite: true);
                lk.EnterWriteLock();
                try
                {
                    if (_buf.TryGetValue(key, out var list))
                    {
                        var removed = list.RemoveAll(p => p.Series.Measurement == measurement);
                        if (removed > 0) { Interlocked.Add(ref _bufferedPointCount, -removed); if (_maxBufferBytes > 0) RecalculateBufferedBytes(); }
                        RebuildBufferSeriesIndex(key, list);
                        UpdateBufferReplayFloor(key, list, forceRecalculate: true);
                    }
                }
                finally { lk.ExitWriteLock(); }
            }
            finally { _globalLock.ExitWriteLock(); }
        }
    }

    public void DeleteFromMeasurement(string db, string measurement, long? minTime, long? maxTime)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        foreach (var rp in _manifest.ListRetentionPolicies(db).Select(r => r.Name).DefaultIfEmpty("autogen"))
        {
            _tombstones.AddMeasurementDelete(db, measurement, minTime, maxTime, rp);
            DeleteBuffered(db, rp, measurement, minTime, maxTime, _ => true);
        }
    }

    public void DeleteFromMeasurement(string db, string rp, string measurement, long? minTime, long? maxTime)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rp);
        _tombstones.AddMeasurementDelete(db, measurement, minTime, maxTime, rp);
        DeleteBuffered(db, rp, measurement, minTime, maxTime, _ => true);
    }

    public void DeleteFromMeasurement(string db, string measurement, long? minTime, long? maxTime, Predicate<Point> predicate)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        foreach (var rp in _manifest.ListRetentionPolicies(db).Select(r => r.Name).DefaultIfEmpty("autogen"))
        {
            var matches = ReadAllPoints(db, rp, measurement, minTime, maxTime)
                .Where(p => predicate(p))
                .GroupBy(p => SeriesKey.From(p).TagsCanonical);

            foreach (var group in matches)
            {
                _tombstones.AddSeriesDeletes(db, measurement, group.Select(point => (group.Key, (long?)point.TimestampNs, (long?)point.TimestampNs)), rp);
            }

            DeleteBuffered(db, rp, measurement, minTime, maxTime, predicate);
        }
    }

    public void DeleteFromMeasurement(string db, string rp, string measurement, long? minTime, long? maxTime, Predicate<Point> predicate)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rp);
        var matches = ReadAllPoints(db, rp, measurement, minTime, maxTime)
            .Where(p => predicate(p))
            .GroupBy(p => SeriesKey.From(p).TagsCanonical);

        foreach (var group in matches)
        {
            _tombstones.AddSeriesDeletes(db, measurement, group.Select(point => (group.Key, (long?)point.TimestampNs, (long?)point.TimestampNs)), rp);
        }

        DeleteBuffered(db, rp, measurement, minTime, maxTime, predicate);
    }

    public void DropSeries(string db, string? measurement, List<string> tagsCanonical)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        if (measurement == null)
        {
            foreach (var m in ListMeasurements(db))
                DropSeries(db, m, tagsCanonical);
            return;
        }

        var tagSet = new HashSet<string>(tagsCanonical, StringComparer.Ordinal);
        _manifest.RemoveSeriesIndex(db, measurement, tagSet);
        RemoveTrackedSeriesKeys(db, key => key.Measurement == measurement && tagSet.Contains(key.TagsCanonical));
        _lastValueCache.RemoveSeriesBatch(db, measurement, tagSet);

        foreach (var rp in _manifest.ListRetentionPolicies(db).Select(r => r.Name).DefaultIfEmpty("autogen"))
        {
            _tombstones.AddSeriesDeletes(db, measurement, tagSet.Select(tags => (tags, (long?)null, (long?)null)), rp);
            var key = K(db, rp);
            _globalLock.EnterWriteLock();
            try
            {
                var lk = GetLock(key, alreadyHoldingGlobalWrite: true);
                lk.EnterWriteLock();
                try
                {
                    if (_buf.TryGetValue(key, out var list))
                    {
                        var removed = list.RemoveAll(p => p.Series.Measurement == measurement && tagSet.Contains(p.SeriesKey.TagsCanonical));
                        if (removed > 0) { Interlocked.Add(ref _bufferedPointCount, -removed); if (_maxBufferBytes > 0) RecalculateBufferedBytes(); }
                        RebuildBufferSeriesIndex(key, list);
                        UpdateBufferReplayFloor(key, list, forceRecalculate: true);
                    }
                }
                finally { lk.ExitWriteLock(); }
            }
            finally { _globalLock.ExitWriteLock(); }
        }
    }

    public bool DropShard(int shardId)
    {
        _writeCatalogGate.EnterWriteLock();
        try
        {
            _compactor.Pause();
            try
            {
                if (!_compactor.WaitForIdle(TimeSpan.FromSeconds(60)))
                    throw new InvalidOperationException("compaction is still running; retry dropping the shard once it finishes");

                // Drain all accepted writes while the catalog gate blocks new appends. This also
                // checkpoints their WAL records before the shard's segments are removed.
                FlushAll();

                using (_segmentPublication.Publish())
                {
                    foreach (var db in _manifest.ListDatabases())
                    {
                        foreach (var rp in _manifest.ListRetentionPolicies(db).Select(r => r.Name))
                        {
                            var shard = _manifest.GetShards(db, rp).FirstOrDefault(s => s.Id == shardId);
                            if (shard == null) continue;

                            var dir = _shards.ShardDir(db, rp, shardId);
                            if (Directory.Exists(dir))
                                Directory.Delete(dir, recursive: true);
                            SegmentReader.ClearQuarantinedByPrefix(dir);
                            InvalidateSegmentMetadataIndex();
                            _lastValueCache.EvictWhere(
                                db,
                                rp,
                                (_, point) => point.TimestampNs >= shard.StartTimeNs && point.TimestampNs < shard.EndTimeNs);
                            _manifest.RemoveShardGroup(db, rp, shardId);
                            var surviving = RebuildTrackedSeriesKeys(db);
                            SyncManifestIndexesAndSchema(db, surviving);
                            return true;
                        }
                    }
                }
                return false;
            }
            finally { _compactor.Resume(); }
        }
        finally { _writeCatalogGate.ExitWriteLock(); }
    }

    /// <summary>
    /// Drops a retention policy completely: buffered points, shard directory, manifest entry,
    /// last-value cache entries and the tracked series keys that only existed there.
    /// </summary>
    public bool DropRetentionPolicy(string db, string rp)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rp);
        if (_manifest.GetRp(db, rp) == null) return false;

        var key = K(db, rp);
        _writeCatalogGate.EnterWriteLock();
        try
        {
            _compactor.Pause();
            try
            {
                if (!_compactor.WaitForIdle(TimeSpan.FromSeconds(60)))
                    throw new InvalidOperationException("compaction is still running; retry dropping the retention policy once it finishes");

                // Drain every accepted WAL write before deleting this RP. With writes paused,
                // FlushAll can safely checkpoint past the RP's records so they cannot replay
                // into a newly-created RP with the same name after restart.
                FlushAll();

                using (_segmentPublication.Publish())
                {
                    var rpDir = Path.Combine(_root, "db", db, rp);
                    if (Directory.Exists(rpDir))
                        Directory.Delete(rpDir, recursive: true);

                    SegmentReader.ClearQuarantinedByPrefix(rpDir);
                    InvalidateSegmentMetadataIndex();
                    _tombstones.DropRetentionPolicy(db, rp);
                    _manifest.DropRetentionPolicy(db, rp);
                    _manifest.SaveIfDirty();

                    _lastValueCache.EvictWhere(db, rp, static (_, _) => true);
                    _ensuredDbRp.TryRemove(key, out _);
                    var surviving = RebuildTrackedSeriesKeys(db);
                    SyncManifestIndexesAndSchema(db, surviving);
                }
            }
            finally { _compactor.Resume(); }
        }
        finally { _writeCatalogGate.ExitWriteLock(); }

        return true;
    }

    /// <summary>
    /// Recomputes the tracked series-key set for a database from surviving segments and buffered
    /// points. Used after DROP SHARD / DROP RETENTION POLICY so dropped series stop occupying the
    /// cardinality budget and are re-indexed when written again.
    /// </summary>
    private HashSet<SeriesKey> RebuildTrackedSeriesKeys(string db)
    {
        var rebuilt = new HashSet<SeriesKey>();
        try
        {
            foreach (var (rp, shard) in _manifest.GetAllShards(db))
            {
                var dir = _shards.ShardDir(db, rp, shard.Id);
                if (!Directory.Exists(dir)) continue;
                foreach (var file in shard.SegmentFiles)
                {
                    var segmentPath = Path.Combine(dir, file);
                    if (!File.Exists(segmentPath)) continue;
                    try
                    {
                        foreach (var meta in ReadSegmentMetadataCached(segmentPath, db, rp).Metas)
                            rebuilt.Add(new SeriesKey(meta.Measurement, meta.TagsCanonical));
                    }
                    catch (InvalidDataException) { }
                    catch (IOException) { }
                }
            }
        }
        catch (Exception ex) when (ex is IOException or UnauthorizedAccessException) { }

        var bufferedKeys = _buf.Keys.Where(key => key.StartsWith(db + "|", StringComparison.Ordinal))
            .Concat(_flushing.Keys.Where(key => key.StartsWith(db + "|", StringComparison.Ordinal)))
            .Distinct(StringComparer.Ordinal)
            .ToList();
        foreach (var key in bufferedKeys)
        {
            var lk = GetLock(key);
            lk.EnterReadLock();
            try
            {
                if (_buf.TryGetValue(key, out var points))
                    foreach (var point in points)
                        rebuilt.Add(point.SeriesKey);
                if (_flushing.TryGetValue(key, out var fg))
                    foreach (var point in fg.Points)
                        rebuilt.Add(point.SeriesKey);
            }
            finally { lk.ExitReadLock(); }
        }

        lock (_seriesKeysGate)
        {
            if (rebuilt.Count == 0) _seriesKeys.TryRemove(db, out _);
            else _seriesKeys[db] = rebuilt;
        }
        return rebuilt;
    }

    /// <summary>
    /// Rebuilds the manifest series/tag indexes for a database from a known-surviving series set
    /// (used after DROP SHARD / DROP RETENTION POLICY) and prunes schema entries without data.
    /// </summary>
    private void SyncManifestIndexesAndSchema(string db, HashSet<SeriesKey> surviving)
    {
        foreach (var measurement in _manifest.ListMeasurements(db))
            _manifest.RemoveMeasurementIndex(db, measurement);

        if (surviving.Count > 0)
            _manifest.UpdateIndexes(db, surviving
                .Select(key => (key.Measurement, key.TagsCanonical, ParseTags(key.TagsCanonical)))
                .ToList());

        var measurements = new HashSet<string>(surviving.Select(key => key.Measurement), StringComparer.Ordinal);
        _schema.PruneMeasurements(db, measurements);
        _schema.SaveIfDirty();
    }

    private void DeleteBuffered(string db, string rp, string measurement, long? minTime, long? maxTime, Predicate<Point> predicate)
    {
        // Tombstone-driven delete may invalidate last-value entries; evict affected series
        // (tombstones for flushed data are applied at read time, but cache must not return stale last)
        var deleteAffectsCache = true; // conservative: any delete on measurement evicts its series
        if (deleteAffectsCache)
        {
            // evict all series of this measurement from cache for the affected rp; precise per-series
            // predicate check would need point scan, so we invalidate measurement scope and lazy-refill
            _lastValueCache.ClearMeasurementFromDbRp(db, rp, measurement);
        }
        var key = K(db, rp);
        _globalLock.EnterWriteLock();
        try
        {
            var lk = GetLock(key, alreadyHoldingGlobalWrite: true);
            lk.EnterWriteLock();
            try
            {
                if (_buf.TryGetValue(key, out var list))
                {
                    var removed = list.RemoveAll(p => p.Series.Measurement == measurement
                        && (!minTime.HasValue || p.Compact.TimestampNs >= minTime.Value)
                        && (!maxTime.HasValue || p.Compact.TimestampNs <= maxTime.Value)
                        && predicate(p.ToPoint()));
                    if (removed > 0) { Interlocked.Add(ref _bufferedPointCount, -removed); if (_maxBufferBytes > 0) RecalculateBufferedBytes(); }
                    RebuildBufferSeriesIndex(key, list);
                    UpdateBufferReplayFloor(key, list, forceRecalculate: true);
                }
            }
            finally { lk.ExitWriteLock(); }
        }
        finally { _globalLock.ExitWriteLock(); }
    }

    private static IEnumerable<Point> Rebuild(List<SegmentColumn> cols, long? min, long? max)
    {
        var map = new Dictionary<(string, string, long), Dictionary<string, FieldValue>>();
        foreach (var c in cols) for (int i = 0; i < c.Timestamps.Count; i++)
        {
            var ts = c.Timestamps[i]; if ((min.HasValue && ts < min) || (max.HasValue && ts > max)) continue;
            var key = (c.Measurement, c.TagsCanonical, ts);
            if (!map.TryGetValue(key, out var fs)) { fs = new(StringComparer.Ordinal); map[key] = fs; }
            fs[c.Field] = c.Values[i];
        }
        var tagCache = new Dictionary<string, KeyValuePair<string, string>[]>(StringComparer.Ordinal);
        foreach (var it in map) yield return new Point { Measurement = it.Key.Item1, Tags = ParseTagsCached(it.Key.Item2, tagCache), TimestampNs = it.Key.Item3, Fields = it.Value };
    }

    private static Dictionary<string, string> ParseTags(string s) => SeriesKey.DecodeTags(s);

    /// <summary>
    /// Parse a canonical tag string into key/value pairs, memoizing the split result per distinct
    /// canonical string. Callers previously re-parsed the identical string once per column (and once
    /// per rebuilt point), so the same <c>string.Split</c> ran thousands of times for one series.
    /// A fresh dictionary is still returned each time because <see cref="Point.Tags"/> is mutable.
    /// </summary>
    private static Dictionary<string, string> ParseTagsCached(string s, Dictionary<string, KeyValuePair<string, string>[]> cache)
    {
        if (string.IsNullOrEmpty(s)) return new Dictionary<string, string>(StringComparer.Ordinal);
        if (!cache.TryGetValue(s, out var pairs))
        {
            var parsed = ParseTags(s);
            pairs = new KeyValuePair<string, string>[parsed.Count];
            var idx = 0;
            foreach (var kv in parsed) pairs[idx++] = kv;
            cache[s] = pairs;
        }

        var d = new Dictionary<string, string>(pairs.Length, StringComparer.Ordinal);
        for (var i = 0; i < pairs.Length; i++) d[pairs[i].Key] = pairs[i].Value;
        return d;
    }

    private List<SegmentColumn> ReadSegmentColumns(string db, string rp, string segPath, HashSet<string>? requestedFields, string? meas, long? min, long? max, HashSet<string>? allowedTagsCanonical)
    {
        var cols = SegmentReader.ReadSegment(segPath, requestedFields, meas, min, max, allowedTagsCanonical);
        var filtered = new List<SegmentColumn>(cols.Count);
        foreach (var col in cols)
        {
            if (_tombstones.IsColumnDeleted(db, col.Measurement, col.TagsCanonical, col.MinTime, col.MaxTime, rp)) continue;
            var (ts, vals) = _tombstones.FilterColumnDeleted(db, col.Measurement, col.TagsCanonical, col.Timestamps, col.Values, rp);
            if (ts.Count > 0) filtered.Add(new SegmentColumn(col.Measurement, col.TagsCanonical, col.Field, col.Kind, ts[0], ts[^1], ts, vals, col.Stats));
        }
        return filtered;
    }

    private long _metadataCacheHits;
    private long _metadataCacheMisses;

    /// <summary>
    /// Returns cached segment column metadata. The returned list is shared and MUST be treated as
    /// read-only by callers: segment files are immutable once written, so copying the list on every
    /// cache hit was pure overhead (a "hit" used to allocate a full list copy, which for
    /// high-cardinality segments meant tens of thousands of entries per query).
    /// </summary>
    private (IReadOnlyList<SegmentColumnMeta> Metas, bool UsedFooter) ReadSegmentMetadataCached(string path, string? db = null, string? rp = null)
    {
        // Segment files are immutable once written - cache by path only, no FileInfo needed.
        if (_segmentMetadataCache.TryGetValue(path, out var cached))
        {
            Interlocked.Increment(ref _metadataCacheHits);
            if (db != null && rp != null && !cached.Indexed)
            {
                lock (_segmentMetadataBudgetGate)
                    if (_segmentMetadataCache.TryGetValue(path, out var current) && !current.Indexed)
                        IndexCachedSegmentMetadata(db, rp, path, current);
            }
            return (cached.Metas, cached.UsedFooter);
        }

        Interlocked.Increment(ref _metadataCacheMisses);
        var read = SegmentReader.ReadMetadataWithInfo(path);
        PublishSegmentMetadata(db, rp, path, read.Metadata, read.UsedFooter);
        return (read.Metadata, read.UsedFooter);
    }

    private IEnumerable<(string Path, IndexedSegmentMetadata Metadata)> EnumerateSeriesSegmentMetadata(
        string db, string rp, string measurement, string tagsCanonical, long? min, long? max, CancellationToken cancellationToken)
    {
        var dbRp = K(db, rp);
        var key = (dbRp, measurement, tagsCanonical);
        if (_segmentMetadataIndexReady.ContainsKey(dbRp))
        {
            if (_segmentMetadataBySeries.TryGetValue(key, out var indexed))
                foreach (var item in indexed)
                    yield return (item.Key, item.Value);
            yield break;
        }

        var complete = true;
        foreach (var (path, _) in ListReadableSegments(db, rp, min, max))
        {
            cancellationToken.ThrowIfCancellationRequested();
            IndexedSegmentMetadata metadata;
            try
            {
                var read = ReadSegmentMetadataCached(path, db, rp);
                metadata = new IndexedSegmentMetadata(read.Metas.Where(m => m.Measurement == measurement && m.TagsCanonical == tagsCanonical).ToList(), read.UsedFooter);
            }
            catch (InvalidDataException) { complete = false; continue; }
            catch (FileNotFoundException) { complete = false; continue; }
            if (metadata.Metas.Count > 0) yield return (path, metadata);
        }

        if (complete && !min.HasValue && !max.HasValue)
            TryMarkMetadataIndexReady(dbRp);
    }

    private void TryMarkMetadataIndexReady(string dbRp)
    {
        lock (_segmentMetadataBudgetGate)
            if (!_segmentMetadataIndexIncomplete.ContainsKey(dbRp))
                _segmentMetadataIndexReady[dbRp] = 0;
    }

    private void MarkMetadataIndexIncomplete(string dbRp)
    {
        _segmentMetadataIndexIncomplete[dbRp] = 0;
        _segmentMetadataIndexReady.TryRemove(dbRp, out _);
    }

    // Called with the metadata budget lock. The weight charged on admission
    // includes the future series index, even if first read without db/rp.
    private void IndexCachedSegmentMetadata(string db, string rp, string path, CachedSegmentMetadata cached)
    {
        IndexSegmentMetadata(db, rp, path, cached.Metas, cached.UsedFooter);
        cached.IndexedDbRp = K(db, rp);
        cached.Indexed = true;
    }

    private void IndexSegmentMetadata(string db, string rp, string path, List<SegmentColumnMeta> metas, bool usedFooter)
    {
        var groups = new Dictionary<SeriesKey, List<SegmentColumnMeta>>();
        foreach (var meta in metas)
        {
            var key = new SeriesKey(meta.Measurement, meta.TagsCanonical);
            if (!groups.TryGetValue(key, out var group)) groups[key] = group = [];
            group.Add(meta);
        }
        var dbRp = K(db, rp);
        foreach (var (key, group) in groups)
        {
            // One index per series. Allocating a processor-count-sized lock/bucket array per
            // series is expensive on large servers, even when a series has just one segment.
            var segments = _segmentMetadataBySeries.GetOrAdd((dbRp, key.Measurement, key.TagsCanonical),
                static _ => new(concurrencyLevel: 1, capacity: 1, comparer: StringComparer.OrdinalIgnoreCase));
            segments[path] = new IndexedSegmentMetadata(group, usedFooter);
        }
    }

    // Publication holds the exclusive segment gate. Only replaced immutable segments are
    // removed; other RPs and the surviving metadata in this RP remain warm. The affected RP
    // is marked incomplete so a later full enumeration discovers all new output files.
    private void InvalidateCompactedSegments(string db, string rp, IReadOnlyList<string> sources)
    {
        var dbRp = K(db, rp);
        lock (_segmentMetadataBudgetGate)
        {
            _segmentMetadataIndexReady.TryRemove(dbRp, out _);
            foreach (var path in sources) RemoveCachedSegmentMetadata(path);
        }
    }

    private void RemoveCachedSegmentMetadata(string path)
    {
        if (!_segmentMetadataCache.TryRemove(path, out var cached)) return;
        _segmentMetadataCacheBytes -= cached.Bytes;
        if (cached.IndexedDbRp is not { } dbRp) return;
        _segmentMetadataIndexReady.TryRemove(dbRp, out _);
        foreach (var meta in cached.Metas)
        {
            var key = (dbRp, meta.Measurement, meta.TagsCanonical);
            if (_segmentMetadataBySeries.TryGetValue(key, out var segments))
            {
                segments.TryRemove(path, out _);
                if (segments.IsEmpty) _segmentMetadataBySeries.TryRemove(key, out _);
            }
        }
    }

    private void InvalidateSegmentMetadataIndex()
    {
        lock (_segmentMetadataBudgetGate)
        {
            _segmentMetadataCache.Clear();
            _segmentMetadataBySeries.Clear();
            _segmentMetadataIndexReady.Clear();
            _segmentMetadataIndexIncomplete.Clear();
            _segmentMetadataCacheBytes = 0;
        }
    }

    /// <summary>
    /// Get cache statistics for diagnostics.
    /// </summary>
    /// <summary>Segment paths that failed structural verification and are excluded from reads.</summary>
    public IReadOnlyCollection<string> QuarantinedSegments => SegmentReader.Quarantined;

    /// <summary>Segment listing that skips quarantined (structurally corrupt) files.</summary>
    private IReadOnlyList<(string SegPath, ShardGroupInfo Shard)> ListReadableSegments(
        string db, string rp, long? min, long? max)
    {
        var segments = _shards.ListSegments(db, rp, min, max);
        return segments.Count == 0
            ? segments
            : segments.Where(s => !SegmentReader.IsQuarantined(s.SegPath)).ToList();
    }

    public (long Hits, long Misses, int CachedCount) GetMetadataCacheStats() =>
        (Interlocked.Read(ref _metadataCacheHits), Interlocked.Read(ref _metadataCacheMisses), _segmentMetadataCache.Count);

    /// <pre>
    /// Register segment metadata in the cache after a new segment is written.
    /// This avoids the first query having to read the metadata from disk.
    /// </pre>
    internal void RegisterSegmentMetadata(string db, string rp, string path)
    {
        var read = SegmentReader.ReadMetadataWithInfo(path);
        RegisterSegmentMetadata(db, rp, path, read.Metadata, read.UsedFooter);
    }

    /// <summary>
    /// Register metadata that the writer just produced in memory, avoiding re-opening the freshly
    /// written segment to parse its footer back from disk.
    /// </summary>
    internal void RegisterSegmentMetadata(string db, string rp, string path, List<SegmentColumnMeta> metas, bool usedFooter = true)
    {
        PublishSegmentMetadata(db, rp, path, metas, usedFooter);
    }

    private bool PublishSegmentMetadata(string? db, string? rp, string path, List<SegmentColumnMeta> metas, bool usedFooter)
    {
        lock (_segmentMetadataBudgetGate)
        {
            if (_segmentMetadataCache.TryGetValue(path, out var existing))
            {
                if (db != null && rp != null && !existing.Indexed)
                    IndexCachedSegmentMetadata(db, rp, path, existing);
                return true;
            }
            // Conservative estimate of metadata/stats objects, strings,
            // list capacity and per-series/path dictionary entries. Cap the
            // retained state, not the source metadata needed to recover
            // schema and series identities or answer a query.
            long bytes = 256 + 2L * path.Length;
            foreach (var m in metas)
            {
                bytes += 512L + 2L * (m.Measurement.Length + m.TagsCanonical.Length + m.Field.Length);
                if (bytes > _maxSegmentMetadataCacheBytes - _segmentMetadataCacheBytes) break;
            }
            if (bytes > _maxSegmentMetadataCacheBytes - _segmentMetadataCacheBytes)
            {
                if (db != null && rp != null) MarkMetadataIndexIncomplete(K(db, rp));
                return false;
            }
            var cached = new CachedSegmentMetadata(metas, usedFooter, bytes);
            if (db != null && rp != null)
                IndexCachedSegmentMetadata(db, rp, path, cached);
            _segmentMetadataCache[path] = cached;
            _segmentMetadataCacheBytes += bytes;
            return true;
        }
    }

    internal void UnregisterSegmentMetadata(string path)
    {
        lock (_segmentMetadataBudgetGate) RemoveCachedSegmentMetadata(path);
    }

    public (long EstimatedBytes, long LimitBytes, int IncompleteRetentionPolicies) GetMetadataCacheBudgetStats()
    {
        lock (_segmentMetadataBudgetGate)
            return (_segmentMetadataCacheBytes, _maxSegmentMetadataCacheBytes, _segmentMetadataIndexIncomplete.Count);
    }

    private static bool Match(BufferedPoint bp, string? m, long? min, long? max)
    {
        var ts = bp.Compact.TimestampNs;
        return (m == null || bp.Series.Measurement == m)
            && (!min.HasValue || ts >= min.Value)
            && (!max.HasValue || ts <= max.Value);
    }

    private static bool CouldSegmentMatchFieldFilters(
        IReadOnlyList<SegmentColumnMeta> metas,
        string? measurement,
        HashSet<string>? allowedTagsCanonical,
        List<FieldFilter> fieldFilters)
    {
        // Avoid materializing intermediate lists (previously one for relevant metas plus one per
        // filter); iterate the shared metadata list directly instead.
        static bool IsRelevant(SegmentColumnMeta m, string? measurement, HashSet<string>? allowedTagsCanonical) =>
            (measurement == null || m.Measurement == measurement)
            && (allowedTagsCanonical == null || allowedTagsCanonical.Contains(m.TagsCanonical));

        var anyRelevant = false;
        for (var i = 0; i < metas.Count; i++)
        {
            if (!IsRelevant(metas[i], measurement, allowedTagsCanonical)) continue;
            anyRelevant = true;
            break;
        }
        if (!anyRelevant)
            return false;

        foreach (var filter in fieldFilters)
        {
            var anyCandidate = false;
            var anyMatch = false;
            for (var i = 0; i < metas.Count; i++)
            {
                var m = metas[i];
                if (!IsRelevant(m, measurement, allowedTagsCanonical)) continue;
                if (!string.Equals(m.Field, filter.Field, StringComparison.Ordinal)) continue;
                anyCandidate = true;
                if (CouldColumnMatch(m, filter)) { anyMatch = true; break; }
            }
            if (!anyCandidate || !anyMatch)
                return false;
        }

        return true;
    }

    private static bool CouldColumnMatch(SegmentColumnMeta meta, FieldFilter filter)
    {
        var stats = meta.Stats;
        if (stats == null)
            return true;

        // 增强的统计信息过滤，更精确地判断segment是否可能匹配查询条件
        switch (filter.Op)
        {
            case FieldOp.Eq:
                // 对于等于操作，只有当filter值在min-max范围内且count>0时才可能匹配
                if (stats.Count == 0) return false;
                if (filter.Value < stats.Min || filter.Value > stats.Max) return false;
                return true;
                
            case FieldOp.Neq:
                // 对于不等于，只要不是所有值都等于filter值就可能匹配
                if (stats.Count == 0) return true;
                if (Math.Abs(stats.Min - filter.Value) < 1e-9 && 
                    Math.Abs(stats.Max - filter.Value) < 1e-9 && 
                    Math.Abs(stats.Min - stats.Max) < 1e-9) return false;
                return true;
                
            case FieldOp.Gt:
                // 对于大于，max必须大于filter值且count > 0
                if (stats.Count == 0 || stats.Max <= filter.Value) return false;
                return true;
                
            case FieldOp.Gte:
                // 对于大于等于，max必须大于等于filter值且count > 0
                if (stats.Count == 0 || stats.Max < filter.Value) return false;
                return true;
                
            case FieldOp.Lt:
                // 对于小于，min必须小于filter值且count > 0
                if (stats.Count == 0 || stats.Min >= filter.Value) return false;
                return true;
                
            case FieldOp.Lte:
                // 对于小于等于，min必须小于等于filter值且count > 0
                if (stats.Count == 0 || stats.Min > filter.Value) return false;
                return true;
                
            default:
                return true;
        }
    }

    private void FlushLocked(string db, string rp, List<BufferedPoint> l, bool updateCheckpoint = true, bool force = false)
    {
        if (l.Count == 0) return;

        // ponytail: MinSegmentFileBytes floor. Defer flushing a tiny buffer so cold/low-volume shards
        // don't scatter many small .seg files; the points merge into larger files as they accumulate.
        // We only skip when below the floor AND not already at the hard buffer cap (skipping there
        // would risk OOM). WAL already persists the points, so deferring only delays WAL truncation,
        // never loses data. `force` (set for a shard that has been cold past 2x FlushColdDurationMs)
        // bypasses the floor so data is eventually durable.
        if (!force && _minSegmentFileBytes > 0 && l.Count < _maxBufferPoints)
        {
            long est = 0;
            foreach (var buffered in l) est += EstimateBufferedPointBytes(buffered.Compact);
            if (est < _minSegmentFileBytes) return;
        }

        var flushCount = l.Count;
        long flushBytes = 0;
        if (_maxBufferBytes > 0)
            foreach (var buffered in l)
                flushBytes += EstimateBufferedPointBytes(buffered.Compact);

        // capture flushed points for last-value cache validation before clearing
        var flushedSnapshot = l.ToArray();
        FlushPointsToSegments(db, rp, l);

        // Cache was already updated per point at write time; footer validation backfills anything
        // stale or missing, so re-asserting every flushed point here is redundant work.
        ValidateLastValueCacheFromFooter(db, rp, flushedSnapshot);

        Interlocked.Add(ref _bufferedPointCount, -flushCount);
        if (_maxBufferBytes > 0)
            Interlocked.Add(ref _bufferedByteCount, -flushBytes);
        l.Clear();
        var key = K(db, rp);
        _lastBufferWriteTicks.TryRemove(key, out _);
        _bufBySeries.TryRemove(key, out _);
        _bufferTimeBounds.TryRemove(key, out _);
        UpdateBufferReplayFloor(key, l);
        if (updateCheckpoint)
            UpdateWalCheckpoint();
    }

    /// <summary>
    /// Group points by shard (with a cached shard-range lookup) and write the segment files.
    /// Shared by the synchronous FlushLocked path and the background async flush.
    /// </summary>
    private void FlushPointsToSegments(string db, string rp, IReadOnlyList<BufferedPoint> pointsToFlush)
    {
        using var timing = WriteDiagnostics.Measure(WriteDiagnostics.Stage.FlushEncode);
        // 优化的shard分组，使用预分配列表减少内存分配
        // Cursor cache: nearly all points in a flush fall into the same (current) shard, so
        // resolve the shard once and only re-query the manifest when a point falls outside the
        // cached shard's time range. Previously every point triggered a manifest lock + shard
        // list clone + Directory.CreateDirectory syscall.
        var byShard = new Dictionary<int, List<(Point Point, SeriesKey SeriesKey)>>();
        var shardRanges = new Dictionary<int, (long Start, long End)>();
        foreach (var buffered in pointsToFlush)
        {
            var timestampNs = buffered.Compact.TimestampNs;
            var shardId = -1;
            foreach (var (id, range) in shardRanges)
            {
                if (timestampNs >= range.Start && timestampNs < range.End) { shardId = id; break; }
            }
            if (shardId < 0)
            {
                long start, end;
                (shardId, _, start, end) = _shards.GetOrCreateShardWithRange(db, rp, timestampNs);
                shardRanges[shardId] = (start, end);
            }
            if (!byShard.TryGetValue(shardId, out var points))
            {
                // 预分配足够大的容量减少列表扩容
                points = new List<(Point, SeriesKey)>(Math.Max(1000, pointsToFlush.Count / 10));
                byShard[shardId] = points;
            }
            points.Add((buffered.ToPoint(), buffered.SeriesKey));
        }

        // 并行flush到不同shard（优化的并行写入）
        if (byShard.Count > 1)
        {
            var shardTasks = new Task[byShard.Count];
            var shardArray = byShard.ToArray();
            for (int i = 0; i < shardArray.Length; i++)
            {
                var (shardId, points) = shardArray[i];
                shardTasks[i] = Task.Run(() => WriteShardSegments(db, rp, shardId, points));
            }
            Task.WaitAll(shardTasks);
        }
        else
        {
            // 单个shard时直接处理，避免任务调度开销
            foreach (var (shardId, points) in byShard)
                WriteShardSegments(db, rp, shardId, points);
        }
    }

    /// <summary>
    /// Schedule a background flush of the current buffer contents. Caller must hold the per-key
    /// write lock. The active generation is swapped out for a fresh empty one and handed to a
    /// background task; points stay visible to reads (active + flushing) and the WAL replay floor
    /// keeps covering them until the flush retires the generation.
    /// </summary>
    private void TryScheduleAsyncFlush(string db, string rp, string key, List<BufferedPoint> list)
    {
        if (list.Count == 0 || _flushInFlight.ContainsKey(key)) return;

        // Same MinSegmentFileBytes deferral as FlushLocked: don't spawn background work for a
        // tiny buffer; the points merge into a larger segment as more data accumulates.
        if (_minSegmentFileBytes > 0 && list.Count < _maxBufferPoints)
        {
            long est = 0;
            foreach (var buffered in list) est += EstimateBufferedPointBytes(buffered.Compact);
            if (est < _minSegmentFileBytes) return;
        }

        // Small flushes complete in microseconds: doing them inline keeps write-after-flush
        // visibility semantics (callers can rely on the data being in segments once the write
        // returns) and avoids task scheduling overhead. Only sizable flushes — the ones that
        // produce write stalls — go to the background.
        if (list.Count < AsyncFlushMinPoints)
        {
            FlushLocked(db, rp, list);
            return;
        }

        using var snapshotTiming = WriteDiagnostics.Measure(WriteDiagnostics.Stage.FlushSnapshot);
        // Swap the active generation out for a fresh empty one under the write lock. The retired
        // generation (points, series index, replay floor) becomes immutable and is encoded outside
        // the lock; cleanup is just dropping the reference.
        var bySeries = _bufBySeries.TryGetValue(key, out var existingBySeries) ? existingBySeries : new Dictionary<SeriesKey, List<BufferedPoint>>();
        var replayFloor = _bufferReplayFloors.TryGetValue(key, out var floor) ? floor : default;
        long snapshotMinTs = long.MaxValue;
        long snapshotMaxTs = long.MinValue;
        long snapshotBytes = 0;
        foreach (var bp in list)
        {
            if (bp.Compact.TimestampNs < snapshotMinTs) snapshotMinTs = bp.Compact.TimestampNs;
            if (bp.Compact.TimestampNs > snapshotMaxTs) snapshotMaxTs = bp.Compact.TimestampNs;
            snapshotBytes += EstimateBufferedPointBytes(bp.Compact);
        }
        var fg = new FlushGeneration
        {
            Points = list,
            BySeries = bySeries,
            ReplayFloor = replayFloor,
            MinTimestamp = snapshotMinTs,
            MaxTimestamp = snapshotMaxTs,
            SnapshotBytes = snapshotBytes
        };

        _buf[key] = [];
        _bufferTimeBounds.TryRemove(key, out _);
        _bufBySeries[key] = new Dictionary<SeriesKey, List<BufferedPoint>>();
        _bufferReplayFloors.TryRemove(key, out _);
        _lastBufferWriteTicks.TryRemove(key, out _);
        _flushing[key] = fg;

        Interlocked.Add(ref _flushSnapshotPointCount, list.Count);
        Interlocked.Add(ref _flushSnapshotByteCount, snapshotBytes);
        var task = Task.Run(() => FlushSnapshotAsync(db, rp, key, fg));
        fg.Task = task;
        _flushInFlight[key] = task;
    }

    private const int AsyncFlushMinPoints = 4096;

    private void FlushSnapshotAsync(string db, string rp, string key, FlushGeneration fg)
    {
        _flushConcurrencyGate.Wait();
        var succeeded = false;
        try
        {
            try
            {
                FlushPointsToSegments(db, rp, fg.Points);
                // async flush also validates last-value cache via footer maxTime (snapshot's max is footer max)
                ValidateLastValueCacheFromFooter(db, rp, fg.Points);
                succeeded = true;
            }
            catch (Exception ex)
            {
                // The generation is still in _flushing and the WAL, so nothing is lost; on cleanup we
                // merge it back into the active buffer so the next write re-triggers a flush.
                _health.RecordFailure("async_flush", ex, blocksWrites: false);
            }

            var lk = GetLock(key);
            using (WriteDiagnostics.Measure(WriteDiagnostics.Stage.FlushCleanupWait))
                lk.EnterWriteLock();
            try
            {
                using var cleanupTiming = WriteDiagnostics.Measure(WriteDiagnostics.Stage.FlushCleanup);
                _flushing.TryRemove(key, out _);
                if (succeeded)
                {
                    // Retire the whole generation: the active buffer already holds only points appended
                    // after the swap, so no per-point scan or series-index rebuild is needed.
                    Interlocked.Add(ref _bufferedPointCount, -fg.Points.Count);
                    if (_maxBufferBytes > 0) Interlocked.Add(ref _bufferedByteCount, -fg.SnapshotBytes);
                }
                else
                {
                    // Merge the failed generation back into the active buffer so the next flush retries
                    // it. Failed-gen points have lower seq than active points; rebuilding the series
                    // index and replay floor keeps the merged state consistent.
                    if (!_buf.TryGetValue(key, out var active)) { active = []; _buf[key] = active; }
                    active.InsertRange(0, fg.Points);
                    RebuildBufferSeriesIndex(key, active);
                    UpdateBufferReplayFloor(key, active, forceRecalculate: true);
                }
            }
            finally { lk.ExitWriteLock(); }

            if (succeeded) UpdateWalCheckpoint();
        }
        finally
        {
            _flushInFlight.TryRemove(key, out _);
            Interlocked.Add(ref _flushSnapshotPointCount, -fg.Points.Count);
            Interlocked.Add(ref _flushSnapshotByteCount, -fg.SnapshotBytes);
            _flushConcurrencyGate.Release();
        }
    }

    private bool ProbeDataDirWritable()
    {
        try
        {
            var probe = Path.Combine(_root, ".health-probe");
            File.WriteAllBytes(probe, [1]);
            File.Delete(probe);
            return true;
        }
        catch { return false; }
    }

    /// <summary>
    /// Min timestamp held by any in-flight flush snapshot of the database (long.MaxValue when none).
    /// Consumed by tombstone GC: data at or above this floor may still land in a new segment.
    /// </summary>
    private long GetInFlightFlushMinTs(string db)
    {
        long min = long.MaxValue;
        var prefix = db + "|";
        foreach (var kv in _flushing)
            if (kv.Key.StartsWith(prefix, StringComparison.Ordinal) && kv.Value.MinTimestamp < min)
                min = kv.Value.MinTimestamp;
        return min;
    }

    /// <summary>
    /// Wait for in-flight background flushes. When <paramref name="db"/> is given, only waits for
    /// flushes of that database's keys. Callers must NOT hold any per-key lock while waiting.
    /// </summary>
    private void WaitForPendingFlushes(string? db = null)
    {
        foreach (var (key, task) in _flushInFlight.ToArray())
        {
            if (db != null && !key.StartsWith(db + "|", StringComparison.Ordinal)) continue;
            try { task.Wait(); }
            catch { /* failure already recorded by FlushSnapshotAsync */ }
        }
    }

    // ponytail: write one shard's pending points to .seg file(s), honoring the configured max segment
    // size. A single flush of a hot shard can exceed MaxSegmentFileBytes, so we split the points into
    // chunks of at most that many (estimated) bytes — each chunk becomes one file. Small flushes that
    // fit under the cap land in a single file, so data is merged into big files rather than scattered
    // across many tiny ones. Per-point size is estimated up front; the very last point of a chunk is
    // always emitted even if it nudges the chunk slightly over the cap (a single point can't be split).
    private void WriteShardSegments(string db, string rp, int shardId, List<(Point Point, SeriesKey SeriesKey)> points)
    {
        if (points.Count == 0) return;
        var shardDir = _shards.ShardDir(db, rp, shardId);
        if (!Directory.Exists(shardDir)) Directory.CreateDirectory(shardDir);

        if (_maxSegmentFileBytes <= 0 || points.Count == 1)
        {
            var segPath = Path.Combine(shardDir, $"{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()}-{Guid.NewGuid():N}.seg");
            var metas = SegmentWriter.WriteSegment(segPath, points);
            _shards.RegisterSegment(db, rp, shardId, segPath);
            RegisterSegmentMetadata(db, rp, segPath, metas);
            return;
        }

        // ponytail: tail-merge. We never split a chunk once it has reached the fill floor
        // (maxSegmentFileBytes * segmentFillRatio), and once the *remaining* unwritten points are
        // smaller than that floor we stop opening new files entirely and pack them into the current
        // chunk. This avoids a tiny trailing .seg that would otherwise inflate the file count on
        // HDD/network storage. Files may end up anywhere from floor..cap in size — we deliberately
        // do not force exact size alignment.
        long remaining = 0;
        foreach (var p in points) remaining += EstimateSegmentPointBytes(p.Point);
        var fillFloor = (long)(_maxSegmentFileBytes * _segmentFillRatio);
        // If the whole batch is below the floor, a single file is fine (MinSegmentFileBytes handles
        // the cold-shard deferral case before we get here).
        var chunk = new List<(Point, SeriesKey)>(Math.Min(points.Count, 1 << 16));
        long chunkBytes = 0;
        int fileCount = 0;
        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        for (int i = 0; i < points.Count; i++)
        {
            var p = points[i];
            var pBytes = EstimateSegmentPointBytes(p.Point);
            // Amortize the series header (stored once per file) onto the first point of each chunk.
            if (chunk.Count == 0) pBytes += SeriesHeaderBytes(p.Point);
            remaining -= pBytes;
            // Open a new file only when (a) the current chunk already cleared the fill floor AND
            // (b) adding this point would breach the hard cap AND (c) there is still enough
            // remaining data to justify another file (>= floor). Otherwise keep packing.
            if (chunk.Count > 0 && chunkBytes >= fillFloor && chunkBytes + pBytes > _maxSegmentFileBytes
                && remaining >= fillFloor)
            {
                FlushChunk(shardDir, db, rp, shardId, chunk, nowMs);
                fileCount++;
                chunk.Clear();
                chunkBytes = 0;
            }
            chunk.Add(p);
            chunkBytes += pBytes;
        }
        if (chunk.Count > 0)
        {
            FlushChunk(shardDir, db, rp, shardId, chunk, nowMs);
            fileCount++;
        }
    }

    private void FlushChunk(string shardDir, string db, string rp, int shardId, List<(Point, SeriesKey)> chunk, long nowMs)
    {
        var segPath = Path.Combine(shardDir, $"{nowMs}-{Guid.NewGuid():N}.seg");
        var metas = SegmentWriter.WriteSegment(segPath, chunk);
        _shards.RegisterSegment(db, rp, shardId, segPath);
        RegisterSegmentMetadata(db, rp, segPath, metas);
    }

    private void FlushDatabase(string db)
    {
        WaitForPendingFlushes(db);
        var prefix = db + "|";
        foreach (var kv in _buf.Where(kv => kv.Key.StartsWith(prefix)).ToList())
        {
            var p = kv.Key.Split('|');
            var lk = GetLock(kv.Key);
            lk.EnterWriteLock();
            try { FlushLocked(p[0], p[1], kv.Value, updateCheckpoint: false); }
            finally { lk.ExitWriteLock(); }
        }
        UpdateWalCheckpoint();
    }

    private int _backupInProgress;

    private bool IsBackupInProgress() => Interlocked.CompareExchange(ref _backupInProgress, 0, 0) == 1;

    /// <summary>
    /// Online backup of a consistent on-disk state. Flushes buffers and advances the WAL checkpoint
    /// so pre-backup points live in immutable segments, then pauses compaction and shard expiry for
    /// the duration of the copy so segment files referenced by the manifest cannot disappear.
    /// Writes that arrive during the copy land in the WAL/segments but are not part of the snapshot.
    /// </summary>
    public void CreateConsistentBackup(string destination)
    {
        if (Interlocked.Exchange(ref _backupInProgress, 1) != 0)
            throw new InvalidOperationException("a backup is already in progress");

        // Pause compaction first, then wait for an already-running pass to release the lock: a
        // compaction that finishes during the copy would delete the very segment files being read.
        _compactor.Pause();
        try
        {
            if (!_compactor.WaitForIdle(TimeSpan.FromSeconds(60)))
                throw new InvalidOperationException("compaction is still running; retry the backup once it finishes");

            FlushAll();
            BackupManager.CreateBackup(_root, destination);
        }
        finally
        {
            _compactor.Resume();
            Interlocked.Exchange(ref _backupInProgress, 0);
        }
    }

    public void FlushAll()
    {
        WaitForPendingFlushes();
        foreach (var kv in _buf.ToArray())
        {
            var p = kv.Key.Split('|');
            var lk = GetLock(kv.Key);
            lk.EnterWriteLock();
            try { FlushLocked(p[0], p[1], kv.Value, updateCheckpoint: false); }
            finally { lk.ExitWriteLock(); }
        }
        UpdateWalCheckpoint();
        _schema.SaveIfDirty();
        _manifest.SaveIfDirty();
    }

    /// <summary>
    /// Check series cardinality limit. Caller must hold the per-key write lock; the shared
    /// series-key set itself is guarded by <see cref="_seriesKeysGate"/>.
    /// </summary>
    private void CheckCardinalityLocked(string db, KeyValuePair<SeriesKey, Point>[] series)
    {
        long total;
        lock (_seriesKeysGate)
        {
            _seriesKeys.TryGetValue(db, out var existing);
            var newSeries = 0;
            foreach (var item in series)
                if (existing == null || !existing.Contains(item.Key))
                    newSeries++;
            total = (existing?.Count ?? 0) + newSeries;
        }
        if (total > _maxSeriesPerDb) throw new CardinalityLimitExceededException($"series cardinality limit exceeded for database '{db}': {total} > {_maxSeriesPerDb}");
    }

    private void CheckBufferLimit(CompactPoint[] incoming)
    {
        if (_maxBufferPoints > 0)
        {
            var bufferedPoints = GetBufferedPointCountInternal();
            if (bufferedPoints + incoming.Length > _maxBufferPoints)
                throw new MemoryLimitExceededException($"memory buffer point limit exceeded: {bufferedPoints + incoming.Length} > {_maxBufferPoints}");
        }

        if (_maxBufferBytes > 0)
        {
            var bufferedBytes = GetBufferedByteCountInternal();
            // Use the compact-form estimate (field-union width) so the incoming estimate uses the
            // same口径 as the buffered-byte counter, making MaxBufferBytes trigger near the config.
            long incomingBytes = 0;
            for (var i = 0; i < incoming.Length; i++)
                incomingBytes += EstimateBufferedPointBytes(incoming[i]);
            if (bufferedBytes + incomingBytes > _maxBufferBytes)
                throw new MemoryLimitExceededException($"memory buffer byte limit exceeded: {bufferedBytes + incomingBytes} > {_maxBufferBytes}");
        }
    }

    private long GetBufferedPointCountInternal()
    {
        // Counter maintained incrementally with Interlocked; reads must be atomic too.
        return Interlocked.Read(ref _bufferedPointCount);
    }

    private long GetBufferedByteCountInternal()
    {
        return Interlocked.Read(ref _bufferedByteCount);
    }

    private void RecalculateBufferedBytes()
    {
        // Called only on delete/drop paths (infrequent). Rebuilds the byte counter from scratch.
        long bytes = 0;
        foreach (var kv in _buf)
            foreach (var p in kv.Value)
                bytes += EstimateBufferedPointBytes(p.Compact);
        foreach (var kv in _flushing)
            foreach (var p in kv.Value.Points)
                bytes += EstimateBufferedPointBytes(p.Compact);
        Interlocked.Exchange(ref _bufferedByteCount, bytes);
    }

    private static long EstimateBufferedPointBytes(CompactPoint cp)
    {
        // CompactPoint struct (~24B) + Values array header (16B) + per-field Nullable<FieldValue>
        // (~24B each). Values.Length is the series field-union width, so this matches the bytes
        // actually accounted for when the point is buffered (same口径 as the flush counter).
        long size = 40 + cp.Values.Length * 24L;
        // String field values are the only variable-length per-point payload.
        for (var f = 0; f < cp.Values.Length; f++)
            if (cp.Values[f].HasValue && cp.Values[f]!.Value.Kind == FieldKind.String)
                size += 24 + (cp.Values[f]!.Value.String?.Length ?? 0) * 2L;
        return size;
    }

    // ponytail: columnar on-disk estimate used for .seg file *size* splitting. Unlike
    // EstimateBufferedPointBytes (which models the in-memory buffered cost where measurement/tags are
    // repeated per point), the segment format stores the series header (measurement, tags, field names)
    // once and delta/column-encodes the data, so per-point cost is just the timestamp plus each field
    // value. Using the in-memory estimate here over-estimated by ~100x and caused the splitter to emit
    // many tiny files on HDD/network storage. The series header is amortized once per chunk.
    private static long EstimateSegmentPointBytes(Point point)
    {
        long size = 8; // timestamp
        foreach (var field in point.Fields)
            size += field.Value.Kind == FieldKind.String ? EstimateStringBytes(field.Value.String) : 8;
        return size;
    }

    private static long SeriesHeaderBytes(Point point)
    {
        long size = 64 + EstimateStringBytes(point.Measurement);
        if (point.Tags != null)
            foreach (var tag in point.Tags)
                size += EstimateStringBytes(tag.Key) + EstimateStringBytes(tag.Value);
        if (point.Fields != null)
            foreach (var field in point.Fields)
                size += EstimateStringBytes(field.Key);
        return size;
    }

    private static long EstimateFieldValueBytes(FieldValue value) => value.Kind switch
    {
        FieldKind.String => 24 + EstimateStringBytes(value.String),
        _ => 16
    };

    private static long EstimateStringBytes(string? value) => string.IsNullOrEmpty(value) ? 0 : 24 + value.Length * 2L;

    private static Dictionary<string, FieldValue> SelectFields(Dictionary<string, FieldValue> fields, HashSet<string> requestedFields)
    {
        var selected = new Dictionary<string, FieldValue>(Math.Min(fields.Count, requestedFields.Count), StringComparer.Ordinal);
        foreach (var key in requestedFields)
            if (fields.TryGetValue(key, out var value))
                selected[key] = value;
        return selected;
    }

    private void AddBufferedPoints(string key, List<BufferedPoint> list, List<BufferedPoint> points)
    {
        var previousCount = list.Count;
        list.AddRange(points);
        var minTime = long.MaxValue;
        var maxTime = long.MinValue;
        if (!_bufBySeries.TryGetValue(key, out var bySeries))
        {
            bySeries = new();
            _bufBySeries[key] = bySeries;
        }

        foreach (var point in points)
        {
            minTime = Math.Min(minTime, point.Compact.TimestampNs);
            maxTime = Math.Max(maxTime, point.Compact.TimestampNs);
            if (!bySeries.TryGetValue(point.SeriesKey, out var seriesPoints))
            {
                seriesPoints = [];
                bySeries[point.SeriesKey] = seriesPoints;
            }
            seriesPoints.Add(point);
        }

        ExtendBufferTimeBounds(key, list, previousCount, minTime, maxTime);
        Interlocked.Add(ref _bufferedPointCount, points.Count);
        if (_maxBufferBytes > 0)
            foreach (var point in points)
                Interlocked.Add(ref _bufferedByteCount, EstimateBufferedPointBytes(point.Compact));
        // WAL replay also populates last-value cache so post-restart last() is fast
        var sep = key.IndexOf('|');
        if (sep > 0)
        {
            var db = key[..sep];
            var rp = key[(sep + 1)..];
            foreach (var p in points) _lastValueCache.Update(db, rp, p.ToPoint());
        }
    }

    private static (CompactPoint[] Points, SeriesDescriptor[] Series, KeyValuePair<SeriesKey, Point>[] LatestBySeries)
        BuildCompactBatch(List<PendingPoint> pending)
    {
        var seriesMap = new Dictionary<SeriesKey, int>();
        var builders = new List<SeriesFieldBuilder>();
        var rows = CollectionsMarshal.AsSpan(pending);
        foreach (ref var row in rows)
        {
            ref var index = ref CollectionsMarshal.GetValueRefOrAddDefault(seriesMap, row.SeriesKey, out var found);
            if (!found)
            {
                index = builders.Count;
                builders.Add(new SeriesFieldBuilder(row.SeriesKey, row.Point));
            }
            else
            {
                builders[index].MergeFields(row.Point);
            }
            row.SeriesIndex = index;
        }

        var series = new SeriesDescriptor[builders.Count];
        var latest = new KeyValuePair<SeriesKey, Point>[builders.Count];
        for (var s = 0; s < builders.Count; s++)
        {
            series[s] = builders[s].Build();
            latest[s] = new(builders[s].Key, builders[s].Latest);
        }

        var compact = new CompactPoint[rows.Length];
        for (var i = 0; i < rows.Length; i++)
        {
            var index = rows[i].SeriesIndex;
            compact[i] = rows[i].Point.ToCompactPoint(index, series[index]);
        }
        return (compact, series, latest);
    }

    private sealed class SeriesFieldBuilder
    {
        private readonly string _measurement;
        private readonly string[] _tagKeys;
        private readonly string[] _tagValues;
        private readonly List<string> _fieldNames;
        private readonly List<FieldKind> _fieldKinds;

        public SeriesKey Key { get; }
        public Point Latest { get; private set; }

        public SeriesFieldBuilder(SeriesKey key, Point first)
        {
            Key = key;
            Latest = first;
            _measurement = first.Measurement;
            _tagKeys = new string[first.Tags.Count];
            _tagValues = new string[first.Tags.Count];
            var i = 0;
            foreach (var t in first.Tags) { _tagKeys[i] = t.Key; _tagValues[i] = t.Value; i++; }
            _fieldNames = new List<string>(first.Fields.Count);
            _fieldKinds = new List<FieldKind>(first.Fields.Count);
            foreach (var f in first.Fields) { _fieldNames.Add(f.Key); _fieldKinds.Add(f.Value.Kind); }
        }

        public void MergeFields(Point p)
        {
            if (p.TimestampNs > Latest.TimestampNs) Latest = p;
            foreach (var f in p.Fields)
            {
                var exists = false;
                for (var k = 0; k < _fieldNames.Count; k++)
                    if (_fieldNames[k] == f.Key) { exists = true; break; }
                if (!exists) { _fieldNames.Add(f.Key); _fieldKinds.Add(f.Value.Kind); }
            }
        }

        public SeriesDescriptor Build() =>
            new(_measurement, _tagKeys, _tagValues, _fieldNames.ToArray(), _fieldKinds.ToArray());
    }

    private void AddWrittenPoints(string db, string key, List<BufferedPoint> list, List<PendingPoint> pending, CompactPoint[] compactPoints, SeriesDescriptor[] seriesDescs, KeyValuePair<SeriesKey, Point>[] latestBySeries, WalPosition position)
    {
        using var timing = WriteDiagnostics.Measure(WriteDiagnostics.Stage.BufferAppend);
        if (!_bufBySeries.TryGetValue(key, out var bySeries))
        {
            bySeries = new();
            _bufBySeries[key] = bySeries;
        }

        var previousCount = list.Count;
        list.EnsureCapacity(list.Count + pending.Count);
        var minTime = long.MaxValue;
        var maxTime = long.MinValue;
        var reserveBytes = _maxBufferBytes > 0;
        var sequenceStart = Interlocked.Add(ref _bufferSeq, pending.Count) - pending.Count + 1;
        long addedBytes = 0;
        for (var i = 0; i < pending.Count; i++)
        {
            var p = pending[i];
            // SeriesDescriptor is shared across all points of the same series in this batch.
            var desc = seriesDescs[compactPoints[i].SeriesIndex];
            var buffered = new BufferedPoint(compactPoints[i], desc, position, p.SeriesKey, sequenceStart + i);
            list.Add(buffered);
            minTime = Math.Min(minTime, buffered.Compact.TimestampNs);
            maxTime = Math.Max(maxTime, buffered.Compact.TimestampNs);
            ref var seriesPoints = ref CollectionsMarshal.GetValueRefOrAddDefault(bySeries, p.SeriesKey, out _);
            (seriesPoints ??= []).Add(buffered);
            if (reserveBytes) addedBytes += EstimateBufferedPointBytes(buffered.Compact);
        }

        ExtendBufferTimeBounds(key, list, previousCount, minTime, maxTime);

        // Resolve new series under the shared gate: HashSet.Add is not thread-safe and concurrently
        // dropped measurements must not leave stale keys behind.
        List<(string Measurement, string TagsCanonical, Dictionary<string, string> Tags)>? indexPoints = null;
        lock (_seriesKeysGate)
        {
            if (!_seriesKeys.TryGetValue(db, out var keys)) { keys = []; _seriesKeys[db] = keys; }
            foreach (var (seriesKey, point) in latestBySeries)
            {
                if (!keys.Add(seriesKey)) continue;
                (indexPoints ??= []).Add((point.Measurement, seriesKey.TagsCanonical, point.Tags));
            }
        }

        if (indexPoints != null)
            _manifest.UpdateIndexes(db, indexPoints);

        Interlocked.Add(ref _bufferedPointCount, pending.Count);
        if (reserveBytes)
            Interlocked.Add(ref _bufferedByteCount, addedBytes);

        // The batch already has one newest, deduplicated point per series.
        _lastValueCache.UpdateDistinctSeries(key, latestBySeries);
    }

    private static bool OverlapsBuffer(long lower, long upper, long? min, long? max) =>
        (!min.HasValue || upper >= min.Value) && (!max.HasValue || lower <= max.Value);

    private void ExtendBufferTimeBounds(string key, List<BufferedPoint> list, int previousCount,
        long min, long max)
    {
        if (list.Count == previousCount) return;
        if (previousCount != 0)
        {
            if (!_bufferTimeBounds.TryGetValue(key, out var bounds) || !ReferenceEquals(bounds.Points, list) || bounds.Count != previousCount)
            {
                // Incomplete metadata must never prove a negative. Repair from the entire
                // generation; this is not expected in the normal append path.
                min = long.MaxValue;
                max = long.MinValue;
                foreach (var p in list)
                {
                    min = Math.Min(min, p.Compact.TimestampNs);
                    max = Math.Max(max, p.Compact.TimestampNs);
                }
            }
            else
            {
                min = Math.Min(min, bounds.Min);
                max = Math.Max(max, bounds.Max);
            }
        }
        _bufferTimeBounds[key] = new BufferTimeBounds(list, list.Count, min, max);
    }

    private IEnumerable<BufferedPoint> BufferedCandidates(string key, string? measurement,
        HashSet<string>? allowedTagsCanonical, long? min = null, long? max = null)
    {
        // A resolved empty series set means no series, not an unrestricted
        // scan. This matters for metadata aggregates over still-buffered data.
        if (allowedTagsCanonical is { Count: 0 }) yield break;
        // A historical query should not walk every active or flushing point while holding
        // the RP read lock. Only skip whole generations when exact inclusive bounds prove
        // disjointness. Backdated writes widen the active bounds; missing bounds fail open.
        var hasFlushing = _flushing.TryGetValue(key, out var fg)
            && OverlapsBuffer(fg.MinTimestamp, fg.MaxTimestamp, min, max);
        var hasActive = _buf.TryGetValue(key, out var active) && active.Count != 0
            && (!_bufferTimeBounds.TryGetValue(key, out var bounds) || !ReferenceEquals(bounds.Points, active) || bounds.Count != active.Count
                || OverlapsBuffer(bounds.Min, bounds.Max, min, max));

        // Yield the flushing generation first, then the active one, preserving LWW.
        if (measurement == null || allowedTagsCanonical == null)
        {
            if (hasFlushing)
                foreach (var p in fg!.Points)
                    if (allowedTagsCanonical == null || allowedTagsCanonical.Contains(p.SeriesKey.TagsCanonical))
                        yield return p;
            if (hasActive)
                foreach (var p in active!)
                    if (allowedTagsCanonical == null || allowedTagsCanonical.Contains(p.SeriesKey.TagsCanonical))
                        yield return p;
            yield break;
        }

        if (hasFlushing)
            foreach (var tags in allowedTagsCanonical)
                if (fg!.BySeries.TryGetValue(new SeriesKey(measurement, tags), out var points))
                    foreach (var p in points) yield return p;
        if (hasActive && _bufBySeries.TryGetValue(key, out var activeBySeries))
            foreach (var tags in allowedTagsCanonical)
                if (activeBySeries.TryGetValue(new SeriesKey(measurement, tags), out var points))
                    foreach (var p in points) yield return p;
    }

    private void RebuildBufferSeriesIndex(string key, List<BufferedPoint> list)
    {
        if (list.Count == 0)
        {
            _bufBySeries.TryRemove(key, out _);
            _bufferTimeBounds.TryRemove(key, out _);
            return;
        }

        var bySeries = new Dictionary<SeriesKey, List<BufferedPoint>>();
        var min = long.MaxValue;
        var max = long.MinValue;
        foreach (var point in list)
        {
            min = Math.Min(min, point.Compact.TimestampNs);
            max = Math.Max(max, point.Compact.TimestampNs);
            if (!bySeries.TryGetValue(point.SeriesKey, out var points))
            {
                points = [];
                bySeries[point.SeriesKey] = points;
            }
            points.Add(point);
        }
        _bufBySeries[key] = bySeries;
        _bufferTimeBounds[key] = new BufferTimeBounds(list, list.Count, min, max);
    }

    private List<SeriesKey> TrackSeriesKeys(string db, List<BufferedPoint> pts)
    {
        var added = new List<SeriesKey>();
        lock (_seriesKeysGate)
        {
            if (!_seriesKeys.TryGetValue(db, out var keys)) { keys = []; _seriesKeys[db] = keys; }
            var seen = new HashSet<SeriesKey>();
            foreach (var p in pts)
                if (seen.Add(p.SeriesKey) && keys.Add(p.SeriesKey))
                    added.Add(p.SeriesKey);
        }
        return added;
    }

    /// <summary>Removes tracked series keys matching the predicate (used by DROP paths).</summary>
    private void RemoveTrackedSeriesKeys(string db, Func<SeriesKey, bool> predicate)
    {
        lock (_seriesKeysGate)
        {
            if (!_seriesKeys.TryGetValue(db, out var keys)) return;
            keys.RemoveWhere(key => predicate(key));
        }
    }

    private void UpdateBufferReplayFloor(string key, List<BufferedPoint> list, bool forceRecalculate = false)
    {
        // _bufferReplayFloors is a ConcurrentDictionary; caller holds per-key write lock.
        if (list.Count == 0) _bufferReplayFloors.TryRemove(key, out _);
        else if (forceRecalculate || !_bufferReplayFloors.ContainsKey(key))
            _bufferReplayFloors[key] = FindReplayFloor(list);
    }

    private static WalPosition FindReplayFloor(List<BufferedPoint> list)
    {
        var floor = list[0].Position;
        for (var i = 1; i < list.Count; i++)
        {
            var position = list[i].Position;
            if (position.FileId < floor.FileId || (position.FileId == floor.FileId && position.Offset < floor.Offset))
                floor = position;
        }
        return floor;
    }

    private void UpdateWalCheckpoint()
    {
        // Wait for every in-flight append to publish its buffer floor before snapshotting. Without
        // this, a record could be in the WAL (and acknowledged) while the snapshot is empty, and
        // the checkpoint would advance past a record that is not replayable after a crash.
        _walAppendGate.EnterWriteLock();
        try
        {
            // The checkpoint must cover both the active buffer and any in-flight flushing
            // generation: the latter's points are not yet in segments and still need WAL replay
            // after a crash, so its replay floor cannot be advanced past.
            var floors = new List<WalPosition>(_bufferReplayFloors.Count + _flushing.Count);
            foreach (var kv in _bufferReplayFloors) floors.Add(kv.Value);
            foreach (var kv in _flushing) floors.Add(kv.Value.ReplayFloor);
            if (floors.Count == 0)
            {
                _wal.Checkpoint(_wal.CurrentPosition);
                return;
            }
            var min = floors[0];
            for (var i = 1; i < floors.Count; i++)
            {
                var pos = floors[i];
                if (pos.FileId < min.FileId || (pos.FileId == min.FileId && pos.Offset < min.Offset))
                    min = pos;
            }
            _wal.Checkpoint(min);
        }
        finally { _walAppendGate.ExitWriteLock(); }
    }

    public int GetSeriesCardinality(string db)
    {
        lock (_seriesKeysGate)
            return _seriesKeys.TryGetValue(db, out var keys) ? keys.Count : 0;
    }

private ReaderWriterLockSlim GetLock(string key, bool alreadyHoldingGlobalWrite = false)
    {
        // ConcurrentDictionary.GetOrAdd is lock-free for existing keys; the factory is only called
        // for new keys and ConcurrentDictionary guarantees exactly one instance per key.
        return _locks.GetOrAdd(key, _ => new ReaderWriterLockSlim());
    }

    internal void CleanupExpiredShards()
    {
        if (IsBackupInProgress()) return; // shard expiry during backup would delete copied shard dirs
        try
        {
            var removed = _shards.CleanupExpiredShards(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000);
            if (removed.Count == 0) return;

            foreach (var (db, rp, shardId) in removed)
                SegmentReader.ClearQuarantinedByPrefix(_shards.ShardDir(db, rp, shardId));

            var databases = removed.Select(entry => entry.Db).Distinct(StringComparer.Ordinal).ToList();

            // A series may have lived only in the expired shards. Rebuild the tracked series set and
            // the manifest tag/series indexes from surviving segments + buffers so SHOW SERIES and
            // cardinality stop reporting data that no longer exists.
            // Take the publication lease before the catalog gate: a SELECT INTO holds a read lease
            // and still needs the catalog read side, so the opposite order would deadlock until
            // the publish timeout fires.
            using var publication = _segmentPublication.Publish();
            _writeCatalogGate.EnterWriteLock();
            try
            {
                foreach (var db in databases)
                {
                    var surviving = RebuildTrackedSeriesKeys(db);
                    SyncManifestIndexesAndSchema(db, surviving);
                }
            }
            finally { _writeCatalogGate.ExitWriteLock(); }

            // Cached last points from the deleted shards are stale; clearing the affected databases
            // is cheap and avoids returning a last point that no longer exists on disk.
            foreach (var db in databases)
                _lastValueCache.ClearDb(db);

            InvalidateSegmentMetadataIndex();
        }
        catch (Exception ex) { _health.RecordFailure("retention_cleanup", ex); }
    }

    /// <summary>
    /// Flush后校验：用段文件 footer 的 MaxTime 校验缓存，若缺失则回填。
    /// 当前 flush 快照的 maxTime 即 footer maxTime 的真值来源，复核缓存是否与之对齐。
    /// </summary>
    private void ValidateLastValueCacheFromFooter(string db, string rp, IReadOnlyList<BufferedPoint> flushed)
    {
        if (flushed.Count == 0) return;
        // group by series, find maxTime of flushed batch
        var maxBySeries = new Dictionary<SeriesKey, long>();
        var latestBySeries = new Dictionary<SeriesKey, Point>();
        foreach (var bp in flushed)
        {
            var sk = bp.SeriesKey;
            var ts = bp.Compact.TimestampNs;
            if (!maxBySeries.TryGetValue(sk, out var curMax) || ts > curMax)
            {
                maxBySeries[sk] = ts;
                latestBySeries[sk] = bp.ToPoint();
            }
            else if (ts == curMax)
            {
                // same timestamp merge fields LWW
                var existing = latestBySeries[sk];
                var merged = new Dictionary<string, FieldValue>(existing.Fields, StringComparer.Ordinal);
                foreach (var kv in bp.ToPoint().Fields) merged[kv.Key] = kv.Value;
                latestBySeries[sk] = new Point { Measurement = existing.Measurement, Tags = existing.Tags, Fields = merged, TimestampNs = existing.TimestampNs, TagsCanonical = existing.TagsCanonical };
            }
        }
        // segment footer holds same maxTime; ensure cache matches, backfill if gap
        foreach (var kv in maxBySeries)
        {
            if (_lastValueCache.TryGet(db, rp, kv.Key, out var cached))
            {
                if (cached.TimestampNs != kv.Value)
                    _lastValueCache.Update(db, rp, latestBySeries[kv.Key]);
            }
            else
            {
                _lastValueCache.Update(db, rp, latestBySeries[kv.Key]);
            }
        }
    }

    private static string K(string db, string rp) => db + "|" + rp;

    public void Dispose()
    {
        _rpExpiryTimer?.Dispose(); _compactionTimer?.Dispose(); _flushTimer?.Dispose();
        FlushAll(); _schema.SaveIfDirty(); _manifest.SaveIfDirty();
        _wal.Dispose(); _walAppendGate.Dispose(); _writeCatalogGate.Dispose(); _globalLock.Dispose();
        _queryGate.Dispose(); _flushConcurrencyGate.Dispose();
        foreach (var lk in _locks.Values) lk.Dispose();
    }

    private void PeriodicFlush()
    {
        // Self-heal: when writes are latched (transient WAL/disk failure), probe the data dir
        // periodically and unlatch writes once a small write succeeds again.
        if (_health.NeedsRecoveryProbe)
            _health.TryRecover(ProbeDataDirWritable);
        try
        {
            var coldBefore = DateTime.UtcNow.Ticks - _flushColdTicks;
            foreach (var kv in _buf.ToArray())
            {
                var p = kv.Key.Split('|');
                var lk = GetLock(kv.Key);
                lk.EnterWriteLock();
                try
                {
                    if (kv.Value.Count == 0) continue;
                    // A background flush is already draining this buffer; re-flushing now would
                    // write the same points twice.
                    if (_flushInFlight.ContainsKey(kv.Key)) continue;
                    if (kv.Value.Count < _threshold
                        && (_flushColdTicks <= 0 || !_lastBufferWriteTicks.TryGetValue(kv.Key, out var lastWrite) || lastWrite > coldBefore))
                        continue;
                    // ponytail: a shard colder than 2x FlushColdDurationMs bypasses the MinSegmentFileBytes
                    // floor so its buffered points become durable instead of lingering in the buffer forever.
                    var force = _flushColdTicks > 0
                        && _lastBufferWriteTicks.TryGetValue(kv.Key, out var lastWrite2)
                        && lastWrite2 <= coldBefore - _flushColdTicks;
                    FlushLocked(p[0], p[1], kv.Value, updateCheckpoint: false, force: force);
                }
                finally { lk.ExitWriteLock(); }
            }
            UpdateWalCheckpoint();
            _schema.SaveIfDirty();
            _manifest.SaveIfDirty();
        }
        catch (Exception ex) { _health.RecordFailure("periodic_flush", ex, blocksWrites: true); }
    }
}

/// <summary>
/// Result of TsdbEngine.Recover() with stats about what was restored.
/// </summary>
public sealed class RecoveryResult
{
    public int WalRecordsReplayed { get; set; }
    public int SegmentsScanned { get; set; }
    public int FooterSegments { get; set; }
    public double WalReplayMilliseconds { get; set; }
    public double SegmentRecoveryMilliseconds { get; set; }
    public int SegmentsCorrupted { get; set; }
    public int SchemaConflictsSkipped { get; set; }
}

public sealed class CardinalityLimitExceededException : Exception
{
    public CardinalityLimitExceededException(string message) : base(message) { }
}

/// <summary>Thrown when free disk space is below Storage.MinFreeDiskBytes.</summary>
public sealed class DiskSpaceExceededException : Exception
{
    public DiskSpaceExceededException(string message) : base(message) { }
}

public sealed class MemoryLimitExceededException : Exception
{
    public MemoryLimitExceededException(string message) : base(message) { }
}

public readonly record struct BufferedStatsSnapshot(long MatchedPointCount, long MaxTime, IReadOnlyDictionary<string, BufferedFieldStats> Fields);

public readonly record struct BufferedFieldStats(long Count, double Sum, double Min, double Max)
{
    public static BufferedFieldStats Single(double value) => new(1, value, value, value);
    public BufferedFieldStats Add(double value) => new(Count + 1, Sum + value, Math.Min(Min, value), Math.Max(Max, value));
}
