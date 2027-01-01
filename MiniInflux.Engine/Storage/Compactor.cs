using MiniInflux.Net10.Model;

namespace MiniInflux.Net10.Storage;

/// <summary>
/// Multi-level shard compactor. Uses filename-based levels:
/// no prefix / l0-* => L0, l1-* => L1, l2-* => L2.
/// </summary>
public sealed class Compactor
{
    private readonly Manifest _manifest;
    private readonly ShardManager _shardManager;
    private readonly TombstoneStore _tombstones;
    private readonly SchemaRegistry _schema;
    private readonly StorageHealth? _health;
    // ponytail: min timestamp held by an in-flight flush snapshot, per db (long.MaxValue when none).
    // Data at or above it may still land in a new segment after this task's snapshot was taken, so
    // tombstone coverage is only retired below it (see TryRetireTombstones).
    private readonly Func<string, long>? _inFlightFlushMinTs;
    private readonly int _maxL0Segments;
    private readonly int _maxL1Segments;
    private readonly long _maxL0Bytes;
    private readonly long _maxL1Bytes;
    private readonly int _minFilesPerCompaction;
    private readonly int _maxPassesPerRun;
    private readonly long _maxSegmentFileBytes;
    private readonly double _segmentFillRatio;
    // ponytail: optional I/O budget for compaction output writes (bytes/second; 0 = unlimited).
    private readonly long _maxWriteBytesPerSecond;
    private readonly int _mergedColumnPointBudget;
    private long _throttleWindowStartTicks;
    private long _throttleWindowBytes;
    private readonly object _compactionLock = new();
    private readonly Func<IDisposable>? _beginPublish;
    private readonly Action? _segmentsPublished;
    private readonly Action<string, string, IReadOnlyList<string>>? _segmentsReplaced;
    private long _totalRuns;
    private long _totalTasks;
    private long _totalSegmentsMerged;
    private long _totalInputBytes;
    private long _totalOutputBytes;
    private long _totalDurationMs;
    private int _running;
    private int _paused;
    private int _queuedTasks;
    private DateTimeOffset? _lastRunUtc;

    public Compactor(Manifest manifest, ShardManager shardManager, TombstoneStore tombstones,
        SchemaRegistry schema, int maxL0Segments = 10, int maxL1Segments = 4,
        long maxL0Bytes = 512 * 1024 * 1024, long maxL1Bytes = 512 * 1024 * 1024,
        int minFilesPerCompaction = 2, int maxPassesPerRun = 8, StorageHealth? health = null,
        long maxSegmentFileBytes = 0, double segmentFillRatio = 0.5,
        long maxWriteBytesPerSecond = 0, Func<string, long>? inFlightFlushMinTs = null,
        Func<IDisposable>? beginPublish = null, Action? segmentsPublished = null,
        int mergedColumnPointBudget = 8192,
        Action<string, string, IReadOnlyList<string>>? segmentsReplaced = null)
    {
        _manifest = manifest;
        _beginPublish = beginPublish;
        _segmentsPublished = segmentsPublished;
        _segmentsReplaced = segmentsReplaced;
        _shardManager = shardManager;
        _tombstones = tombstones;
        _schema = schema;
        _health = health;
        _inFlightFlushMinTs = inFlightFlushMinTs;
        _maxL0Segments = maxL0Segments;
        _maxL1Segments = maxL1Segments;
        _maxL0Bytes = maxL0Bytes;
        _maxL1Bytes = maxL1Bytes;
        _minFilesPerCompaction = Math.Max(2, minFilesPerCompaction);
        _maxPassesPerRun = Math.Max(1, maxPassesPerRun);
        _maxSegmentFileBytes = maxSegmentFileBytes > 0 ? maxSegmentFileBytes : 512L * 1024 * 1024;
        _segmentFillRatio = segmentFillRatio is > 0 and <= 1 ? segmentFillRatio : 0.5;
        _maxWriteBytesPerSecond = Math.Max(0, maxWriteBytesPerSecond);
        _mergedColumnPointBudget = Math.Max(1, mergedColumnPointBudget);
    }

    public int CompactAll()
    {
        if (Volatile.Read(ref _paused) == 1) return 0;
        if (!Monitor.TryEnter(_compactionLock)) return 0;
        Interlocked.Exchange(ref _running, 1);
        var runSw = System.Diagnostics.Stopwatch.StartNew();
        try
        {
            // A backup may have paused compaction while this thread waited for the lock.
            if (Volatile.Read(ref _paused) == 1) return 0;
            int merged = 0;
            for (int pass = 0; pass < _maxPassesPerRun; pass++)
            {
                var tasks = BuildTasks();
                Interlocked.Exchange(ref _queuedTasks, tasks.Count);
                if (tasks.Count == 0)
                    break;

                int mergedThisPass = 0;
                foreach (var task in tasks)
                {
                    try
                    {
                        if (CompactShard(task.Db, task.Rp, task.Shard, task.Level, task.Files))
                        {
                            merged++;
                            mergedThisPass++;
                        }
                    }
                    catch (Exception ex)
                    {
                        // A failed task must not take the whole run down, and its partially written
                        // outputs must not survive to be adopted as real segments on restart.
                        _health?.RecordFailure("compaction_task", ex);
                        CleanupOrphanOutputs(task.Db, task.Rp, task.Shard.Id, task.Level);
                    }
                }

                if (mergedThisPass == 0)
                    break;
            }

            if (merged > 0)
            {
                Interlocked.Increment(ref _totalRuns);
                _lastRunUtc = DateTimeOffset.UtcNow;
            }
            return merged;
        }
        finally
        {
            Interlocked.Add(ref _totalDurationMs, runSw.ElapsedMilliseconds);
            Interlocked.Exchange(ref _queuedTasks, 0);
            Interlocked.Exchange(ref _running, 0);
            Monitor.Exit(_compactionLock);
        }
    }

    private const int ImportInputsPerMerge = 32;
    private const long ImportInputBytesPerMerge = 16L * 1024 * 1024;
    private long _lastImportOutputSequence;

    // Called only on a fresh, exclusively owned import staging database. Process oldest
    // L0 runs first. Earlier L1 packs are immutable so overlapping archive passes don't
    // repeatedly rewrite all previously imported history.
    internal void CompactImportSegments(string db, string rp, bool finish)
    {
        lock (_compactionLock)
        {
            foreach (var shard in _manifest.GetShards(db, rp))
            {
                var dir = _shardManager.ShardDir(db, rp, shard.Id);
                // The staging manifest appends L0 files in flush order; filesystem timestamps
                // can tie (especially on Windows) and are not a safe last-write tie-break.
                var inputs = shard.SegmentFiles
                    .Select(name => Path.Combine(dir, name))
                    .Where(path => InferLevel(path) == 0)
                    .Select(DescribeFile)
                    .ToList();
                List<FileCandidate> pack = [];
                long bytes = 0;

                void Merge()
                {
                    if (_health?.IsDiskSpaceSufficient() == false)
                        throw new IOException("insufficient disk space for InfluxDB import segment compaction");
                    var sequence = Math.Max(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), _lastImportOutputSequence + 1);
                    _lastImportOutputSequence = sequence;
                    try
                    {
                        if (!CompactShard(db, rp, shard, 1, pack, importSequence: sequence))
                            throw new IOException($"could not compact imported shard {db}/{rp}/{shard.Id}: {_health?.LastFailure}");
                    }
                    catch
                    {
                        CleanupOrphanOutputs(db, rp, shard.Id, 1);
                        throw;
                    }

                    pack.Clear();
                    bytes = 0;
                }

                foreach (var input in inputs)
                {
                    if (pack.Count >= 2 && input.Length > ImportInputBytesPerMerge - bytes)
                        Merge();
                    pack.Add(input);
                    bytes += input.Length;
                    if (pack.Count >= ImportInputsPerMerge || (pack.Count >= 2 && bytes >= ImportInputBytesPerMerge))
                        Merge();
                }

                if (finish && pack.Count >= 2)
                    Merge();
            }
        }
    }

    /// <summary>
    /// Prevents new compaction runs and waits (bounded) until the in-flight run releases the
    /// compaction lock. Used by online backup so segment files referenced by the manifest cannot
    /// be deleted while the backup copies them.
    /// </summary>
    public void Pause() => Interlocked.Exchange(ref _paused, 1);

    public void Resume() => Interlocked.Exchange(ref _paused, 0);

    public bool WaitForIdle(TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            if (Monitor.TryEnter(_compactionLock))
            {
                Monitor.Exit(_compactionLock);
                return true;
            }

            if (DateTime.UtcNow >= deadline)
                return false;
            Thread.Sleep(10);
        }
    }

    public CompactionStatsSnapshot GetStats()
    {
        var running = Interlocked.CompareExchange(ref _running, 0, 0) == 1;
        var queued = Interlocked.CompareExchange(ref _queuedTasks, 0, 0);
        int backlogTasks;
        long backlogBytes = 0;
        if (running)
        {
            backlogTasks = queued;
        }
        else
        {
            var tasks = BuildTasks();
            backlogTasks = tasks.Count;
            foreach (var t in tasks)
                foreach (var f in t.Files)
                    backlogBytes += f.Length;
        }
        return new CompactionStatsSnapshot
        {
            TotalRuns = Interlocked.Read(ref _totalRuns),
            TotalTasks = Interlocked.Read(ref _totalTasks),
            TotalSegmentsMerged = Interlocked.Read(ref _totalSegmentsMerged),
            TotalInputBytes = Interlocked.Read(ref _totalInputBytes),
            TotalOutputBytes = Interlocked.Read(ref _totalOutputBytes),
            TotalDurationMs = Interlocked.Read(ref _totalDurationMs),
            Running = running,
            QueuedTasks = queued,
            BacklogTasks = backlogTasks,
            BacklogBytes = backlogBytes,
            LastRunUtc = _lastRunUtc
        };
    }

    private List<CompactionTask> BuildTasks()
    {
        var tasks = new List<CompactionTask>();
        foreach (var db in _manifest.ListDatabases())
        {
            foreach (var rp in _manifest.ListRetentionPolicies(db))
            {
                foreach (var shard in _manifest.GetShards(db, rp.Name))
                {
                    var shardDir = _shardManager.ShardDir(db, rp.Name, shard.Id);
                    var segFiles = shard.SegmentFiles
                        .Select(file => Path.Combine(shardDir, file))
                        .Where(File.Exists)
                        .ToList();

                    var described = DescribeFiles(segFiles);
                    var claimed = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

                    var l0Task = BuildLevelTask(
                        db, rp.Name, shard, 1,
                        described.Where(f => f.Level == 0 && !claimed.Contains(f.Path)).ToList(),
                        described.Where(f => f.Level == 1 && !claimed.Contains(f.Path)).ToList(),
                        _maxL0Segments, _maxL0Bytes);
                    if (l0Task != null)
                    {
                        tasks.Add(l0Task);
                        foreach (var file in l0Task.Files)
                            claimed.Add(file.Path);
                    }

                    var l1Task = BuildLevelTask(
                        db, rp.Name, shard, 2,
                        described.Where(f => f.Level == 1 && !claimed.Contains(f.Path)).ToList(),
                        described.Where(f => f.Level == 2 && !claimed.Contains(f.Path)).ToList(),
                        _maxL1Segments, _maxL1Bytes);
                    if (l1Task != null)
                    {
                        tasks.Add(l1Task);
                        foreach (var file in l1Task.Files)
                            claimed.Add(file.Path);
                    }
                }
            }
        }
        return tasks;
    }

    private List<FileCandidate> DescribeFiles(List<string> segFiles) =>
        segFiles.Select(DescribeFile)
            .OrderBy(x => x.LastWriteUtc)
            .ThenBy(x => x.Path, StringComparer.OrdinalIgnoreCase)
            .ToList();

    private FileCandidate DescribeFile(string path)
        => new(path, SafeLength(path), SafeWriteTime(path), InferLevel(path), null, null);

    private FileCandidate ReadTimeRange(FileCandidate file)
    {
        long? minTimeNs = null;
        long? maxTimeNs = null;
        try
        {
            var metadata = SegmentReader.ReadMetadata(file.Path);
            if (metadata.Count > 0)
            {
                minTimeNs = metadata.Min(m => m.MinTime);
                maxTimeNs = metadata.Max(m => m.MaxTime);
            }
        }
        catch (Exception ex) { _health?.RecordFailure("compaction_metadata", ex); }

        return file with { MinTimeNs = minTimeNs, MaxTimeNs = maxTimeNs };
    }

    private CompactionTask? BuildLevelTask(
        string db,
        string rp,
        ShardGroupInfo shard,
        int outputLevel,
        List<FileCandidate> currentLevelFiles,
        List<FileCandidate> overlapLevelFiles,
        int segmentThreshold,
        long byteThreshold)
    {
        var requiredFiles = Math.Min(_minFilesPerCompaction, Math.Max(1, segmentThreshold));
        if (currentLevelFiles.Count < requiredFiles)
            return null;

        var totalBytes = currentLevelFiles.Sum(f => f.Length);
        var triggerByCount = currentLevelFiles.Count >= segmentThreshold;
        var triggerByBytes = byteThreshold > 0 && totalBytes >= byteThreshold;
        if (!triggerByCount && !triggerByBytes)
            return null;

        var selected = new List<FileCandidate>();
        long selectedBytes = 0;
        foreach (var file in currentLevelFiles)
        {
            selected.Add(file);
            selectedBytes += file.Length;

            if (selected.Count >= requiredFiles && byteThreshold > 0 && selectedBytes >= byteThreshold)
                break;
            if (selected.Count >= segmentThreshold && byteThreshold <= 0)
                break;
        }

        if (selected.Count < requiredFiles)
            selected = currentLevelFiles.Take(requiredFiles).ToList();

        selected = selected.Select(ReadTimeRange).ToList();
        var describedOverlaps = overlapLevelFiles.Select(ReadTimeRange).ToList();
        var includeAllOverlaps = selected.Any(file => !file.MinTimeNs.HasValue || !file.MaxTimeNs.HasValue);
        if (describedOverlaps.Count > 0)
        {
            var selectedMinTime = selected.Where(f => f.MinTimeNs.HasValue).Select(f => f.MinTimeNs!.Value).DefaultIfEmpty(long.MinValue).Min();
            var selectedMaxTime = selected.Where(f => f.MaxTimeNs.HasValue).Select(f => f.MaxTimeNs!.Value).DefaultIfEmpty(long.MaxValue).Max();
            foreach (var overlap in describedOverlaps)
            {
                if (includeAllOverlaps || Overlaps(overlap, selectedMinTime, selectedMaxTime))
                    selected.Add(overlap);
            }
        }

        return new CompactionTask(db, rp, shard, outputLevel, selected
            .GroupBy(f => f.Path, StringComparer.OrdinalIgnoreCase)
            .Select(g => g.First())
            .ToList());
    }

    private static bool Overlaps(FileCandidate candidate, long minTimeNs, long maxTimeNs)
    {
        if (!candidate.MinTimeNs.HasValue || !candidate.MaxTimeNs.HasValue)
            return true;
        return candidate.MaxTimeNs.Value >= minTimeNs && candidate.MinTimeNs.Value <= maxTimeNs;
    }

    private bool CompactShard(string db, string rp, ShardGroupInfo shard, int outputLevel, List<FileCandidate> segFiles, long? importSequence = null)
    {
        if (segFiles.Count == 0) return false;

        // Capture before rewriting: a flush snapshot in flight now may write pre-delete points to a
        // new segment after this task's snapshot was taken, so coverage is only retired below it.
        long gcFloor = _inFlightFlushMinTs != null && _tombstones.HasTombstones(db)
            ? _inFlightFlushMinTs(db)
            : long.MaxValue;
        // A delete that lands after the inputs were read cannot have been applied to the rewritten
        // output, so retirement is skipped whenever the store mutated during the rewrite.
        long tombstoneVersionAtRead = _tombstones.CurrentVersion;

        var orderedInputs = importSequence.HasValue ? segFiles : segFiles
            .OrderByDescending(f => f.Level)
            .ThenBy(f => f.LastWriteUtc)
            .ThenBy(f => f.Path, StringComparer.OrdinalIgnoreCase)
            .ToList();

        // Footer metadata per input, read once: drives group enumeration, batch sizing, and the
        // legacy-format detection.
        var inputMetas = new List<(string Path, List<SegmentColumnMeta> Metas)>(orderedInputs.Count);
        var allV4 = true;
        foreach (var file in orderedInputs)
        {
            try
            {
                var read = SegmentReader.ReadMetadataWithInfo(file.Path);
                inputMetas.Add((file.Path, read.Metadata));
                allV4 &= read.UsedFooter;
            }
            catch (Exception ex) { _health?.RecordFailure("compaction_metadata", ex); return false; }
        }

        // Validate every input column kind before writing any output: a conflict discovered after
        // the first chunk was written used to leave unregistered l1/l2 files that Recover adopted.
        try
        {
            _schema.ValidateFieldTypes(db, inputMetas
                .SelectMany(x => x.Metas)
                .Select(m => (m.Measurement, m.Field, m.Kind)));
        }
        catch (FieldConflictException ex)
        {
            _health?.RecordFailure("compaction_schema", ex);
            return false;
        }

        // Legacy v2 files store tags in a synthetic column and need whole-file materialization to
        // normalize; fall back to the original path for them (rare, old data only).
        var hasLegacyTagColumns = inputMetas.Any(x => x.Metas.Any(m =>
            m.TagsCanonical.Length == 0 && m.Field == "tag" && m.Kind == FieldKind.String));
        if (hasLegacyTagColumns && !importSequence.HasValue)
            return CompactShardMaterialized(db, rp, shard, outputLevel, orderedInputs, gcFloor, tombstoneVersionAtRead);

        var shardDir = _shardManager.ShardDir(db, rp, shard.Id);
        var nowMs = importSequence ?? DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        var retentionCutoffNs = GetRetentionCutoffNs(db, rp);

        // Enumerate distinct (measurement, tags, field) groups across all inputs with their
        // per-input columns.
        var groups = new Dictionary<(string Meas, string Tags, string Field), List<(int FileIdx, SegmentColumnMeta Meta)>>();
        for (var fi = 0; fi < inputMetas.Count; fi++)
            foreach (var meta in inputMetas[fi].Metas)
            {
                var key = (meta.Measurement, meta.TagsCanonical, meta.Field);
                if (!groups.TryGetValue(key, out var list)) groups[key] = list = [];
                list.Add((fi, meta));
            }

        if (groups.Count == 0) return false;

        var orderedGroups = groups.Keys
            .OrderBy(k => k.Meas, StringComparer.Ordinal)
            .ThenBy(k => k.Tags, StringComparer.Ordinal)
            .ThenBy(k => k.Field, StringComparer.Ordinal)
            .ToList();

        // Online packing uses the same v4 writer as offline repack: the limit is applied
        // to actual encoded blocks including the footer, not uncompressed estimates.
        // Only one encoded column and footer descriptors are retained in the writer.
        using var writer = new OfflineShardRepacker.PackedWriter(shardDir, _maxSegmentFileBytes,
            drive: null, recompressor: null, level: outputLevel, sequenceOverride: nowMs,
            cold: outputLevel >= 2, onFileWritten: _maxWriteBytesPerSecond > 0 ? ThrottleAfterWrite : null);
        // Only take the copy path when no filtering, legacy normalization, conflict resolution
        // or large-block splitting is needed. A concurrent delete remains authoritative via the
        // tombstone version and read filtering; it cannot retire coverage from this output.
        var cleanHistory = allV4 && !hasLegacyTagColumns && outputLevel >= 2 &&
            !retentionCutoffNs.HasValue && !_tombstones.HasTombstones(db) &&
            _mergedColumnPointBudget <= 8192 && groups.Values.All(NonOverlappingBounded);
        if (cleanHistory)
        {
            OfflineShardRepacker.PackCleanHistory(orderedInputs.Select(f => f.Path).ToArray(), writer, _mergedColumnPointBudget);
            _manifest.UpdateIndexes(db, orderedGroups.Select(g => (g.Meas, g.Tags, ParseTags(g.Tags))));
        }
        else
        {
            foreach (var col in MergeColumnsStreaming(db, rp, inputMetas, groups, orderedGroups, retentionCutoffNs))
                writer.Append(col);
        }
        writer.Finish();
        var mergedPaths = writer.Paths;

        var finalized = FinalizeCompaction(db, rp, shard.Id, orderedInputs, mergedPaths);
        if (finalized) TryRetireTombstones(db, rp, shard, orderedInputs, mergedPaths, gcFloor, tombstoneVersionAtRead);
        else CleanupOrphanOutputs(db, rp, shard.Id, outputLevel);
        return finalized;
    }

    private bool NonOverlappingBounded(List<(int FileIdx, SegmentColumnMeta Meta)> entries)
    {
        long previous = 0;
        bool first = true;
        foreach (var entry in entries.OrderBy(e => e.Meta.MinTime))
        {
            var meta = entry.Meta;
            if (meta.PointCount <= 0 || meta.PointCount > _mergedColumnPointBudget || (!first && meta.MinTime <= previous))
                return false;
            previous = meta.MaxTime;
            first = false;
        }
        return true;
    }

    /// <summary>
    /// Decoded-bytes budget for one merge batch. The previous point-count budget (2M points)
    /// scaled with per-point width and input-file count, so a wide or multi-file compaction could
    /// still pin hundreds of MB. A byte budget bounds the peak directly: decoded columns plus the
    /// filtered/merged copies stay within a small multiple of this value.
    /// </summary>
    private const long CompactionBatchByteBudget = 64L * 1024 * 1024;

    /// <summary>
    /// ponytail: streaming merge. Previously every input segment was fully decoded into memory
    /// before merging, so a byte-triggered compaction of large files pinned multiple GB on the heap.
    /// Now groups are processed in batches sized by estimated decoded bytes; each batch decodes only
    /// its own columns (one pass per input file), merges them, and the resulting columns are written
    /// out and dropped before the next batch. Peak memory is one batch plus one output chunk.
    /// </summary>
    private IEnumerable<SegmentColumn> MergeColumnsStreaming(
        string db,
        string rp,
        List<(string Path, List<SegmentColumnMeta> Metas)> inputMetas,
        Dictionary<(string Meas, string Tags, string Field), List<(int FileIdx, SegmentColumnMeta Meta)>> groups,
        List<(string Meas, string Tags, string Field)> orderedGroups,
        long? retentionCutoffNs)
    {
        var batch = new List<(string Meas, string Tags, string Field)>();
        long batchBytes = 0;
        foreach (var group in orderedGroups)
        {
            batch.Add(group);
            foreach (var (_, meta) in groups[group]) batchBytes += EstimateGroupBytes(meta);
            if (batchBytes < CompactionBatchByteBudget) continue;

            foreach (var col in MergeBatch(db, rp, batch, groups, inputMetas, retentionCutoffNs))
                yield return col;
            batch = [];
            batchBytes = 0;
        }
        if (batch.Count > 0)
            foreach (var col in MergeBatch(db, rp, batch, groups, inputMetas, retentionCutoffNs))
                yield return col;
    }

    private IEnumerable<SegmentColumn> MergeBatch(
        string db,
        string rp,
        List<(string Meas, string Tags, string Field)> batch,
        Dictionary<(string Meas, string Tags, string Field), List<(int FileIdx, SegmentColumnMeta Meta)>> groups,
        List<(string Path, List<SegmentColumnMeta> Metas)> inputMetas,
        long? retentionCutoffNs)
    {
        var batchSet = new HashSet<(string Meas, string Tags, string Field)>(batch);

        // One pass per input file, decoding only the batch's columns; columns arrive in input
        // order, which preserves the existing last-write-wins tie-break (newest input wins).
        var decoded = new Dictionary<(string Meas, string Tags, string Field), List<SegmentColumn>>();
        for (var fi = 0; fi < inputMetas.Count; fi++)
        {
            List<SegmentColumn> cols;
            try { cols = SegmentReader.ReadSegmentSelected(inputMetas[fi].Path, (m, t, f) => batchSet.Contains((m, t, f))); }
            catch (Exception ex)
            {
                _health?.RecordFailure("compaction_read", ex);
                throw;
            }
            foreach (var col in cols)
            {
                var key = (col.Measurement, col.TagsCanonical, col.Field);
                if (!decoded.TryGetValue(key, out var list)) decoded[key] = list = [];
                list.Add(col);
            }
        }

        foreach (var group in batch)
        {
            if (!decoded.TryGetValue(group, out var cols)) continue;

            // Tombstones are applied per column before the merge, matching the previous behavior.
            var filtered = new List<SegmentColumn>(cols.Count);
            foreach (var col in cols)
            {
                if (_tombstones.IsColumnDeleted(db, col.Measurement, col.TagsCanonical, col.MinTime, col.MaxTime, rp))
                    continue;
                var (ts, vals) = _tombstones.FilterColumnDeleted(db, col.Measurement, col.TagsCanonical, col.Timestamps, col.Values, rp);
                if (retentionCutoffNs.HasValue)
                    (ts, vals) = ApplyRetentionCutoff(ts, vals, retentionCutoffNs.Value);
                if (ts.Count == 0) continue;
                filtered.Add(col with { Timestamps = ts, Values = vals, MinTime = ts[0], MaxTime = ts[^1] });
            }
            if (filtered.Count == 0) continue;

            var registered = false;
            foreach (var merged in MergeGroupColumns(group, filtered))
            {
                if (!registered)
                {
                    _schema.ValidateAndRegisterColumns(db, [merged]);
                    _manifest.UpdateIndexes(db, [(group.Meas, group.Tags, ParseTags(group.Tags))]);
                    registered = true;
                }
                yield return merged;
            }
        }
    }

    /// <summary>
    /// K-way merge of sorted, deduplicated columns, yielded in point-budgeted chunks. On equal
    /// timestamps the column from the latest input (highest position in the ordered input list)
    /// wins, matching the previous SortedDictionary-based merge semantics.
    /// <para>
    /// When all inputs are strictly non-overlapping in time they are concatenated directly instead
    /// of going through the heap, since no equal-timestamp tie-break is possible.
    /// </para>
    /// </summary>
    private IEnumerable<SegmentColumn> MergeGroupColumns((string Meas, string Tags, string Field) group, List<SegmentColumn> cols)
    {
        var kind = cols[0].Kind;

        // Fast path: sort by MinTime; if every column starts strictly after the previous one ends,
        // there are no overlapping timestamps and concatenation is order-correct.
        var sorted = cols.OrderBy(c => c.MinTime).ToList();
        var nonOverlapping = true;
        for (var i = 1; i < sorted.Count; i++)
        {
            if (sorted[i].MinTime <= sorted[i - 1].MaxTime) { nonOverlapping = false; break; }
        }

        var merged = nonOverlapping ? ConcatenateNonOverlapping(sorted) : HeapMerge(cols);

        var ts = new List<long>();
        var vals = new List<FieldValue>();
        foreach (var (t, v) in merged)
        {
            ts.Add(t);
            vals.Add(v);
            if (ts.Count >= _mergedColumnPointBudget)
            {
                yield return new SegmentColumn(group.Meas, group.Tags, group.Field, kind, ts[0], ts[^1], ts, vals);
                ts = new List<long>();
                vals = new List<FieldValue>();
            }
        }
        if (ts.Count > 0)
            yield return new SegmentColumn(group.Meas, group.Tags, group.Field, kind, ts[0], ts[^1], ts, vals);
    }

    private static IEnumerable<(long Ts, FieldValue Val)> ConcatenateNonOverlapping(List<SegmentColumn> sorted)
    {
        foreach (var col in sorted)
            for (var i = 0; i < col.Timestamps.Count; i++)
                yield return (col.Timestamps[i], col.Values[i]);
    }

    private static IEnumerable<(long Ts, FieldValue Val)> HeapMerge(List<SegmentColumn> cols)
    {
        var heap = new PriorityQueue<(int Col, int Idx, long Ts), long>();
        for (var c = 0; c < cols.Count; c++)
        {
            var timestamps = cols[c].Timestamps;
            if (timestamps.Count > 0) heap.Enqueue((c, 0, timestamps[0]), timestamps[0]);
        }

        while (heap.TryDequeue(out var item, out var priority))
        {
            var (col, idx, timestamp) = item;
            var value = cols[col].Values[idx];

            // Resolve equal-timestamp duplicates: the highest input position wins. Every losing
            // cursor must advance here; the final winner advances exactly once below.
            while (heap.TryPeek(out _, out var nextPriority) && nextPriority == priority)
            {
                var (col2, idx2, _) = heap.Dequeue();
                if (col2 > col)
                {
                    EnqueueNext(heap, cols, col, idx);
                    col = col2; idx = idx2;
                    value = cols[col].Values[idx];
                }
                else
                {
                    EnqueueNext(heap, cols, col2, idx2);
                }
            }

            yield return (timestamp, value);
            EnqueueNext(heap, cols, col, idx);
        }
    }

    private static void EnqueueNext(PriorityQueue<(int Col, int Idx, long Ts), long> heap, List<SegmentColumn> cols, int col, int idx)
    {
        var next = idx + 1;
        if (next < cols[col].Timestamps.Count)
        {
            var ts = cols[col].Timestamps[next];
            heap.Enqueue((col, next, ts), ts);
        }
    }

    /// <summary>
    /// Retention cutoff (now - duration) for the db/rp, or null for infinite retention. Points
    /// older than the cutoff are dropped during compaction so data inside a long-lived shard
    /// does not survive until the whole shard ages out.
    /// </summary>
    private long? GetRetentionCutoffNs(string db, string rp)
    {
        var rpInfo = _manifest.GetRp(db, rp);
        if (rpInfo == null || rpInfo.DurationNs <= 0) return null;
        var nowNs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() * 1_000_000;
        return rpInfo.DurationNs >= nowNs ? 0 : nowNs - rpInfo.DurationNs;
    }

    /// <summary>Drop timestamps below the retention cutoff (sorted input; binary search the split).</summary>
    private static (List<long> Ts, List<FieldValue> Vals) ApplyRetentionCutoff(
        List<long> ts, List<FieldValue> vals, long cutoffNs)
    {
        int lo = 0, hi = ts.Count - 1, first = ts.Count;
        while (lo <= hi)
        {
            var mid = (lo + hi) >> 1;
            if (ts[mid] >= cutoffNs) { first = mid; hi = mid - 1; }
            else lo = mid + 1;
        }
        if (first == 0) return (ts, vals);
        if (first == ts.Count) return (new List<long>(), new List<FieldValue>());
        return (ts.GetRange(first, ts.Count - first), vals.GetRange(first, vals.Count - first));
    }

    private static long EstimateGroupBytes(SegmentColumnMeta meta)
    {
        long perPoint = meta.Kind == FieldKind.String ? 8 + 24 : 8 + 8;
        long header = 128 + (meta.Measurement.Length + meta.TagsCanonical.Length + meta.Field.Length) * 2L;
        return meta.PointCount * perPoint + header;
    }

    /// <summary>
    /// Original whole-file materialization path, kept for legacy v2 tag-column normalization where
    /// points must be rebuilt before the merge.
    /// </summary>
    private bool CompactShardMaterialized(string db, string rp, ShardGroupInfo shard, int outputLevel,
        List<FileCandidate> orderedInputs, long gcFloor, long tombstoneVersionAtRead)
    {
        var allColumns = new List<SegmentColumn>();
        foreach (var file in orderedInputs)
        {
            try { allColumns.AddRange(NormalizeLegacyTagColumns(SegmentReader.ReadSegment(file.Path))); }
            catch (Exception ex) { _health?.RecordFailure("compaction_read", ex); return false; }
        }

        if (allColumns.Count == 0) return false;

        var retentionCutoffNs = GetRetentionCutoffNs(db, rp);
        var filtered = new List<SegmentColumn>();
        foreach (var col in allColumns)
        {
            if (_tombstones.IsColumnDeleted(db, col.Measurement, col.TagsCanonical, col.MinTime, col.MaxTime, rp))
                continue;

            var (ts, vals) = _tombstones.FilterColumnDeleted(db, col.Measurement, col.TagsCanonical, col.Timestamps, col.Values, rp);
            if (retentionCutoffNs.HasValue)
                (ts, vals) = ApplyRetentionCutoff(ts, vals, retentionCutoffNs.Value);
            if (ts.Count == 0) continue;

            filtered.Add(new SegmentColumn(
                col.Measurement, col.TagsCanonical, col.Field, col.Kind,
                ts[0], ts[^1], ts, vals, col.Stats));
        }

        if (filtered.Count == 0)
        {
            var emptied = FinalizeCompaction(db, rp, shard.Id, orderedInputs, []);
            if (emptied) TryRetireTombstones(db, rp, shard, orderedInputs, [], gcFloor, tombstoneVersionAtRead);
            else CleanupOrphanOutputs(db, rp, shard.Id, outputLevel);
            return emptied;
        }

        var merged = MergeColumns(filtered);
        if (merged.Count == 0) return false;

        _schema.ValidateAndRegisterColumns(db, merged);
        var shardDir = _shardManager.ShardDir(db, rp, shard.Id);
        var nowMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        // ponytail: honor MaxSegmentFileBytes on the *output* too. A merge of N 512MB inputs could
        // otherwise produce a multi-GB L1/L2 file that violates the configured size cap. Split the
        // merged columns (kept column-aligned so each output file stays a valid segment) into chunks
        // of at most the cap. We apply the same tail-merge rule as the flush path: once the current
        // chunk clears the fill floor and the *remaining* columns are smaller than that floor, we
        // stop opening new files and pack them in, so compaction never emits a tiny trailing .seg.
        var mergedPaths = new List<string>();
        var chunk = new List<SegmentColumn>(Math.Min(merged.Count, 1 << 14));
        long chunkBytes = 0;
        long remaining = 0;
        foreach (var c in merged) remaining += EstimateColumnBytes(c);
        var fillFloor = (long)(_maxSegmentFileBytes * _segmentFillRatio);
        for (int i = 0; i < merged.Count; i++)
        {
            var col = merged[i];
            var colBytes = EstimateColumnBytes(col);
            remaining -= colBytes;
            if (chunk.Count > 0 && chunkBytes >= fillFloor && chunkBytes + colBytes > _maxSegmentFileBytes
                && remaining >= fillFloor)
            {
                WriteMergedChunk(shardDir, outputLevel, nowMs, chunk, mergedPaths);
                chunk.Clear();
                chunkBytes = 0;
            }
            chunk.Add(col);
            chunkBytes += colBytes;
        }
        if (chunk.Count > 0)
            WriteMergedChunk(shardDir, outputLevel, nowMs, chunk, mergedPaths);

        _manifest.UpdateIndexes(db, merged
            .GroupBy(c => (c.Measurement, c.TagsCanonical))
            .Select(g => (g.Key.Measurement, g.Key.TagsCanonical, ParseTags(g.Key.TagsCanonical))));
        var finalized = FinalizeCompaction(db, rp, shard.Id, orderedInputs, mergedPaths);
        if (finalized) TryRetireTombstones(db, rp, shard, orderedInputs, mergedPaths, gcFloor, tombstoneVersionAtRead);
        else CleanupOrphanOutputs(db, rp, shard.Id, outputLevel);
        return finalized;
    }

    /// <summary>
    /// Tombstone GC: when a pass rewrites EVERY segment file currently registered for the shard,
    /// the deletes inside the rewritten range were physically applied and the corresponding
    /// coverage can be retired, ending the permanent read-time filtering cost after a DELETE.
    /// Coverage at or above the in-flight-flush floor is kept — that data may still land in a
    /// segment written after this task's snapshot was taken.
    /// </summary>
    private void TryRetireTombstones(string db, string rp, ShardGroupInfo shard, List<FileCandidate> inputs,
        List<string> mergedPaths, long gcFloor, long tombstoneVersionAtRead)
    {
        if (_tombstones.CurrentVersion != tombstoneVersionAtRead) return;
        if (!FullyRewroteShard(db, rp, shard, inputs, mergedPaths)) return;
        if (inputs.Any(f => !f.MinTimeNs.HasValue || !f.MaxTimeNs.HasValue)) return;

        var rewrittenMin = inputs.Min(f => f.MinTimeNs!.Value);
        var rewrittenMax = inputs.Max(f => f.MaxTimeNs!.Value);
        var retireMax = Math.Min(rewrittenMax, gcFloor - 1);
        if (retireMax < rewrittenMin) return;

        _tombstones.RemoveCoveredRange(db, rewrittenMin, retireMax, rp);
    }

    private bool FullyRewroteShard(string db, string rp, ShardGroupInfo shard, List<FileCandidate> inputs, List<string> mergedPaths)
    {
        var inputPaths = new HashSet<string>(inputs.Select(f => f.Path), StringComparer.OrdinalIgnoreCase);
        var ownOutputs = new HashSet<string>(mergedPaths, StringComparer.OrdinalIgnoreCase);
        var shardDir = _shardManager.ShardDir(db, rp, shard.Id);

        // Re-read the manifest: a flush that registered a segment after this task's snapshot was
        // taken may contain data written after the rewrite, so it must block tombstone retirement.
        var current = _manifest.GetShards(db, rp).FirstOrDefault(s => s.Id == shard.Id);
        if (current == null) return false;

        foreach (var name in current.SegmentFiles)
        {
            var path = Path.Combine(shardDir, name);
            if (inputPaths.Contains(path) || ownOutputs.Contains(path)) continue;
            return false;
        }

        if (!Directory.Exists(shardDir)) return true;
        foreach (var path in Directory.EnumerateFiles(shardDir, "*.seg"))
            if (!inputPaths.Contains(path) && !ownOutputs.Contains(path))
                return false;

        return true;
    }

    private static long EstimateColumnBytes(SegmentColumn col)
    {
        // ponytail: columnar on-disk estimate (matches SegmentWriter's delta/column encoding). Per
        // point we store an 8-byte timestamp plus an 8-byte value (non-string field; string fields
        // are rarer and we overestimate them slightly to stay safe). The series header (measurement,
        // tags, field name) is stored once for the whole column, so it is amortized here. Using the
        // old per-point 64-byte estimate over-estimated ~8x and could emit many tiny merged files.
        long points = col.Timestamps.Count;
        long perPoint = col.Kind == FieldKind.String
            ? 8 + 24 + (col.Values.Count > 0 ? (col.Values[0].String?.Length ?? 0) * 2L : 0)
            : 8 + 8;
        // ponytail: the on-disk layout stores each column TWICE — once in the data section (strings,
        // kind, min/max ts, count, codec bytes, block length prefixes, block stats) and again in the
        // metadata footer (strings, kind, min/max, count, codec bytes, stats) — plus shared per-file
        // magic/version/footer/CRC bytes. The old 64-byte base ignored the metadata copy and file
        // overhead, underestimating small columns ~1.7x, which let tail-merged output exceed
        // MaxSegmentFileBytes. 128 base + UTF-8-length strings x2 (data + metadata) tracks reality
        // closely for tiny columns while staying negligible for payload-dominated large ones.
        long header = 128 + (col.Measurement.Length + col.TagsCanonical.Length + col.Field.Length) * 2L;
        return points * perPoint + header;
    }

    private void WriteMergedChunk(string shardDir, int outputLevel, long nowMs, List<SegmentColumn> chunk, List<string> mergedPaths)
    {
        var path = Path.Combine(shardDir, $"l{outputLevel}-{nowMs}-{Guid.NewGuid():N}.seg");
        SegmentWriter.WriteColumns(path, chunk);
        mergedPaths.Add(path);

        if (_maxWriteBytesPerSecond > 0)
            ThrottleAfterWrite(new FileInfo(path).Length);
    }

    /// <summary>
    /// ponytail: fixed-window I/O budget. After each merged chunk write, account its size against a
    /// one-second window; when the window budget is exhausted, sleep out the remainder so background
    /// compaction cannot saturate disk at the expense of foreground reads/writes.
    /// </summary>
    private void ThrottleAfterWrite(long bytesWritten)
    {
        var now = Environment.TickCount64;
        if (_throttleWindowStartTicks == 0 || now - _throttleWindowStartTicks >= 1000)
        {
            _throttleWindowStartTicks = now;
            _throttleWindowBytes = 0;
        }

        _throttleWindowBytes += bytesWritten;
        if (_throttleWindowBytes <= _maxWriteBytesPerSecond)
            return;

        var elapsed = now - _throttleWindowStartTicks;
        if (elapsed < 1000)
            Thread.Sleep((int)(1000 - elapsed));

        // Start a fresh window after the pause.
        _throttleWindowStartTicks = Environment.TickCount64;
        _throttleWindowBytes = 0;
    }

    private bool FinalizeCompaction(string db, string rp, int shardId, List<FileCandidate> sourceFiles, List<string> mergedPaths)
    {
        IDisposable? acquired;
        try { acquired = _beginPublish?.Invoke(); }
        catch (Exception ex)
        {
            // Publication never started: these paths are only the outputs of this
            // attempt. Keep every registered source and remove the unpublished files.
            _health?.RecordFailure("compaction_publish", ex);
            foreach (var p in mergedPaths) TryDelete(p);
            return false;
        }
        using var publication = acquired;
        bool replaced;
        try
        {
            replaced = _manifest.ReplaceSegmentsInShard(
                db,
                rp,
                shardId,
                sourceFiles.Select(f => f.Path),
                mergedPaths);
        }
        catch (Exception ex)
        {
            _health?.RecordFailure("compaction_manifest", ex);
            foreach (var p in mergedPaths)
                TryDelete(p);
            return false;
        }

        if (!replaced)
        {
            // The shard disappeared (DROP SHARD / DROP RETENTION POLICY). Delete only our outputs;
            // deleting the inputs here used to destroy data that was never re-registered.
            foreach (var p in mergedPaths)
                TryDelete(p);
            return false;
        }

        _segmentsPublished?.Invoke();
        _segmentsReplaced?.Invoke(db, rp, sourceFiles.Select(f => f.Path).ToArray());
        foreach (var source in sourceFiles)
            TryDelete(source.Path);

        long inputBytes = 0;
        foreach (var source in sourceFiles) inputBytes += source.Length;
        long outputBytes = 0;
        foreach (var p in mergedPaths)
            outputBytes += SafeLength(p);

        Interlocked.Increment(ref _totalTasks);
        Interlocked.Add(ref _totalSegmentsMerged, sourceFiles.Count);
        Interlocked.Add(ref _totalInputBytes, inputBytes);
        Interlocked.Add(ref _totalOutputBytes, outputBytes);
        return true;
    }

    /// <summary>Deletes output-level files this task wrote but never registered.</summary>
    private void CleanupOrphanOutputs(string db, string rp, int shardId, int outputLevel)
    {
        var shardDir = _shardManager.ShardDir(db, rp, shardId);
        if (!Directory.Exists(shardDir)) return;

        var registered = new HashSet<string>(
            (_manifest.GetShards(db, rp).FirstOrDefault(s => s.Id == shardId)?.SegmentFiles ?? [])
                .Select(name => Path.GetFileName(name)),
            StringComparer.OrdinalIgnoreCase);

        foreach (var path in Directory.EnumerateFiles(shardDir, $"l{outputLevel}-*.seg"))
            if (!registered.Contains(Path.GetFileName(path)))
                TryDelete(path);
    }

    private static int InferLevel(string segmentPath)
    {
        var name = Path.GetFileName(segmentPath);
        if (name.StartsWith("l2-", StringComparison.OrdinalIgnoreCase)) return 2;
        if (name.StartsWith("l1-", StringComparison.OrdinalIgnoreCase)) return 1;
        return 0;
    }

    private void TryDelete(string path)
    {
        try { File.Delete(path); }
        catch (Exception ex) { _health?.RecordFailure("compaction_delete", ex); }
    }

    private long SafeLength(string path)
    {
        try { return new FileInfo(path).Length; }
        catch (Exception ex) { _health?.RecordFailure("compaction_file_length", ex); return 0; }
    }

    private DateTime SafeWriteTime(string path)
    {
        try { return File.GetLastWriteTimeUtc(path); }
        catch (Exception ex) { _health?.RecordFailure("compaction_file_timestamp", ex); return DateTime.MinValue; }
    }

    private static List<SegmentColumn> MergeColumns(List<SegmentColumn> columns)
    {
        var groups = columns.GroupBy(c => (c.Measurement, c.TagsCanonical, c.Field));
        var result = new List<SegmentColumn>();

        foreach (var g in groups)
        {
            var tsMap = new SortedDictionary<long, FieldValue>();
            var kind = g.First().Kind;

            foreach (var col in g)
                for (int i = 0; i < col.Timestamps.Count; i++)
                    tsMap[col.Timestamps[i]] = col.Values[i];

            var ts = tsMap.Keys.ToList();
            var vals = tsMap.Values.ToList();

            result.Add(new SegmentColumn(
                g.Key.Measurement, g.Key.TagsCanonical, g.Key.Field, kind,
                ts[0], ts[^1], ts, vals));
        }

        return result;
    }

    private static List<SegmentColumn> NormalizeLegacyTagColumns(List<SegmentColumn> columns)
    {
        if (!columns.Any(column => column.TagsCanonical.Length == 0
            && column.Field == "tag"
            && column.Kind == FieldKind.String))
            return columns;

        var points = ColumnsToPoints(columns);
        var normalized = false;
        foreach (var point in points)
        {
            if (point.Tags.Count != 0
                || !point.Fields.Remove("tag", out var tag)
                || tag.Kind != FieldKind.String
                || string.IsNullOrEmpty(tag.String))
                continue;
            point.Tags["tag"] = tag.String;
            normalized = true;
        }

        return normalized
            ? SegmentWriter.BuildColumns(points.Select(point => (point, SeriesKey.From(point))))
            : columns;
    }

    private static List<Point> ColumnsToPoints(List<SegmentColumn> columns)
    {
        var map = new Dictionary<(string Measurement, string Tags, long Timestamp), Dictionary<string, FieldValue>>();

        foreach (var col in columns)
        {
            for (int i = 0; i < col.Timestamps.Count; i++)
            {
                var key = (col.Measurement, col.TagsCanonical, col.Timestamps[i]);
                if (!map.TryGetValue(key, out var fields))
                {
                    fields = new(StringComparer.Ordinal);
                    map[key] = fields;
                }
                fields[col.Field] = col.Values[i];
            }
        }

        return map.Select(kv => new Point
        {
            Measurement = kv.Key.Measurement,
            Tags = ParseTags(kv.Key.Tags),
            TimestampNs = kv.Key.Timestamp,
            Fields = kv.Value
        }).ToList();
    }

    private static Dictionary<string, string> ParseTags(string s) => SeriesKey.DecodeTags(s);

    private sealed record CompactionTask(string Db, string Rp, ShardGroupInfo Shard, int Level, List<FileCandidate> Files);
    private sealed record FileCandidate(string Path, long Length, DateTime LastWriteUtc, int Level, long? MinTimeNs, long? MaxTimeNs);
}

public sealed class CompactionStatsSnapshot
{
    public long TotalRuns { get; set; }
    public long TotalTasks { get; set; }
    public long TotalSegmentsMerged { get; set; }
    public long TotalInputBytes { get; set; }
    public long TotalOutputBytes { get; set; }
    public long TotalDurationMs { get; set; }
    public bool Running { get; set; }
    public int QueuedTasks { get; set; }
    public int BacklogTasks { get; set; }
    public long BacklogBytes { get; set; }
    public DateTimeOffset? LastRunUtc { get; set; }
}
