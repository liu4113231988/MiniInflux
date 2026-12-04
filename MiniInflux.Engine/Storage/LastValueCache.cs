using System.Collections.Concurrent;
using System.Runtime.InteropServices;
using MiniInflux.Net10.Model;

namespace MiniInflux.Net10.Storage;

/// <summary>
/// Per-series last point cache (P1). Keyed by K(db,rp) + SeriesKey. Updated on write path,
/// validated from segment footer after flush, used for last()/current-value queries (&lt;10ms).
/// AOT-friendly: no reflection, ConcurrentDictionary only.
/// </summary>
public sealed class LastValueCache
{
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<SeriesKey, Point>> _store = new(StringComparer.Ordinal);
    private readonly int _maxEntriesPerDbRp;
    private long _updateCounter;

    /// <summary>maxEntriesPerDbRp = 0 disables the cap. Evicted series fall back to scan-and-backfill (correct, slower).</summary>
    public LastValueCache(int maxEntriesPerDbRp = 0)
    {
        _maxEntriesPerDbRp = maxEntriesPerDbRp;
    }

    /// <summary>
    /// Sampled cap enforcement: checking ConcurrentDictionary.Count takes locks, so it runs every
    /// 64th update; arbitrary entries are dropped while over the cap. The worst-case overshoot is
    /// therefore the cap plus one sampling interval.
    /// </summary>
    private void EnforceCapOnSample(ConcurrentDictionary<SeriesKey, Point> inner)
    {
        if (_maxEntriesPerDbRp <= 0) return;
        if ((Interlocked.Increment(ref _updateCounter) & 0x3F) != 0) return;
        while (inner.Count > _maxEntriesPerDbRp)
        {
            using var entries = inner.GetEnumerator();
            if (!entries.MoveNext()) break;
            inner.TryRemove(entries.Current.Key, out _);
        }
    }

    private static string K(string db, string rp) => db + "|" + rp;

    // Cached points may also be visible in the engine buffer. Merges must copy Fields;
    // callers must not mutate a point after passing it to the cache.
    /// <summary>Insert or merge a single point into cache (LWW on same timestamp).</summary>
    public void Update(string db, string rp, Point point)
    {
        var outer = _store.GetOrAdd(K(db, rp), static _ => new ConcurrentDictionary<SeriesKey, Point>());
        Update(outer, SeriesKey.From(point), point);
    }

    private void Update(ConcurrentDictionary<SeriesKey, Point> outer, SeriesKey sk, Point point)
    {
        if (_maxEntriesPerDbRp > 0) EnforceCapOnSample(outer);
        // normalize TagsCanonical for stable identity — Point is init-only, so create normalized copy if missing
        var toStore = point;
        if (point.TagsCanonical == null)
            toStore = new Point { Measurement = point.Measurement, Tags = point.Tags, Fields = point.Fields, TimestampNs = point.TimestampNs, TagsCanonical = sk.TagsCanonical };
        outer.AddOrUpdate(sk, static (_, incoming) => incoming,
            static (_, existing, incoming) => MergeLatest(existing, incoming), toStore);
    }

    private static Point MergeLatest(Point existing, Point incoming)
    {
        if (incoming.TimestampNs > existing.TimestampNs) return incoming;
        if (incoming.TimestampNs < existing.TimestampNs) return existing;

        // Same timestamp: preserve fields not overwritten by the later point, without
        // mutating either input (both may also be visible in the engine's buffer).
        var merged = new Dictionary<string, FieldValue>(existing.Fields, StringComparer.Ordinal);
        foreach (var field in incoming.Fields) merged[field.Key] = field.Value;
        return new Point
        {
            Measurement = existing.Measurement, Tags = existing.Tags, Fields = merged,
            TimestampNs = existing.TimestampNs, TagsCanonical = existing.TagsCanonical
        };
    }

    public void UpdateMany(string db, string rp, IEnumerable<Point> points)
    {
        // Keep the scratch map bounded. A batch with many distinct series gets little
        // benefit from grouping; after the first 64, update the shared cache directly.
        var latest = new Dictionary<SeriesKey, Point>();
        using var iterator = points.GetEnumerator();
        while (iterator.MoveNext())
        {
            var point = iterator.Current;
            var key = SeriesKey.From(point);
            ref var existing = ref CollectionsMarshal.GetValueRefOrAddDefault(latest, key, out var found);
            existing = found ? MergeLatest(existing!, point) : point;
            if (latest.Count == 64) break;
        }
        if (latest.Count == 0) return;

        var outer = _store.GetOrAdd(K(db, rp), static _ => new ConcurrentDictionary<SeriesKey, Point>());
        foreach (var entry in latest) Update(outer, entry.Key, entry.Value);
        while (iterator.MoveNext())
        {
            var point = iterator.Current;
            Update(outer, SeriesKey.From(point), point);
        }
    }

    internal void UpdateDistinctSeries(string databaseRetentionKey, ReadOnlySpan<KeyValuePair<SeriesKey, Point>> points)
    {
        if (points.IsEmpty) return;
        var inner = _store.GetOrAdd(databaseRetentionKey, static _ => new ConcurrentDictionary<SeriesKey, Point>());
        foreach (var (key, point) in points)
            Update(inner, key, point);
    }

    public bool TryGet(string db, string rp, SeriesKey key, out Point point)
    {
        if (_store.TryGetValue(K(db, rp), out var inner) && inner.TryGetValue(key, out point!))
            return true;
        point = default!;
        return false;
    }

    public bool TryGet(string db, string rp, string measurement, string tagsCanonical, out Point point)
        => TryGet(db, rp, new SeriesKey(measurement, tagsCanonical), out point);

    /// <summary>All cached points for measurement filtered by allowedTagsCanonical (null = all).</summary>
    public IReadOnlyList<Point> GetForMeasurement(string db, string rp, string measurement, HashSet<string>? allowedTags = null)
    {
        if (!_store.TryGetValue(K(db, rp), out var inner)) return Array.Empty<Point>();
        var res = new List<Point>();
        foreach (var kv in inner)
        {
            if (!string.Equals(kv.Key.Measurement, measurement, StringComparison.Ordinal)) continue;
            if (allowedTags != null && !allowedTags.Contains(kv.Key.TagsCanonical)) continue;
            res.Add(kv.Value);
        }
        return res;
    }

    public IReadOnlyList<Point> GetAll(string db, string rp, HashSet<string>? allowedTags = null)
    {
        if (!_store.TryGetValue(K(db, rp), out var inner)) return Array.Empty<Point>();
        if (allowedTags == null) return inner.Values.ToList();
        var res = new List<Point>();
        foreach (var kv in inner)
            if (allowedTags.Contains(kv.Key.TagsCanonical))
                res.Add(kv.Value);
        return res;
    }

    /// <summary>Validate after flush: ensure cached Timestamp matches flushed maxTime; missing is backfilled.</summary>
    public void ValidateAfterFlush(string db, string rp, IReadOnlyList<Point> flushedPoints, IReadOnlyDictionary<SeriesKey, long> flushedMaxTimeBySeries)
    {
        var key = K(db, rp);
        if (!_store.TryGetValue(key, out var inner)) return;
        foreach (var kv in flushedMaxTimeBySeries)
        {
            if (inner.TryGetValue(kv.Key, out var cached))
            {
                if (cached.TimestampNs == kv.Value) continue;
                // stale or missing newer? pick newest flushed point for that series
                var newest = flushedPoints.Where(p => SeriesKey.From(p).Equals(kv.Key)).MaxBy(p => p.TimestampNs);
                if (newest != null && newest.TimestampNs == kv.Value)
                    Update(db, rp, newest);
            }
            else
            {
                var newest = flushedPoints.Where(p => SeriesKey.From(p).Equals(kv.Key)).MaxBy(p => p.TimestampNs);
                if (newest != null) Update(db, rp, newest);
            }
        }
    }

    public void RemoveSeries(string db, string rp, SeriesKey key)
    {
        if (_store.TryGetValue(K(db, rp), out var inner)) inner.TryRemove(key, out _);
    }

    public void RemoveSeriesBatch(string db, string measurement, IReadOnlySet<string> tagsSet)
    {
        foreach (var outerKvp in _store)
        {
            if (!outerKvp.Key.StartsWith(db + "|", StringComparison.Ordinal)) continue;
            foreach (var tags in tagsSet)
            {
                outerKvp.Value.TryRemove(new SeriesKey(measurement, tags), out _);
            }
        }
    }

    public void RemoveMeasurement(string db, string measurement)
    {
        foreach (var outerKvp in _store)
        {
            if (!outerKvp.Key.StartsWith(db + "|", StringComparison.Ordinal)) continue;
            var toRemove = outerKvp.Value.Keys.Where(k => string.Equals(k.Measurement, measurement, StringComparison.Ordinal)).ToList();
            foreach (var k in toRemove) outerKvp.Value.TryRemove(k, out _);
        }
    }

    public void ClearDb(string db)
    {
        var prefix = db + "|";
        foreach (var key in _store.Keys.Where(k => k.StartsWith(prefix, StringComparison.Ordinal)).ToList())
            _store.TryRemove(key, out _);
    }

    public void ClearMeasurementFromDbRp(string db, string rp, string measurement)
    {
        if (_store.TryGetValue(K(db, rp), out var inner))
        {
            var toRemove = inner.Keys.Where(k => string.Equals(k.Measurement, measurement, StringComparison.Ordinal)).ToList();
            foreach (var k in toRemove) inner.TryRemove(k, out _);
        }
    }

    // generic predicate-based eviction for DeleteBuffered where we know exact tags but not all fields
    public void EvictWhere(string db, string rp, Func<SeriesKey, Point, bool> predicate)
    {
        if (!_store.TryGetValue(K(db, rp), out var inner)) return;
        foreach (var kv in inner.ToArray())
            if (predicate(kv.Key, kv.Value))
                inner.TryRemove(kv.Key, out _);
    }

    public int Count => _store.Values.Sum(v => v.Count);

    // for diagnostics
    public IReadOnlyDictionary<string, int> CountByDbRp
        => _store.ToDictionary(k => k.Key, v => v.Value.Count, StringComparer.Ordinal);
}
