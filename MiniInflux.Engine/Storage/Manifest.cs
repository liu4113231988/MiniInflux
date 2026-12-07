using MiniInflux.Net10.Model;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging;

namespace MiniInflux.Net10.Storage;

/// <summary>
/// Retention policy metadata.
/// </summary>
public sealed class RetentionPolicyInfo
{
    public string Name { get; set; } = "";
    public long DurationNs { get; set; } // 0 = infinite
    public long ShardDurationNs { get; set; } // 0 = derived from retention duration
    public int Replication { get; set; } = 1;
    public bool IsDefault { get; set; }
    public List<ShardGroupInfo> ShardGroups { get; set; } = [];

    public long DurationMs => DurationNs / 1_000_000;
}

public sealed class ContinuousQueryInfo
{
    public string Name { get; set; } = "";
    public string Database { get; set; } = "";
    public string QueryText { get; set; } = "";
    public long EveryNs { get; set; }
    public long ForNs { get; set; }
    public int RecomputeRecentBuckets { get; set; }
    public long LastCompletedBucketStartNs { get; set; } = long.MinValue;
}

/// <summary>
/// Shard group metadata. Each shard covers a specific time range within a db/rp.
/// </summary>
public sealed class ShardGroupInfo
{
    public int Id { get; set; }
    public long StartTimeNs { get; set; }
    public long EndTimeNs { get; set; }
    public List<string> SegmentFiles { get; set; } = [];
}

/// <summary>
/// Summary of an offline manifest rebuild from segment files.
/// </summary>
public sealed record ManifestRebuildResult(
    int Databases,
    int ShardGroups,
    int SegmentFiles,
    int UnreadableSegments);

/// <summary>
/// Central metadata manifest for the database engine.
/// Tracks databases, retention policies, shard groups, and segment files.
/// Persisted to data/meta/manifest.json.
/// </summary>
public sealed class Manifest
{
    private readonly string _path;
    private readonly object _lock = new();
    // Cache modest sorted catalogs for repeated pages without changing the write-time hash index.
    private const int MaxCachedSeriesLists = 16;
    private const int MaxCachedSeriesPerList = 16_384;
    private sealed class SeriesOrder { public IReadOnlyList<string>? Rows; }
    private readonly Dictionary<HashSet<string>, SeriesOrder> _seriesOrders = new();
    private ManifestData _data = new();
    private bool _dirty;
    private readonly ILogger? _logger;

    public Manifest(string dataPath, ILogger? logger = null)
    {
        var metaDir = Path.Combine(dataPath, "meta");
        Directory.CreateDirectory(metaDir);
        _path = Path.Combine(metaDir, "manifest.json");
        _logger = logger;
        Load();
    }

    internal ManifestData Data => _data;

    #region Database operations

    public void EnsureDatabase(string db)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        lock (_lock)
        {
            EnsureNoCaseInsensitiveAlias(_data.Databases.Keys, db, "database");
            if (!_data.Databases.TryGetValue(db, out _))
            {
                _data.Databases[db] = new DatabaseInfo();
                Save();
            }
        }
    }

    public IReadOnlyList<string> ListDatabases()
    {
        lock (_lock) return _data.Databases.Keys.Order().ToArray();
    }

    public bool HasDatabase(string db)
    {
        lock (_lock) return _data.Databases.ContainsKey(db);
    }

    public void DropDatabase(string db)
    {
        lock (_lock)
        {
            if (_data.Databases.Remove(db))
                _dirty = true;
        }
    }

    #endregion

    #region Retention policy operations

    public RetentionPolicyInfo GetDefaultRp(string db)
    {
        lock (_lock)
        {
            if (_data.Databases.TryGetValue(db, out var dbInfo))
            {
                var def = dbInfo.RetentionPolicies.Values.FirstOrDefault(r => r.IsDefault);
                if (def != null) return def;
                if (dbInfo.RetentionPolicies.Count > 0)
                    return dbInfo.RetentionPolicies.Values.First();
            }
            return new RetentionPolicyInfo { Name = "autogen", DurationNs = 0, Replication = 1, IsDefault = true };
        }
    }

    public RetentionPolicyInfo? GetRp(string db, string rpName)
    {
        lock (_lock)
        {
            if (_data.Databases.TryGetValue(db, out var dbInfo) &&
                dbInfo.RetentionPolicies.TryGetValue(rpName, out var rp))
                return rp;
            return null;
        }
    }

    public void EnsureRp(string db, string rpName)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rpName);
        lock (_lock)
        {
            EnsureDatabase(db);
            var dbInfo = _data.Databases[db];
            EnsureNoCaseInsensitiveAlias(dbInfo.RetentionPolicies.Keys, rpName, "retention policy");
            if (!dbInfo.RetentionPolicies.ContainsKey(rpName))
            {
                var isFirst = dbInfo.RetentionPolicies.Count == 0;
                dbInfo.RetentionPolicies[rpName] = new RetentionPolicyInfo
                {
                    Name = rpName,
                    DurationNs = 0,
                    Replication = 1,
                    IsDefault = isFirst
                };
                Save();
            }
        }
    }

    public void EnsureRpWithDuration(string db, string rpName, long durationNs, long shardDurationNs, int replication, bool isDefault)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rpName);
        lock (_lock)
        {
            EnsureDatabase(db);
            var dbInfo = _data.Databases[db];
            EnsureNoCaseInsensitiveAlias(dbInfo.RetentionPolicies.Keys, rpName, "retention policy");
            if (!dbInfo.RetentionPolicies.ContainsKey(rpName))
            {
                if (isDefault)
                    foreach (var rp in dbInfo.RetentionPolicies.Values) rp.IsDefault = false;
                dbInfo.RetentionPolicies[rpName] = new RetentionPolicyInfo
                {
                    Name = rpName,
                    DurationNs = durationNs,
                    ShardDurationNs = shardDurationNs,
                    Replication = replication,
                    IsDefault = isDefault
                };
                Save();
            }
        }
    }

    public void CreateRetentionPolicy(string db, string rpName, long durationNs, bool isDefault)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rpName);
        lock (_lock)
        {
            EnsureDatabase(db);
            var dbInfo = _data.Databases[db];
            EnsureNoCaseInsensitiveAlias(dbInfo.RetentionPolicies.Keys, rpName, "retention policy");
            if (isDefault)
                foreach (var rp in dbInfo.RetentionPolicies.Values) rp.IsDefault = false;

            dbInfo.RetentionPolicies[rpName] = new RetentionPolicyInfo
            {
                Name = rpName,
                DurationNs = durationNs,
                Replication = 1,
                IsDefault = isDefault
            };
            Save();
        }
    }

    public void AlterRetentionPolicy(string db, string rpName, long? durationNs, bool? isDefault)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rpName);
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return;
            if (!dbInfo.RetentionPolicies.TryGetValue(rpName, out var rp)) return;

            if (durationNs.HasValue) rp.DurationNs = durationNs.Value;
            if (isDefault == true)
            {
                foreach (var r in dbInfo.RetentionPolicies.Values) r.IsDefault = false;
                rp.IsDefault = true;
            }
            Save();
        }
    }

    public void DropRetentionPolicy(string db, string rpName)
    {
        IdentifierValidator.ValidateDatabaseName(db);
        IdentifierValidator.ValidateRetentionPolicyName(rpName);
        lock (_lock)
        {
            if (_data.Databases.TryGetValue(db, out var dbInfo) &&
                dbInfo.RetentionPolicies.Remove(rpName))
                Save();
        }
    }

    public IReadOnlyList<RetentionPolicyInfo> ListRetentionPolicies(string db)
    {
        lock (_lock)
        {
            if (_data.Databases.TryGetValue(db, out var dbInfo))
                return dbInfo.RetentionPolicies.Values.ToList();
            return [];
        }
    }

    public void SaveContinuousQuery(string db, ContinuousQueryInfo query)
    {
        lock (_lock)
        {
            EnsureDatabase(db);
            var dbInfo = _data.Databases[db];
            dbInfo.ContinuousQueries[query.Name] = new ContinuousQueryInfo
            {
                Name = query.Name,
                Database = db,
                QueryText = query.QueryText,
                EveryNs = query.EveryNs,
                ForNs = query.ForNs,
                RecomputeRecentBuckets = query.RecomputeRecentBuckets,
                LastCompletedBucketStartNs = query.LastCompletedBucketStartNs
            };
            Save();
        }
    }

    public bool RemoveContinuousQuery(string db, string name)
    {
        lock (_lock)
        {
            if (_data.Databases.TryGetValue(db, out var dbInfo) && dbInfo.ContinuousQueries.Remove(name))
            {
                Save();
                return true;
            }
            return false;
        }
    }

    public IReadOnlyList<ContinuousQueryInfo> ListContinuousQueries(string? db = null)
    {
        lock (_lock)
        {
            if (!string.IsNullOrWhiteSpace(db))
            {
                if (_data.Databases.TryGetValue(db!, out var dbInfo))
                    return dbInfo.ContinuousQueries.Values
                        .OrderBy(q => q.Name, StringComparer.Ordinal)
                        .ToList();
                return [];
            }

            return _data.Databases
                .OrderBy(kv => kv.Key, StringComparer.Ordinal)
                .SelectMany(kv => kv.Value.ContinuousQueries.Values.OrderBy(q => q.Name, StringComparer.Ordinal))
                .ToList();
        }
    }

    public ContinuousQueryInfo? GetContinuousQuery(string db, string name)
    {
        lock (_lock)
        {
            if (_data.Databases.TryGetValue(db, out var dbInfo) && dbInfo.ContinuousQueries.TryGetValue(name, out var query))
                return query;
            return null;
        }
    }

    public void UpdateContinuousQueryProgress(string db, string name, long lastCompletedBucketStartNs)
    {
        lock (_lock)
        {
            if (_data.Databases.TryGetValue(db, out var dbInfo) && dbInfo.ContinuousQueries.TryGetValue(name, out var query))
            {
                query.LastCompletedBucketStartNs = lastCompletedBucketStartNs;
                Save();
            }
        }
    }

    #endregion

    #region Shard operations

    public void AddShardGroup(string db, string rp, ShardGroupInfo shard)
    {
        lock (_lock)
        {
            EnsureRp(db, rp);
            _data.Databases[db].RetentionPolicies[rp].ShardGroups.Add(shard);
            _data.NextShardId = Math.Max(_data.NextShardId, (long)shard.Id + 1);
            Save();
        }
    }

    public int AllocateShardId(long minimumNextId = 1)
    {
        lock (_lock)
        {
            var nextId = Math.Max(_data.NextShardId, minimumNextId);
            foreach (var database in _data.Databases.Values)
            foreach (var retentionPolicy in database.RetentionPolicies.Values)
            foreach (var shard in retentionPolicy.ShardGroups)
                nextId = Math.Max(nextId, (long)shard.Id + 1);

            if (nextId <= 0 || nextId > int.MaxValue)
                throw new InvalidOperationException("shard id space is exhausted");

            _data.NextShardId = nextId + 1;
            Save();
            return (int)nextId;
        }
    }

    public void RemoveShardGroup(string db, string rp, int shardId)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return;
            if (!dbInfo.RetentionPolicies.TryGetValue(rp, out var rpInfo)) return;
            rpInfo.ShardGroups.RemoveAll(s => s.Id == shardId);
            Save();
        }
    }

    /// <summary>
    /// Get all shards for a db/rp, optionally filtered by time range.
    /// </summary>
    public IReadOnlyList<ShardGroupInfo> GetShards(string db, string rp, long? minTimeNs = null, long? maxTimeNs = null)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            if (!dbInfo.RetentionPolicies.TryGetValue(rp, out var rpInfo)) return [];
            return rpInfo.ShardGroups
                .Where(s => (!minTimeNs.HasValue || s.EndTimeNs > minTimeNs.Value)
                         && (!maxTimeNs.HasValue || s.StartTimeNs <= maxTimeNs.Value))
                .Select(CloneShard)
                .ToList();
        }
    }

    /// <summary>
    /// Get all shards across all RPs for a database.
    /// </summary>
    public IReadOnlyList<(string Rp, ShardGroupInfo Shard)> GetAllShards(string db)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            return dbInfo.RetentionPolicies
                .SelectMany(kv => kv.Value.ShardGroups.Select(s => (kv.Key, CloneShard(s))))
                .ToList();
        }
    }

    private static ShardGroupInfo CloneShard(ShardGroupInfo shard) => new()
    {
        Id = shard.Id,
        StartTimeNs = shard.StartTimeNs,
        EndTimeNs = shard.EndTimeNs,
        SegmentFiles = [.. shard.SegmentFiles]
    };

    public void AddSegmentToShard(string db, string rp, int shardId, string segmentFile)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return;
            if (!dbInfo.RetentionPolicies.TryGetValue(rp, out var rpInfo)) return;
            var shard = rpInfo.ShardGroups.FirstOrDefault(s => s.Id == shardId);
            if (shard == null) return;
            var fileName = Path.GetFileName(segmentFile);
            if (!shard.SegmentFiles.Contains(fileName))
            {
                shard.SegmentFiles.Add(fileName);
                _dirty = true;
            }
        }
    }

    public void RemoveSegmentsFromShard(string db, string rp, int shardId, IEnumerable<string> segmentFiles)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return;
            if (!dbInfo.RetentionPolicies.TryGetValue(rp, out var rpInfo)) return;
            var shard = rpInfo.ShardGroups.FirstOrDefault(s => s.Id == shardId);
            if (shard == null) return;

            var names = new HashSet<string>(segmentFiles.Select(Path.GetFileName).Where(name => !string.IsNullOrWhiteSpace(name))!, StringComparer.OrdinalIgnoreCase);
            shard.SegmentFiles.RemoveAll(file => names.Contains(file));
            _dirty = true;
        }
    }

    /// <summary>
    /// Atomically swaps a shard's segment list. Returns false when the shard no longer exists (for
    /// example a concurrent DROP SHARD), in which case the caller must not delete its inputs.
    /// </summary>
    public bool ReplaceSegmentsInShard(string db, string rp, int shardId, IEnumerable<string> oldSegmentFiles, IEnumerable<string> newSegmentFiles)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return false;
            if (!dbInfo.RetentionPolicies.TryGetValue(rp, out var rpInfo)) return false;
            var shard = rpInfo.ShardGroups.FirstOrDefault(s => s.Id == shardId);
            if (shard == null) return false;

            var removeNames = new HashSet<string>(
                oldSegmentFiles.Select(Path.GetFileName).Where(name => !string.IsNullOrWhiteSpace(name))!,
                StringComparer.OrdinalIgnoreCase);
            shard.SegmentFiles.RemoveAll(file => removeNames.Contains(file));

            foreach (var file in newSegmentFiles.Select(Path.GetFileName).Where(name => !string.IsNullOrWhiteSpace(name)).Select(name => name!))
            {
                if (!shard.SegmentFiles.Contains(file, StringComparer.OrdinalIgnoreCase))
                    shard.SegmentFiles.Add(file);
            }

            Save();
            return true;
        }
    }

    #endregion

    #region Indexes

    /// <summary>
    /// Update series and tag indexes for a batch of points.
    /// </summary>
    public void UpdateIndexes(string db, IEnumerable<(string Measurement, string TagsCanonical, Dictionary<string, string> Tags)> points)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return;
            var changed = false;
            var seenSeries = new HashSet<(string Measurement, string TagsCanonical)>();
            foreach (var (meas, tagsCanon, tags) in points)
            {
                if (!seenSeries.Add((meas, tagsCanon))) continue;

                // Series index
                if (!dbInfo.SeriesIndex.TryGetValue(meas, out var seriesSet))
                { seriesSet = new(StringComparer.Ordinal); dbInfo.SeriesIndex[meas] = seriesSet; }
                if (seriesSet.Add(tagsCanon))
                {
                    changed = true;
                    _seriesOrders.Remove(seriesSet);
                }

                // Tag inverted index
                if (!dbInfo.TagIndex.TryGetValue(meas, out var tagMap))
                { tagMap = new(StringComparer.Ordinal); dbInfo.TagIndex[meas] = tagMap; }
                if (!dbInfo.TagSeriesIndex.TryGetValue(meas, out var tagSeriesMap))
                { tagSeriesMap = new(StringComparer.Ordinal); dbInfo.TagSeriesIndex[meas] = tagSeriesMap; }
                foreach (var (k, v) in tags)
                {
                    if (!tagMap.TryGetValue(k, out var valSet))
                    { valSet = new(StringComparer.Ordinal); tagMap[k] = valSet; }
                    changed |= valSet.Add(v);

                    if (!tagSeriesMap.TryGetValue(k, out var valueMap))
                    { valueMap = new(StringComparer.Ordinal); tagSeriesMap[k] = valueMap; }
                    if (!valueMap.TryGetValue(v, out var tagValueSeries))
                    { tagValueSeries = new(StringComparer.Ordinal); valueMap[v] = tagValueSeries; }
                    changed |= tagValueSeries.Add(tagsCanon);
                }
            }
            // Index mutations are in-memory only; nothing to persist (see DatabaseInfo notes).
        }
    }

    /// <summary>
    /// Get all series keys for a measurement (or all measurements if null).
    /// </summary>
    public IReadOnlyList<string> GetSeries(string db, string? measurement)
    {
        string[] snapshot;
        HashSet<string>? source = null;
        SeriesOrder? cache = null;
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            if (measurement != null)
            {
                if (!dbInfo.SeriesIndex.TryGetValue(measurement, out source)) return [];
                if (source.Count <= MaxCachedSeriesPerList)
                {
                    if (!_seriesOrders.TryGetValue(source, out cache))
                    {
                        if (_seriesOrders.Count >= MaxCachedSeriesLists)
                            _seriesOrders.Remove(_seriesOrders.First().Key);
                        _seriesOrders[source] = cache = new SeriesOrder();
                    }
                    if (cache.Rows != null) return cache.Rows;
                }
                snapshot = source.ToArray();
            }
            else
            {
                snapshot = dbInfo.SeriesIndex.Values.SelectMany(s => s).ToArray();
            }
        }

        if (source == null) return snapshot.Distinct(StringComparer.Ordinal).Order().ToArray();
        Array.Sort(snapshot, StringComparer.CurrentCulture);
        if (cache == null) return snapshot;
        var result = Array.AsReadOnly(snapshot);
        lock (_lock)
            if (_seriesOrders.TryGetValue(source, out var current) && ReferenceEquals(cache, current))
                current.Rows = result;
        return result;
    }

    public int GetTagValueCardinality(string db, string? measurement, string? tagKey)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return 0;
            var values = new HashSet<string>(StringComparer.Ordinal);
            var measurements = measurement != null
                ? (dbInfo.TagIndex.ContainsKey(measurement) ? new[] { measurement } : Array.Empty<string>())
                : dbInfo.TagIndex.Keys.ToArray();
            foreach (var m in measurements)
            {
                if (!dbInfo.TagIndex.TryGetValue(m, out var tagMap)) continue;
                var keys = tagKey != null
                    ? (tagMap.ContainsKey(tagKey) ? new[] { tagKey } : Array.Empty<string>())
                    : tagMap.Keys.ToArray();
                foreach (var key in keys)
                    if (tagMap.TryGetValue(key, out var vals))
                        foreach (var value in vals) values.Add($"{key}={value}");
            }
            return values.Count;
        }
    }

    public IReadOnlyList<string> ListMeasurements(string db)
    {
        string[] snapshot;
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            snapshot = dbInfo.SeriesIndex.Keys.ToArray();
        }
        return snapshot.Order().ToArray();
    }

    /// <summary>
    /// Get tag keys for a measurement (or all measurements if null).
    /// </summary>
    public IReadOnlyList<string> GetTagKeys(string db, string? measurement)
    {
        string[] snapshot;
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            if (measurement != null)
            {
                if (!dbInfo.TagIndex.TryGetValue(measurement, out var tags)) return [];
                snapshot = tags.Keys.ToArray();
            }
            else
            {
                snapshot = dbInfo.TagIndex.Values.SelectMany(tags => tags.Keys).ToArray();
            }
        }

        return snapshot.Distinct(StringComparer.Ordinal).Order().ToArray();
    }

    /// <summary>
    /// Get tag values for a measurement/tagKey (or all measurements if null).
    /// </summary>
    public IReadOnlyList<(string Key, string Value)> GetTagValues(string db, string? measurement, string? tagKey)
    {
        List<(string, string)> snapshot;
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            snapshot = [];
            var measurements = measurement != null
                ? (dbInfo.TagIndex.ContainsKey(measurement) ? new[] { measurement } : Array.Empty<string>())
                : dbInfo.TagIndex.Keys.ToArray();
            foreach (var m in measurements)
            {
                if (!dbInfo.TagIndex.TryGetValue(m, out var tagMap)) continue;
                var keys = tagKey != null
                    ? (tagMap.ContainsKey(tagKey) ? new[] { tagKey } : Array.Empty<string>())
                    : tagMap.Keys.ToArray();
                foreach (var k in keys)
                {
                    if (!tagMap.TryGetValue(k, out var vals)) continue;
                    foreach (var v in vals) snapshot.Add((k, v));
                }
            }
        }

        return snapshot.Distinct().OrderBy(x => x.Item2).ToArray();
    }

    public IReadOnlyList<string> GetSeriesForTagValue(string db, string measurement, string tagKey, string tagValue)
    {
        string[] snapshot;
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            if (!dbInfo.TagSeriesIndex.TryGetValue(measurement, out var tagMap)) return [];
            if (!tagMap.TryGetValue(tagKey, out var valueMap)) return [];
            if (!valueMap.TryGetValue(tagValue, out var series)) return [];
            snapshot = series.ToArray();
        }

        return snapshot.Order().ToArray();
    }

    public IReadOnlyList<string> GetSeriesForTagKey(string db, string measurement, string tagKey)
    {
        string[] snapshot;
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            if (!dbInfo.TagSeriesIndex.TryGetValue(measurement, out var tagMap)) return [];
            if (!tagMap.TryGetValue(tagKey, out var valueMap)) return [];
            snapshot = valueMap.Values.SelectMany(v => v).ToArray();
        }

        return snapshot.Distinct(StringComparer.Ordinal).Order().ToArray();
    }

    public IReadOnlyList<string> GetSeriesForTagRegex(string db, string measurement, string tagKey, string pattern, bool negate)
    {
        (string Value, string[] Series)[] snapshot;
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return [];
            if (!dbInfo.TagSeriesIndex.TryGetValue(measurement, out var tagMap)) return [];
            if (!tagMap.TryGetValue(tagKey, out var valueMap)) return [];
            snapshot = valueMap.Select(kv => (kv.Key, kv.Value.ToArray())).ToArray();
        }

        var regex = new Regex(pattern, RegexOptions.CultureInvariant);
        return snapshot
            .Where(kv => negate ? !regex.IsMatch(kv.Value) : regex.IsMatch(kv.Value))
            .SelectMany(kv => kv.Series)
            .Distinct(StringComparer.Ordinal)
            .Order()
            .ToArray();
    }

    /// <summary>
    /// Remove series/tag index entries for a measurement (on DROP MEASUREMENT).
    /// </summary>
    public void RemoveMeasurementIndex(string db, string measurement)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return;
            if (dbInfo.SeriesIndex.Remove(measurement, out var removed)) _seriesOrders.Remove(removed);
            dbInfo.TagIndex.Remove(measurement);
            dbInfo.TagSeriesIndex.Remove(measurement);
            // Indexes are in-memory only; nothing to persist.
        }
    }

    public void RemoveSeriesIndex(string db, string measurement, IReadOnlySet<string> tagsCanonicalSet)
    {
        lock (_lock)
        {
            if (!_data.Databases.TryGetValue(db, out var dbInfo)) return;
            if (dbInfo.SeriesIndex.TryGetValue(measurement, out var series) &&
                series.RemoveWhere(tagsCanonicalSet.Contains) > 0)
                _seriesOrders.Remove(series);

            // Rebuild tag indexes for the measurement from remaining series keys.
            dbInfo.TagIndex.Remove(measurement);
            dbInfo.TagSeriesIndex.Remove(measurement);
            if (!dbInfo.SeriesIndex.TryGetValue(measurement, out var remaining) || remaining.Count == 0)
            {
                dbInfo.SeriesIndex.Remove(measurement);
                return;
            }

            var tagMap = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
            var tagSeriesMap = new Dictionary<string, Dictionary<string, HashSet<string>>>(StringComparer.Ordinal);
            foreach (var tagsCanonical in remaining)
            {
                foreach (var (key, value) in SeriesKey.DecodeTags(tagsCanonical))
                {
                    if (!tagMap.TryGetValue(key, out var vals))
                    { vals = new(StringComparer.Ordinal); tagMap[key] = vals; }
                    vals.Add(value);

                    if (!tagSeriesMap.TryGetValue(key, out var valueMap))
                    { valueMap = new(StringComparer.Ordinal); tagSeriesMap[key] = valueMap; }
                    if (!valueMap.TryGetValue(value, out var seriesSet))
                    { seriesSet = new(StringComparer.Ordinal); valueMap[value] = seriesSet; }
                    seriesSet.Add(tagsCanonical);
                }
            }
            dbInfo.TagIndex[measurement] = tagMap;
            dbInfo.TagSeriesIndex[measurement] = tagSeriesMap;
        }
    }

    #endregion

    #region Expiry

    /// <summary>
    /// Returns list of expired (db, rp, shardId, shardDir) tuples that should be deleted.
    /// </summary>
    public List<(string Db, string Rp, int ShardId, string ShardDir)> GetExpiredShards(string dataPath, long nowNs)
    {
        var expired = new List<(string, string, int, string)>();
        lock (_lock)
        {
            foreach (var (db, dbInfo) in _data.Databases)
            {
                foreach (var (rpName, rp) in dbInfo.RetentionPolicies)
                {
                    if (rp.DurationNs <= 0) continue;
                    if (!IdentifierValidator.IsValidDatabaseName(db)
                        || !IdentifierValidator.IsValidRetentionPolicyName(rpName))
                        continue;

                    var cutoff = nowNs - rp.DurationNs;
                    foreach (var shard in rp.ShardGroups.Where(s => s.EndTimeNs < cutoff))
                    {
                        var dir = Path.Combine(dataPath, "db", db, rpName, "shards", shard.Id.ToString("D6"));
                        expired.Add((db, rpName, shard.Id, dir));
                    }
                }
            }
        }
        return expired;
    }

    #endregion

    #region Offline rebuild

    /// <summary>
    /// Returns false when the persisted catalog cannot be loaded (missing while data exists, or
    /// both manifest.json and manifest.json.bak are unreadable). Unlike constructing an engine,
    /// this only touches the catalog files, so callers can rebuild before opening anything else.
    /// </summary>
    public static bool CanLoad(string dataPath)
    {
        try
        {
            _ = new Manifest(dataPath);
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    /// <summary>
    /// Verifies a persisted catalog before repack clones the source. Do not create directories,
    /// initialize an empty catalog, or quarantine a damaged primary in the source tree.
    /// </summary>
    internal static void ValidateExistingCatalogReadOnly(string dataPath)
    {
        var meta = Path.Combine(dataPath, "meta");
        var primary = Path.Combine(meta, "manifest.json");
        var backup = primary + ".bak";

        static void RejectLink(string path)
        {
            if (File.GetAttributes(path).HasFlag(FileAttributes.ReparsePoint))
                throw new ArgumentException($"junctions and symbolic links are not supported: {path}");
        }

        static string? ReadError(string path)
        {
            try
            {
                RejectLink(path);
                _ = ReadManifest(path);
                return null;
            }
            catch (Exception ex) when (ex is IOException or InvalidDataException or UnauthorizedAccessException or JsonException)
            {
                return ex is FileNotFoundException or DirectoryNotFoundException ? "not found" : ex.Message;
            }
        }

        try { RejectLink(meta); }
        catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
        {
            throw new InvalidDataException(
                $"MiniInflux metadata directory not found: '{meta}'. Set --data to the server's actual data directory (the parent of meta and db).", ex);
        }

        var primaryError = ReadError(primary);
        if (primaryError == null) return;

        var backupError = ReadError(backup);
        if (backupError == null) return;

        throw new InvalidDataException(
            $"no readable MiniInflux manifest for --data '{dataPath}'. '{primary}': {primaryError}; '{backup}': {backupError}. Verify the server's data directory and file permissions.");
    }

    /// <summary>
    /// Rebuilds manifest.json from the segment files on disk. Used by <c>miniinfluxctl repair</c>
    /// when both manifest.json and its backup are unusable, so the engine cannot even construct.
    /// Retention durations, shard durations and continuous queries are not derivable from segments
    /// and are reset (duration 0 = infinite); operators must recreate them explicitly.
    /// </summary>
    public static ManifestRebuildResult RebuildFromSegments(string dataPath)
    {
        var metaDir = Path.Combine(dataPath, "meta");
        Directory.CreateDirectory(metaDir);
        var manifestPath = Path.Combine(metaDir, "manifest.json");

        var data = new ManifestData();
        var shardGroups = 0;
        var segmentFiles = 0;
        var unreadableSegments = 0;
        var maxShardId = 0;

        foreach (var dbDir in EnumerateSortedDirectories(Path.Combine(dataPath, "db")))
        {
            var dbName = Path.GetFileName(dbDir);
            if (!IdentifierValidator.IsValidDatabaseName(dbName)) continue;
            if (data.Databases.Keys.Any(existing => string.Equals(existing, dbName, StringComparison.OrdinalIgnoreCase))) continue;

            var dbInfo = new DatabaseInfo();
            foreach (var rpDir in EnumerateSortedDirectories(dbDir))
            {
                var rpName = Path.GetFileName(rpDir);
                if (!IdentifierValidator.IsValidRetentionPolicyName(rpName)) continue;
                if (dbInfo.RetentionPolicies.Keys.Any(existing => string.Equals(existing, rpName, StringComparison.OrdinalIgnoreCase))) continue;

                var rp = new RetentionPolicyInfo { Name = rpName };
                foreach (var shardDir in EnumerateSortedDirectories(Path.Combine(rpDir, "shards")))
                {
                    if (!int.TryParse(Path.GetFileName(shardDir), out var shardId) || shardId <= 0) continue;

                    var readableSegments = new List<string>();
                    var minTime = long.MaxValue;
                    var maxTime = long.MinValue;
                    foreach (var segPath in Directory.GetFiles(shardDir, "*.seg").Order(StringComparer.Ordinal))
                    {
                        List<SegmentColumnMeta> metas;
                        try
                        {
                            metas = SegmentReader.ReadMetadata(segPath);
                        }
                        catch (Exception ex) when (ex is InvalidDataException or IOException)
                        {
                            unreadableSegments++;
                            continue;
                        }

                        readableSegments.Add(Path.GetFileName(segPath));
                        segmentFiles++;
                        foreach (var meta in metas)
                        {
                            minTime = Math.Min(minTime, meta.MinTime);
                            maxTime = Math.Max(maxTime, meta.MaxTime);
                        }
                    }

                    // Skip shards whose every segment is unreadable: a guessed range would route
                    // future writes into a directory whose data cannot be served.
                    if (readableSegments.Count == 0) continue;

                    rp.ShardGroups.Add(new ShardGroupInfo
                    {
                        Id = shardId,
                        StartTimeNs = minTime == long.MaxValue ? 0 : minTime,
                        EndTimeNs = maxTime == long.MinValue ? 1 : (maxTime == long.MaxValue ? long.MaxValue : maxTime + 1),
                        SegmentFiles = readableSegments
                    });
                    shardGroups++;
                    if (shardId > maxShardId) maxShardId = shardId;
                }

                dbInfo.RetentionPolicies[rpName] = rp;
            }

            // Every database needs at least one RP; without a directory to infer from, fall back
            // to the InfluxDB default so the database stays usable after the rebuild.
            if (dbInfo.RetentionPolicies.Count == 0)
                dbInfo.RetentionPolicies["autogen"] = new RetentionPolicyInfo { Name = "autogen" };

            var defaultRp = dbInfo.RetentionPolicies.TryGetValue("autogen", out var autogen)
                ? autogen
                : dbInfo.RetentionPolicies.Values.OrderBy(r => r.Name, StringComparer.Ordinal).First();
            defaultRp.IsDefault = true;

            data.Databases[dbName] = dbInfo;
        }

        data.NextShardId = maxShardId + 1L;

        // Keep the damaged catalog for diagnosis instead of overwriting it in place.
        if (File.Exists(manifestPath))
        {
            try { File.Move(manifestPath, manifestPath + $".corrupt-{DateTime.UtcNow:yyyyMMddHHmmssfff}"); }
            catch (IOException) { }
        }

        WriteManifestFile(manifestPath, data);
        return new ManifestRebuildResult(data.Databases.Count, shardGroups, segmentFiles, unreadableSegments);
    }

    private static IEnumerable<string> EnumerateSortedDirectories(string path) =>
        Directory.Exists(path) ? Directory.GetDirectories(path).Order(StringComparer.Ordinal).ToArray() : [];

    #endregion

    #region Persistence

    private void Load()
    {
        var backupPath = _path + ".bak";

        if (!File.Exists(_path))
        {
            // A missing primary is normal only for a brand-new data directory. If a backup exists,
            // recover it instead of starting with a fresh catalog and hiding all existing segments.
            if (File.Exists(backupPath))
            {
                try
                {
                    _data = ReadManifest(backupPath);
                    _dirty = true;
                    return;
                }
                catch (Exception backupError)
                {
                    throw new InvalidDataException(
                        $"manifest.json is missing and manifest.json.bak is unreadable; refusing to start with a fresh catalog: {backupError.Message}",
                        backupError);
                }
            }

            var dataRoot = Path.GetDirectoryName(Path.GetDirectoryName(_path)!)!;
            if (HasPersistedData(dataRoot))
            {
                throw new InvalidDataException(
                    "manifest.json is missing and no manifest.json.bak exists, but data files are present; refusing to start with a fresh catalog");
            }
            return;
        }

        Exception? primaryError;
        try
        {
            _data = ReadManifest(_path);
            return;
        }
        catch (Exception ex)
        {
            primaryError = ex;
        }

        // A torn/empty manifest used to silently reset the catalog, making every segment on disk
        // unreachable. Try the last good copy before failing startup; never start fresh over data.
        if (File.Exists(backupPath))
        {
            try
            {
                _data = ReadManifest(backupPath);
            }
            catch (Exception backupError)
            {
                throw new InvalidDataException(
                    $"manifest.json and manifest.json.bak are both unreadable; refusing to start with a fresh catalog. Primary: {primaryError.Message}; backup: {backupError.Message}",
                    primaryError);
            }

            // Preserve the damaged catalog for diagnosis before the next save heals the primary.
            try { File.Move(_path, _path + $".corrupt-{DateTime.UtcNow:yyyyMMddHHmmssfff}"); }
            catch (Exception ex) { _logger?.LogWarning(ex, "failed to preserve corrupt manifest file"); }
            _dirty = true; // heal the primary path on the next save
            return;
        }

        throw new InvalidDataException(
            $"manifest.json is unreadable and no manifest.json.bak exists; refusing to start with a fresh catalog: {primaryError.Message}",
            primaryError);
    }

    private static bool HasPersistedData(string dataRoot)
    {
        try
        {
            var dbRoot = Path.Combine(dataRoot, "db");
            if (Directory.Exists(dbRoot)
                && Directory.EnumerateFiles(dbRoot, "*", SearchOption.AllDirectories).Any())
                return true;

            var walRoot = Path.Combine(dataRoot, "wal");
            return Directory.Exists(walRoot)
                && Directory.EnumerateFiles(walRoot, "*.wal").Any(path => new FileInfo(path).Length > 0);
        }
        catch
        {
            // If the check itself fails, fail closed rather than silently starting fresh.
            return true;
        }
    }

    private static ManifestData ReadManifest(string path)
    {
        using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        var data = JsonSerializer.Deserialize(stream, ManifestJsonContext.Default.ManifestData);
        if (data == null || data.Databases == null)
            throw new InvalidDataException("manifest is empty or missing its database catalog");

        var databaseNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (databaseName, database) in data.Databases)
        {
            if (!IdentifierValidator.IsValidDatabaseName(databaseName))
                throw new InvalidDataException($"manifest contains invalid database name: {databaseName}");
            if (!databaseNames.Add(databaseName))
                throw new InvalidDataException($"manifest contains database names that alias on case-insensitive file systems: {databaseName}");

            if (database?.RetentionPolicies == null)
                throw new InvalidDataException($"manifest is missing retention policy metadata for database: {databaseName}");
            var retentionPolicyNames = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var retentionPolicyName in database.RetentionPolicies.Keys)
            {
                if (!IdentifierValidator.IsValidRetentionPolicyName(retentionPolicyName))
                    throw new InvalidDataException($"manifest contains invalid retention policy name: {retentionPolicyName}");
                if (!retentionPolicyNames.Add(retentionPolicyName))
                    throw new InvalidDataException(
                        $"manifest contains retention policy names that alias on case-insensitive file systems in database {databaseName}: {retentionPolicyName}");
            }
        }

        return data;
    }

    private static void EnsureNoCaseInsensitiveAlias(IEnumerable<string> existingNames, string candidate, string kind)
    {
        var alias = existingNames.FirstOrDefault(name =>
            !string.Equals(name, candidate, StringComparison.Ordinal)
            && string.Equals(name, candidate, StringComparison.OrdinalIgnoreCase));
        if (alias != null)
            throw new InvalidOperationException(
                $"{kind} name '{candidate}' aliases existing {kind} name '{alias}' on case-insensitive file systems");
    }

    public void Save()
    {
        WriteManifestFile(_path, _data);
        _dirty = false;
    }

    private static void WriteManifestFile(string manifestPath, ManifestData data)
    {
        var tmp = manifestPath + ".tmp";
        using (var stream = new FileStream(tmp, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            JsonSerializer.Serialize(stream, data, ManifestJsonContext.Default.ManifestData);
            stream.Flush(true);
        }
        File.Move(tmp, manifestPath, overwrite: true);

        // Keep one known-good copy for the next startup. Write it atomically so a crash during
        // the copy cannot replace the last good backup with a torn file.
        try
        {
            var backupTmp = manifestPath + ".bak.tmp";
            using (var source = new FileStream(manifestPath, FileMode.Open, FileAccess.Read, FileShare.Read))
            using (var backup = new FileStream(backupTmp, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                source.CopyTo(backup);
                backup.Flush(true);
            }
            File.Move(backupTmp, manifestPath + ".bak", overwrite: true);
        }
        catch { /* best effort: the primary manifest is already durable */ }
    }

    public void SaveIfDirty()
    {
        lock (_lock)
        {
            if (_dirty) Save();
        }
    }

    #endregion
}

public sealed class DatabaseInfo
{
    public Dictionary<string, RetentionPolicyInfo> RetentionPolicies { get; set; } = new(StringComparer.Ordinal);
    public Dictionary<string, ContinuousQueryInfo> ContinuousQueries { get; set; } = new(StringComparer.Ordinal);

    // ponytail: the series/tag indexes are in-memory only. Recovery rebuilds them from segment
    // metadata anyway (TsdbEngine.Recover phase 2), so persisting them used to make every Save()
    // O(all series of all databases) — the dominant write amplification on high-cardinality
    // workloads — while the data itself was redundant on load.
    [JsonIgnore]
    public Dictionary<string, HashSet<string>> SeriesIndex { get; set; } = new(StringComparer.Ordinal);
    [JsonIgnore]
    public Dictionary<string, Dictionary<string, HashSet<string>>> TagIndex { get; set; } = new(StringComparer.Ordinal);
    [JsonIgnore]
    public Dictionary<string, Dictionary<string, Dictionary<string, HashSet<string>>>> TagSeriesIndex { get; set; } = new(StringComparer.Ordinal);
}

public sealed class ManifestData
{
    public Dictionary<string, DatabaseInfo> Databases { get; set; } = new(StringComparer.Ordinal);
    public long NextShardId { get; set; } = 1;
}

[JsonSerializable(typeof(ManifestData))]
[JsonSerializable(typeof(DatabaseInfo))]
[JsonSerializable(typeof(RetentionPolicyInfo))]
[JsonSerializable(typeof(ContinuousQueryInfo))]
[JsonSerializable(typeof(ShardGroupInfo))]
[JsonSerializable(typeof(List<ContinuousQueryInfo>))]
[JsonSerializable(typeof(List<ShardGroupInfo>))]
[JsonSerializable(typeof(Dictionary<string, DatabaseInfo>))]
[JsonSerializable(typeof(Dictionary<string, RetentionPolicyInfo>))]
[JsonSerializable(typeof(Dictionary<string, ContinuousQueryInfo>))]
[JsonSerializable(typeof(Dictionary<string, HashSet<string>>))]
[JsonSerializable(typeof(Dictionary<string, Dictionary<string, HashSet<string>>>))]
[JsonSerializable(typeof(Dictionary<string, Dictionary<string, Dictionary<string, HashSet<string>>>>))]
[JsonSerializable(typeof(HashSet<string>))]
public partial class ManifestJsonContext : JsonSerializerContext { }
