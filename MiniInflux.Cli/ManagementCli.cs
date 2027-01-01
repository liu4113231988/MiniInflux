using System.Text;
using System.Text.Json;
using MiniInflux.Net10;
using MiniInflux.Cli;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

public static class ManagementCli
{
    public static int? TryRun(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        if (args.Length == 0)
            return null;

        var command = args[0].Trim().ToLowerInvariant();
        var commandArgs = args.Skip(1).ToArray();
        if (!ValidateOptions(commandArgs, out var optionError))
        {
            error.WriteLine(optionError);
            return 2;
        }

        if (command != "import" && HasFlag(commandArgs, "--quiet"))
            return WriteError(error, "--quiet is only supported by import");

        if (command != "repack" && HasFlag(commandArgs, "--reencode"))
            return WriteError(error, "--reencode is only supported by repack");
        if (command != "repack" && HasFlag(commandArgs, "--high-compression"))
            return WriteError(error, "--high-compression is only supported by repack");

        if (command != "repack" && TryGetOption(commandArgs, "--query-block-points", out _))
            return WriteError(error, "--query-block-points is only supported by repack");

        return command switch
        {
            "benchmark" => RunBenchmark(commandArgs, options, output, error),
            "inspect" => RunInspect(commandArgs, options, output, error),
            "validate" => RunValidate(commandArgs, options, output, error),
            "repair" => RunRepair(commandArgs, options, output, error),
            "compact" => RunCompact(commandArgs, options, output, error),
            "repack" => RunRepack(commandArgs, options, output, error),
            "backup" => RunBackup(commandArgs, options, output, error),
            "restore" => RunRestore(commandArgs, options, output, error),
            "import" => RunImport(commandArgs, options, output, error),
            "help" or "--help" or "-h" => ShowHelp(output),
            _ => null
        };
    }

    private static readonly HashSet<string> KnownOptions = new(StringComparer.OrdinalIgnoreCase)
    {
        "--data", "--format", "--path", "--points", "--concurrency", "--dry-run",
        "--db", "--measurement", "--help", "-h", "--influx-inspect", "--output", "--rp", "--target-mib",
        "--reencode", "--high-compression", "--query-block-points", "--quiet",
        // Global storage/WAL overrides parsed by CommandLineOptions.
        "--flush-threshold", "--wal-fsync", "--wal-fsync-interval-ms", "--wal-sync-on-write", "--wal-max-file-bytes",
        "--storage-max-series-per-database", "--storage-max-fields-per-measurement",
        "--storage-max-buffer-points", "--storage-max-buffer-bytes", "--storage-compaction-block-points"
    };

    private static readonly HashSet<string> FlagOptions = new(StringComparer.OrdinalIgnoreCase)
    {
        "--dry-run", "--help", "-h", "--reencode", "--high-compression", "--quiet"
    };

    /// <summary>
    /// Notice describing the cost of a dry run. It is emitted on stdout (not stderr) so that
    /// stderr stays reserved for failures and stdout can be piped into a parser; in JSON mode it
    /// travels in the <c>DryRunNotice</c> field so the document stays valid JSON.
    /// </summary>
    private const string DryRunCostNotice =
        "data directory was copied to a temporary directory; this needs free space equal to the data directory size and may take a while";

    /// <summary>
    /// Rejects misspelled options instead of silently ignoring them (a typo used to fall back to
    /// the default data directory) and reports options missing their value.
    /// </summary>
    private static bool ValidateOptions(string[] args, out string error)
    {
        for (var i = 0; i < args.Length; i++)
        {
            var arg = args[i];
            if (!arg.StartsWith("--", StringComparison.Ordinal) && !string.Equals(arg, "-h", StringComparison.Ordinal))
                continue;

            if (!KnownOptions.Contains(arg))
            {
                error = $"unknown option: {arg}";
                return false;
            }

            if (FlagOptions.Contains(arg))
                continue;

            if (i + 1 >= args.Length || string.IsNullOrWhiteSpace(args[i + 1]) || args[i + 1].StartsWith("--", StringComparison.Ordinal))
            {
                error = $"missing value for {arg}";
                return false;
            }
            i++;
        }

        error = string.Empty;
        return true;
    }

    private static int RunBenchmark(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        if (!TryParseBenchmarkOptions(args, out var benchmarkOptions, out var optionError))
        {
            error.WriteLine(optionError);
            return 2;
        }

        var dataPath = ResolveDataPath(args, options);
        var benchmarkRoot = Path.Combine(dataPath, "benchmarks", DateTimeOffset.UtcNow.ToUnixTimeMilliseconds().ToString());
        var benchmarkFormat = ParseBenchmarkFormat(args);
        var benchmark = BenchmarkRunner.Run(benchmarkRoot, benchmarkOptions);
        output.WriteLine(benchmarkFormat switch
        {
            "json" => BenchmarkRunner.FormatJson(benchmark),
            "prometheus" => BenchmarkRunner.FormatPrometheus(benchmark),
            _ => BenchmarkRunner.FormatText(benchmark)
        });
        return 0;
    }

    private static int RunInspect(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        if (args.Length == 0)
        {
            error.WriteLine("missing inspect target: expected 'segment', 'wal', 'manifest', 'schema', 'tombstone', or 'storage'");
            return 1;
        }

        return args[0].Trim().ToLowerInvariant() switch
        {
            "storage" => RunInspectStorage(args.Skip(1).ToArray(), options, output, error),
            "segment" => RunInspectSegment(args.Skip(1).ToArray(), output, error),
            "wal" => RunInspectWal(args.Skip(1).ToArray(), options, output, error),
            "manifest" => RunInspectManifest(args.Skip(1).ToArray(), options, output, error),
            "schema" => RunInspectSchema(args.Skip(1).ToArray(), options, output, error),
            "tombstone" => RunInspectTombstone(args.Skip(1).ToArray(), options, output, error),
            _ => WriteError(error, $"unsupported inspect target: {args[0]}")
        };
    }

    private static int RunInspectStorage(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var format = ParseBenchmarkFormat(args);
        if (HasFlag(args, "--help") || HasFlag(args, "-h"))
        {
            output.WriteLine("Usage: miniinfluxctl inspect storage [--data PATH] [--format text|json]");
            return 0;
        }
        // Do not silently ignore options which would imply a filtered or mutating operation.
        for (var i = 0; i < args.Length; i += 2)
            if (!(args[i].Equals("--data", StringComparison.OrdinalIgnoreCase) ||
                args[i].Equals("--format", StringComparison.OrdinalIgnoreCase)))
                return WriteError(error, $"unsupported inspect storage option: {args[i]}");
        if (format is not ("text" or "json"))
            return WriteError(error, $"unsupported inspect storage output format: {format}");
        try
        {
            var result = StorageFootprintAnalyzer.Analyze(ResolveDataPath(args, options));
            if (format == "json")
                output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliStorageFootprintResult));
            else
                StorageFootprintAnalyzer.WriteText(result, output);
            return result.UnregisteredSegmentFiles == 0 ? 0 : 2;
        }
        catch (Exception ex) when (ex is IOException or ArgumentException or InvalidDataException or
            UnauthorizedAccessException or JsonException or OverflowException)
        {
            return WriteError(error, $"storage inspection failed: {ex.Message}");
        }
    }

    private static int RunInspectSegment(string[] args, TextWriter output, TextWriter error)
    {
        if (!TryGetOption(args, "--path", out var segmentPath))
        {
            error.WriteLine("missing required option --path for inspect segment");
            return 1;
        }

        if (!File.Exists(segmentPath))
        {
            error.WriteLine($"segment file does not exist: {segmentPath}");
            return 1;
        }

        var metadata = SegmentReader.ReadMetadata(segmentPath);
        var fileInfo = new FileInfo(segmentPath);
        var measurements = metadata.Select(m => m.Measurement).Distinct(StringComparer.Ordinal).Order().ToArray();
        var minTime = metadata.Count == 0 ? 0 : metadata.Min(m => m.MinTime);
        var maxTime = metadata.Count == 0 ? 0 : metadata.Max(m => m.MaxTime);
        var totalPoints = metadata.Sum(m => (long)m.PointCount);
        var format = ParseTextOrJsonFormat(args);

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliInspectSegmentResult
            {
                Path = Path.GetFullPath(segmentPath),
                FileBytes = fileInfo.Length,
                Columns = metadata.Count,
                Measurements = measurements.ToList(),
                MinTimeNs = minTime,
                MaxTimeNs = maxTime,
                TotalPoints = totalPoints,
                ColumnEntries = metadata
                    .OrderBy(m => m.Measurement, StringComparer.Ordinal)
                    .ThenBy(m => m.TagsCanonical, StringComparer.Ordinal)
                    .ThenBy(m => m.Field, StringComparer.Ordinal)
                    .Select(entry => new CliSegmentColumnSummary
                    {
                        Measurement = entry.Measurement,
                        Tags = entry.TagsCanonical,
                        Field = entry.Field,
                        Kind = entry.Kind.ToString(),
                        Points = entry.PointCount,
                        MinTimeNs = entry.MinTime,
                        MaxTimeNs = entry.MaxTime,
                        Stats = entry.Stats == null
                            ? null
                            : new CliNumericStatsSummary
                            {
                                Min = entry.Stats.Min,
                                Max = entry.Stats.Max,
                                Sum = entry.Stats.Sum,
                                Count = entry.Stats.Count
                            }
                    })
                    .ToList()
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliInspectSegmentResult));
            return 0;
        }

        output.WriteLine($"path={Path.GetFullPath(segmentPath)}");
        output.WriteLine($"file_bytes={fileInfo.Length}");
        output.WriteLine($"columns={metadata.Count}");
        output.WriteLine($"measurements={string.Join(",", measurements)}");
        output.WriteLine($"min_time_ns={minTime}");
        output.WriteLine($"max_time_ns={maxTime}");
        output.WriteLine($"total_points={totalPoints}");

        foreach (var entry in metadata
            .OrderBy(m => m.Measurement, StringComparer.Ordinal)
            .ThenBy(m => m.TagsCanonical, StringComparer.Ordinal)
            .ThenBy(m => m.Field, StringComparer.Ordinal))
        {
            var stats = entry.Stats == null
                ? "stats=none"
                : $"stats=min:{entry.Stats.Min},max:{entry.Stats.Max},sum:{entry.Stats.Sum},count:{entry.Stats.Count}";
            output.WriteLine($"column measurement={entry.Measurement} tags={entry.TagsCanonical} field={entry.Field} kind={entry.Kind} points={entry.PointCount} min_time_ns={entry.MinTime} max_time_ns={entry.MaxTime} {stats}");
        }

        return 0;
    }

    private static int RunInspectWal(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var walPath = TryGetOption(args, "--path", out var explicitPath)
            ? explicitPath
            : Path.Combine(ResolveDataPath(args, options), "wal");

        if (!Directory.Exists(walPath))
        {
            error.WriteLine($"wal directory does not exist: {walPath}");
            return 1;
        }

        using var wal = new WalManager(walPath, fsync: false, fsyncIntervalMs: 0);
        var records = wal.ReplayWithPositions();
        var files = Directory.GetFiles(walPath, "*.wal")
            .Select(path => new FileInfo(path))
            .OrderBy(info => info.Name, StringComparer.OrdinalIgnoreCase)
            .ToList();
        var format = ParseTextOrJsonFormat(args);

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliInspectWalResult
            {
                Path = Path.GetFullPath(walPath),
                Checkpoint = $"{wal.CheckpointPosition.FileId}:{wal.CheckpointPosition.Offset}",
                CurrentPosition = $"{wal.CurrentPosition.FileId}:{wal.CurrentPosition.Offset}",
                WalFiles = files.Count,
                ReplayRecords = records.Count,
                Files = files.Select(file => new CliWalFileSummary
                {
                    Name = file.Name,
                    Bytes = file.Length
                }).ToList()
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliInspectWalResult));
            return 0;
        }

        output.WriteLine($"path={Path.GetFullPath(walPath)}");
        output.WriteLine($"checkpoint={wal.CheckpointPosition.FileId}:{wal.CheckpointPosition.Offset}");
        output.WriteLine($"current_position={wal.CurrentPosition.FileId}:{wal.CurrentPosition.Offset}");
        output.WriteLine($"wal_files={files.Count}");
        output.WriteLine($"replay_records={records.Count}");

        foreach (var file in files)
            output.WriteLine($"file name={file.Name} bytes={file.Length}");

        return 0;
    }

    private static int RunInspectManifest(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var dataPath = ResolveDataPath(args, options);
        var manifestPath = Path.Combine(dataPath, "meta", "manifest.json");
        if (!File.Exists(manifestPath))
            return WriteError(error, $"manifest file does not exist: {manifestPath}");

        if (!TryReadManifestData(manifestPath, out var manifestData, out var manifestError))
            return WriteError(error, $"manifest is invalid: {manifestError}");

        var databases = manifestData!.Databases.OrderBy(kv => kv.Key, StringComparer.Ordinal).ToList();
        // Series/tag indexes are no longer persisted inside manifest.json (recovery rebuilds them
        // from segment metadata), so the report reconstructs them from the segments on disk.
        RebuildIndexesFromSegments(dataPath, manifestData);
        var rpCount = databases.Sum(kv => kv.Value.RetentionPolicies.Count);
        var shardCount = databases.Sum(kv => kv.Value.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Count));
        var segmentCount = databases.Sum(kv => kv.Value.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Sum(shard => shard.SegmentFiles.Count)));
        var measurementCount = databases.Sum(kv => kv.Value.SeriesIndex.Count);
        var seriesCount = databases.Sum(kv => kv.Value.SeriesIndex.Values.Sum(series => series.Count));
        var cqCount = databases.Sum(kv => kv.Value.ContinuousQueries.Count);
        var format = ParseTextOrJsonFormat(args);

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliInspectManifestResult
            {
                Path = Path.GetFullPath(manifestPath),
                Databases = databases.Count,
                RetentionPolicies = rpCount,
                ShardGroups = shardCount,
                SegmentFiles = segmentCount,
                Measurements = measurementCount,
                Series = seriesCount,
                ContinuousQueries = cqCount,
                DatabaseEntries = databases.Select(kv =>
                {
                    var dbName = kv.Key;
                    var dbInfo = kv.Value;
                    return new CliManifestDatabaseSummary
                    {
                        Name = dbName,
                        RetentionPolicies = dbInfo.RetentionPolicies.Count,
                        ShardGroups = dbInfo.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Count),
                        SegmentFiles = dbInfo.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Sum(shard => shard.SegmentFiles.Count)),
                        Measurements = dbInfo.SeriesIndex.Count,
                        Series = dbInfo.SeriesIndex.Values.Sum(series => series.Count),
                        ContinuousQueries = dbInfo.ContinuousQueries.Count,
                        RetentionPolicyEntries = dbInfo.RetentionPolicies.Values
                            .OrderBy(rp => rp.Name, StringComparer.Ordinal)
                            .Select(rp => new CliManifestRetentionPolicySummary
                            {
                                Database = dbName,
                                Name = rp.Name,
                                DurationNs = rp.DurationNs,
                                Replication = rp.Replication,
                                IsDefault = rp.IsDefault,
                                ShardGroups = rp.ShardGroups.Count,
                                ShardEntries = rp.ShardGroups
                                    .OrderBy(shard => shard.Id)
                                    .Select(shard => new CliManifestShardSummary
                                    {
                                        Database = dbName,
                                        RetentionPolicy = rp.Name,
                                        Id = shard.Id,
                                        StartTimeNs = shard.StartTimeNs,
                                        EndTimeNs = shard.EndTimeNs,
                                        Segments = shard.SegmentFiles.Count,
                                        Files = shard.SegmentFiles.OrderBy(name => name, StringComparer.OrdinalIgnoreCase).ToList()
                                    })
                                    .ToList()
                            })
                            .ToList(),
                        MeasurementEntries = dbInfo.SeriesIndex
                            .OrderBy(measurement => measurement.Key, StringComparer.Ordinal)
                            .Select(measurement => new CliManifestMeasurementSummary
                            {
                                Database = dbName,
                                Name = measurement.Key,
                                Series = measurement.Value.Count,
                                TagKeys = dbInfo.TagIndex.TryGetValue(measurement.Key, out var tagMap)
                                    ? tagMap.Keys.OrderBy(key => key, StringComparer.Ordinal).ToList()
                                    : []
                            })
                            .ToList(),
                        ContinuousQueryEntries = dbInfo.ContinuousQueries.Values
                            .OrderBy(query => query.Name, StringComparer.Ordinal)
                            .Select(cq => new CliManifestContinuousQuerySummary
                            {
                                Database = dbName,
                                Name = cq.Name,
                                EveryNs = cq.EveryNs,
                                ForNs = cq.ForNs,
                                RecomputeRecentBuckets = cq.RecomputeRecentBuckets,
                                LastCompletedBucketStartNs = cq.LastCompletedBucketStartNs
                            })
                            .ToList()
                    };
                }).ToList()
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliInspectManifestResult));
            return 0;
        }

        output.WriteLine($"path={Path.GetFullPath(manifestPath)}");
        output.WriteLine($"databases={databases.Count}");
        output.WriteLine($"retention_policies={rpCount}");
        output.WriteLine($"shard_groups={shardCount}");
        output.WriteLine($"segment_files={segmentCount}");
        output.WriteLine($"measurements={measurementCount}");
        output.WriteLine($"series={seriesCount}");
        output.WriteLine($"continuous_queries={cqCount}");

        foreach (var (dbName, dbInfo) in databases)
        {
            var dbShardCount = dbInfo.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Count);
            var dbSegmentCount = dbInfo.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Sum(shard => shard.SegmentFiles.Count));
            var dbSeriesCount = dbInfo.SeriesIndex.Values.Sum(series => series.Count);
            output.WriteLine(
                $"database name={dbName} retention_policies={dbInfo.RetentionPolicies.Count} shard_groups={dbShardCount} segment_files={dbSegmentCount} measurements={dbInfo.SeriesIndex.Count} series={dbSeriesCount} continuous_queries={dbInfo.ContinuousQueries.Count}");

            foreach (var rp in dbInfo.RetentionPolicies.Values.OrderBy(rp => rp.Name, StringComparer.Ordinal))
            {
                output.WriteLine(
                    $"retention_policy db={dbName} name={rp.Name} duration_ns={rp.DurationNs} replication={rp.Replication} default={rp.IsDefault.ToString().ToLowerInvariant()} shard_groups={rp.ShardGroups.Count}");

                foreach (var shard in rp.ShardGroups.OrderBy(shard => shard.Id))
                {
                    output.WriteLine(
                        $"shard db={dbName} rp={rp.Name} id={shard.Id} start_time_ns={shard.StartTimeNs} end_time_ns={shard.EndTimeNs} segments={shard.SegmentFiles.Count} files={string.Join(",", shard.SegmentFiles.OrderBy(name => name, StringComparer.OrdinalIgnoreCase))}");
                }
            }

            foreach (var measurement in dbInfo.SeriesIndex.OrderBy(kv => kv.Key, StringComparer.Ordinal))
            {
                var tagKeys = dbInfo.TagIndex.TryGetValue(measurement.Key, out var tagMap)
                    ? string.Join(",", tagMap.Keys.OrderBy(key => key, StringComparer.Ordinal))
                    : string.Empty;
                output.WriteLine(
                    $"measurement db={dbName} name={measurement.Key} series={measurement.Value.Count} tag_keys={tagKeys}");
            }

            foreach (var cq in dbInfo.ContinuousQueries.Values.OrderBy(q => q.Name, StringComparer.Ordinal))
            {
                output.WriteLine(
                    $"continuous_query db={dbName} name={cq.Name} every_ns={cq.EveryNs} for_ns={cq.ForNs} recompute_recent_buckets={cq.RecomputeRecentBuckets} last_completed_bucket_start_ns={cq.LastCompletedBucketStartNs}");
            }
        }

        return 0;
    }

    private static int RunInspectSchema(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var dataPath = ResolveDataPath(args, options);
        var schemaPath = Path.Combine(dataPath, "meta", "schema.json");
        if (!File.Exists(schemaPath))
            return WriteError(error, $"schema file does not exist: {schemaPath}");

        if (!TryReadSchemaEntries(schemaPath, out var entries, out var schemaError))
            return WriteError(error, $"schema is invalid: {schemaError}");

        var dbFilter = TryGetOption(args, "--db", out var dbValue) ? dbValue.Trim() : null;
        var measurementFilter = TryGetOption(args, "--measurement", out var measurementValue) ? measurementValue.Trim() : null;
        var filteredEntries = entries!
            .Where(entry => string.IsNullOrWhiteSpace(dbFilter) || string.Equals(entry.Db, dbFilter, StringComparison.Ordinal))
            .Where(entry => string.IsNullOrWhiteSpace(measurementFilter) || string.Equals(entry.Measurement, measurementFilter, StringComparison.Ordinal))
            .OrderBy(entry => entry.Db, StringComparer.Ordinal)
            .ThenBy(entry => entry.Measurement, StringComparer.Ordinal)
            .ThenBy(entry => entry.Field, StringComparer.Ordinal)
            .ToList();
        var format = ParseTextOrJsonFormat(args);

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliInspectSchemaResult
            {
                Path = Path.GetFullPath(schemaPath),
                Entries = filteredEntries.Count,
                Databases = filteredEntries.Select(entry => entry.Db).Distinct(StringComparer.Ordinal).Count(),
                Measurements = filteredEntries.Select(entry => $"{entry.Db}|{entry.Measurement}").Distinct(StringComparer.Ordinal).Count(),
                MeasurementEntries = filteredEntries
                    .GroupBy(entry => new { entry.Db, entry.Measurement })
                    .Select(group => new CliSchemaMeasurementSummary
                    {
                        Database = group.Key.Db,
                        Name = group.Key.Measurement,
                        Fields = group.Count()
                    })
                    .OrderBy(entry => entry.Database, StringComparer.Ordinal)
                    .ThenBy(entry => entry.Name, StringComparer.Ordinal)
                    .ToList(),
                FieldEntries = filteredEntries.Select(entry => new CliSchemaFieldSummary
                {
                    Database = entry.Db,
                    Measurement = entry.Measurement,
                    Name = entry.Field,
                    Kind = ((FieldKind)entry.Kind).ToString()
                }).ToList()
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliInspectSchemaResult));
            return 0;
        }

        output.WriteLine($"path={Path.GetFullPath(schemaPath)}");
        output.WriteLine($"entries={filteredEntries.Count}");
        output.WriteLine($"databases={filteredEntries.Select(entry => entry.Db).Distinct(StringComparer.Ordinal).Count()}");
        output.WriteLine($"measurements={filteredEntries.Select(entry => $"{entry.Db}|{entry.Measurement}").Distinct(StringComparer.Ordinal).Count()}");

        foreach (var group in filteredEntries.GroupBy(entry => new { entry.Db, entry.Measurement }))
            output.WriteLine($"measurement db={group.Key.Db} name={group.Key.Measurement} fields={group.Count()}");

        foreach (var entry in filteredEntries)
            output.WriteLine($"field db={entry.Db} measurement={entry.Measurement} name={entry.Field} kind={(FieldKind)entry.Kind}");

        return 0;
    }

    private static int RunInspectTombstone(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var dataPath = ResolveDataPath(args, options);
        var tombstoneDir = Path.Combine(dataPath, "tombstones");
        if (!Directory.Exists(tombstoneDir))
            return WriteError(error, $"tombstone directory does not exist: {tombstoneDir}");

        var dbFilter = TryGetOption(args, "--db", out var dbValue) ? dbValue.Trim() : null;
        var tombstoneFiles = Directory.GetFiles(tombstoneDir, "*.json")
            .OrderBy(path => path, StringComparer.OrdinalIgnoreCase)
            .ToArray();
        var summaries = new List<(string Db, Tombstone Tombstone)>();

        foreach (var file in tombstoneFiles)
        {
            var dbName = Path.GetFileNameWithoutExtension(file);
            if (!string.IsNullOrWhiteSpace(dbFilter) && !string.Equals(dbName, dbFilter, StringComparison.Ordinal))
                continue;

            if (!TryReadTombstones(file, out var tombstones, out var tombstoneError))
                return WriteError(error, $"tombstone file is invalid: {Path.GetFileName(file)}: {tombstoneError}");

            summaries.AddRange(tombstones!.Select(tombstone => (dbName, tombstone)));
        }
        var format = ParseTextOrJsonFormat(args);

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliInspectTombstoneResult
            {
                Path = Path.GetFullPath(tombstoneDir),
                TombstoneFiles = tombstoneFiles.Length,
                Tombstones = summaries.Count,
                Databases = summaries.Select(summary => summary.Db).Distinct(StringComparer.Ordinal).Count(),
                DatabaseEntries = summaries
                    .GroupBy(summary => summary.Db, StringComparer.Ordinal)
                    .OrderBy(group => group.Key, StringComparer.Ordinal)
                    .Select(group => new CliTombstoneDatabaseSummary
                    {
                        Name = group.Key,
                        Tombstones = group.Count()
                    })
                    .ToList(),
                TombstoneEntries = summaries
                    .OrderBy(summary => summary.Db, StringComparer.Ordinal)
                    .ThenBy(summary => summary.Tombstone.Measurement, StringComparer.Ordinal)
                    .ThenBy(summary => summary.Tombstone.TagsCanonical ?? string.Empty, StringComparer.Ordinal)
                    .ThenBy(summary => summary.Tombstone.MinTimeNs ?? long.MinValue)
                    .ThenBy(summary => summary.Tombstone.MaxTimeNs ?? long.MaxValue)
                    .Select(summary => new CliTombstoneEntry
                    {
                        Database = summary.Db,
                        Measurement = summary.Tombstone.Measurement,
                        Tags = summary.Tombstone.TagsCanonical ?? "*",
                        MinTimeNs = summary.Tombstone.MinTimeNs,
                        MaxTimeNs = summary.Tombstone.MaxTimeNs,
                        CreatedAtNs = summary.Tombstone.CreatedAtNs
                    })
                    .ToList()
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliInspectTombstoneResult));
            return 0;
        }

        output.WriteLine($"path={Path.GetFullPath(tombstoneDir)}");
        output.WriteLine($"tombstone_files={tombstoneFiles.Length}");
        output.WriteLine($"tombstones={summaries.Count}");
        output.WriteLine($"databases={summaries.Select(summary => summary.Db).Distinct(StringComparer.Ordinal).Count()}");

        foreach (var group in summaries
            .GroupBy(summary => summary.Db, StringComparer.Ordinal)
            .OrderBy(group => group.Key, StringComparer.Ordinal))
        {
            output.WriteLine($"database name={group.Key} tombstones={group.Count()}");
        }

        foreach (var summary in summaries
            .OrderBy(summary => summary.Db, StringComparer.Ordinal)
            .ThenBy(summary => summary.Tombstone.Measurement, StringComparer.Ordinal)
            .ThenBy(summary => summary.Tombstone.TagsCanonical ?? string.Empty, StringComparer.Ordinal)
            .ThenBy(summary => summary.Tombstone.MinTimeNs ?? long.MinValue)
            .ThenBy(summary => summary.Tombstone.MaxTimeNs ?? long.MaxValue))
        {
            output.WriteLine(
                $"tombstone db={summary.Db} measurement={summary.Tombstone.Measurement} tags={summary.Tombstone.TagsCanonical ?? "*"} min_time_ns={(summary.Tombstone.MinTimeNs?.ToString() ?? "*")} max_time_ns={(summary.Tombstone.MaxTimeNs?.ToString() ?? "*")} created_at_ns={summary.Tombstone.CreatedAtNs}");
        }

        return 0;
    }

    private static int RunValidate(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        if (args.Length == 0)
        {
            error.WriteLine("missing validate target: expected 'data-dir'");
            return 1;
        }

        return args[0].Trim().ToLowerInvariant() switch
        {
            "data-dir" => RunValidateDataDir(args.Skip(1).ToArray(), options, output, error),
            _ => WriteError(error, $"unsupported validate target: {args[0]}")
        };
    }

    private static int RunValidateDataDir(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var dataPath = ResolveDataPath(args, options);
        if (!Directory.Exists(dataPath))
            return WriteError(error, $"data directory does not exist: {dataPath}");

        var issues = new List<(string Code, string Message)>();
        var warnings = new List<(string Code, string Message)>();
        var manifestPath = Path.Combine(dataPath, "meta", "manifest.json");
        var schemaPath = Path.Combine(dataPath, "meta", "schema.json");
        var tombstoneDir = Path.Combine(dataPath, "tombstones");
        var dbRoot = Path.Combine(dataPath, "db");
        var walPath = Path.Combine(dataPath, "wal");
        var restorePending = dataPath + ".restore-pending";
        var restorePrevious = dataPath + ".restore-previous";

        ManifestData? manifestData = null;
        if (File.Exists(manifestPath))
        {
            if (!TryReadManifestData(manifestPath, out manifestData, out var manifestError))
                issues.Add(("manifest_invalid", $"manifest json is invalid: {manifestError}"));
        }
        else
        {
            var hasSegmentsOnDisk = Directory.Exists(dbRoot) && Directory.EnumerateFiles(dbRoot, "*.seg", SearchOption.AllDirectories).Any();
            if (hasSegmentsOnDisk)
                issues.Add(("manifest_missing", "manifest.json is missing while segment files exist on disk"));
        }

        if (File.Exists(schemaPath) && !TryReadSchemaEntries(schemaPath, out _, out var schemaError))
            issues.Add(("schema_invalid", $"schema json is invalid: {schemaError}"));

        var tombstoneFiles = Directory.Exists(tombstoneDir)
            ? Directory.GetFiles(tombstoneDir, "*.json").OrderBy(path => path, StringComparer.OrdinalIgnoreCase).ToArray()
            : Array.Empty<string>();
        foreach (var tombstoneFile in tombstoneFiles)
        {
            if (!TryReadTombstones(tombstoneFile, out _, out var tombstoneError))
                issues.Add(("tombstone_invalid", $"{Path.GetFileName(tombstoneFile)}: {tombstoneError}"));
        }

        if (Directory.Exists(restorePending))
            warnings.Add(("restore_pending_present", $"pending restore directory exists: {restorePending}"));
        if (Directory.Exists(restorePrevious))
            warnings.Add(("restore_previous_present", $"previous restore backup directory exists: {restorePrevious}"));

        var segmentFilesOnDisk = Directory.Exists(dbRoot)
            ? Directory.EnumerateFiles(dbRoot, "*.seg", SearchOption.AllDirectories).Count()
            : 0;
        var walFilesOnDisk = Directory.Exists(walPath)
            ? Directory.EnumerateFiles(walPath, "*.wal", SearchOption.TopDirectoryOnly).Count()
            : 0;

        var manifestDbCount = 0;
        var manifestRpCount = 0;
        var manifestShardCount = 0;
        var manifestSegmentCount = 0;

        if (manifestData != null)
        {
            manifestDbCount = manifestData.Databases.Count;
            manifestRpCount = manifestData.Databases.Sum(kv => kv.Value.RetentionPolicies.Count);
            manifestShardCount = manifestData.Databases.Sum(kv => kv.Value.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Count));
            manifestSegmentCount = manifestData.Databases.Sum(kv => kv.Value.RetentionPolicies.Values.Sum(rp => rp.ShardGroups.Sum(shard => shard.SegmentFiles.Count)));
            ValidateManifestLayout(dataPath, manifestData, issues, warnings);
        }
        var format = ParseTextOrJsonFormat(args);

        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliValidateDataDirResult
            {
                DataPath = Path.GetFullPath(dataPath),
                ManifestPresent = File.Exists(manifestPath),
                SchemaPresent = File.Exists(schemaPath),
                TombstoneFiles = tombstoneFiles.Length,
                WalFiles = walFilesOnDisk,
                SegmentsOnDisk = segmentFilesOnDisk,
                ManifestDatabases = manifestDbCount,
                ManifestRetentionPolicies = manifestRpCount,
                ManifestShardGroups = manifestShardCount,
                ManifestSegmentFiles = manifestSegmentCount,
                Issues = issues.Count,
                Warnings = warnings.Count,
                IssueEntries = issues.Select(issue => new CliValidationMessage { Code = issue.Code, Message = issue.Message }).ToList(),
                WarningEntries = warnings.Select(warning => new CliValidationMessage { Code = warning.Code, Message = warning.Message }).ToList()
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliValidateDataDirResult));
            return issues.Count == 0 ? 0 : 1;
        }

        output.WriteLine($"data_path={Path.GetFullPath(dataPath)}");
        output.WriteLine($"manifest_present={File.Exists(manifestPath).ToString().ToLowerInvariant()}");
        output.WriteLine($"schema_present={File.Exists(schemaPath).ToString().ToLowerInvariant()}");
        output.WriteLine($"tombstone_files={tombstoneFiles.Length}");
        output.WriteLine($"wal_files={walFilesOnDisk}");
        output.WriteLine($"segments_on_disk={segmentFilesOnDisk}");
        output.WriteLine($"manifest_databases={manifestDbCount}");
        output.WriteLine($"manifest_retention_policies={manifestRpCount}");
        output.WriteLine($"manifest_shard_groups={manifestShardCount}");
        output.WriteLine($"manifest_segment_files={manifestSegmentCount}");
        output.WriteLine($"issues={issues.Count}");
        output.WriteLine($"warnings={warnings.Count}");

        foreach (var issue in issues)
            output.WriteLine($"issue code={issue.Code} message={issue.Message}");
        foreach (var warning in warnings)
            output.WriteLine($"warning code={warning.Code} message={warning.Message}");

        return issues.Count == 0 ? 0 : 1;
    }

    private static int RunRepair(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var dataPath = ResolveDataPath(args, options);
        var dryRun = HasFlag(args, "--dry-run");
        var format = ParseTextOrJsonFormat(args);
        // Note: the dry-run clone cost is intentionally not written to stderr — stderr stays
        // reserved for failures so callers can pipe stdout into a JSON parser without noise.
        var executionDataPath = dryRun ? CreateDryRunDataClone(dataPath) : dataPath;
        try
        {
            // A missing/torn catalog with an unusable backup makes the engine constructor fail,
            // so `repair` could not even start. Check the catalog first (without opening WAL or
            // segments) and rebuild it from the segment files when it is unusable.
            ManifestRebuildResult? rebuild = Manifest.CanLoad(executionDataPath)
                ? null
                : Manifest.RebuildFromSegments(executionDataPath);

            using var engine = OpenOfflineEngine(executionDataPath, options);
            var result = engine.Recover();
            engine.FlushAll();
            var manifestRebuilt = rebuild != null;
            var exitCode = result.SegmentsCorrupted > 0 || (rebuild?.UnreadableSegments ?? 0) > 0 ? 1 : 0;

            if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
            {
                var jsonResult = new CliRepairResult
                {
                    DataPath = Path.GetFullPath(dataPath),
                    DryRun = dryRun,
                    ChangesApplied = !dryRun,
                    WalRecordsReplayed = result.WalRecordsReplayed,
                    SegmentsScanned = result.SegmentsScanned,
                    SegmentsCorrupted = result.SegmentsCorrupted,
                    SchemaConflictsSkipped = result.SchemaConflictsSkipped,
                    ManifestRebuilt = manifestRebuilt,
                    ManifestRebuiltShardGroups = rebuild?.ShardGroups ?? 0,
                    ManifestRebuiltSegmentFiles = rebuild?.SegmentFiles ?? 0,
                    ManifestRebuildUnreadableSegments = rebuild?.UnreadableSegments ?? 0,
                    DryRunNotice = dryRun ? DryRunCostNotice : ""
                };
                output.WriteLine(JsonSerializer.Serialize(jsonResult, CliJsonContext.Default.CliRepairResult));
                return exitCode;
            }

            output.WriteLine($"data_path={Path.GetFullPath(dataPath)}");
            output.WriteLine($"dry_run={dryRun.ToString().ToLowerInvariant()}");
            if (dryRun)
                output.WriteLine("dry_run_notice=" + DryRunCostNotice);
            output.WriteLine($"wal_records_replayed={result.WalRecordsReplayed}");
            output.WriteLine($"segments_scanned={result.SegmentsScanned}");
            output.WriteLine($"segments_corrupted={result.SegmentsCorrupted}");
            output.WriteLine($"schema_conflicts_skipped={result.SchemaConflictsSkipped}");
            output.WriteLine($"manifest_rebuilt={manifestRebuilt.ToString().ToLowerInvariant()}");
            if (rebuild != null)
            {
                output.WriteLine($"manifest_rebuild_databases={rebuild.Databases}");
                output.WriteLine($"manifest_rebuild_shard_groups={rebuild.ShardGroups}");
                output.WriteLine($"manifest_rebuild_segment_files={rebuild.SegmentFiles}");
                output.WriteLine($"manifest_rebuild_unreadable_segments={rebuild.UnreadableSegments}");
                output.WriteLine("manifest_rebuild_notice=retention policy durations and continuous queries are reset; recreate them manually");
            }
            if (dryRun)
                output.WriteLine("changes_applied=false");
            return exitCode;
        }
        finally
        {
            if (dryRun)
                DeleteDirectoryBestEffort(executionDataPath);
        }
    }

    private static int ParseRepackTarget(string[] args)
    {
        if (!TryGetOption(args, "--target-mib", out var size)) return OfflineShardRepacker.DefaultTargetMiB;
        if (!int.TryParse(size, System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture,
                out var mib) || mib is < 1 or > 512)
            throw new ArgumentException("--target-mib must be an integer from 1 through 512");
        return mib;
    }

    private static int RunRepack(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        const string usage = "Usage: miniinfluxctl repack --data EXISTING_DIR --output NEW_DIR [--db NAME [--rp NAME]] [--target-mib 1..512] [--reencode] [--high-compression | --query-block-points 256..8192] [--format text|json]";
        if (HasFlag(args, "--help") || HasFlag(args, "-h")) { output.WriteLine(usage); return 0; }
        var format = ParseBenchmarkFormat(args);
        var reencode = HasFlag(args, "--reencode");
        var highCompression = HasFlag(args, "--high-compression");
        if (!TryGetOption(args, "--data", out var sourceArg) || !TryGetOption(args, "--output", out var destArg)
            || HasFlag(args, "--dry-run") || format is not ("text" or "json"))
        {
            error.WriteLine(usage);
            return 2;
        }
        try
        {
            var db = TryGetOption(args, "--db", out var selectedDb) ? selectedDb : null;
            var rp = TryGetOption(args, "--rp", out var selectedRp) ? selectedRp : null;
            if (rp != null && db == null) throw new ArgumentException("--rp requires --db");
            if (db != null) IdentifierValidator.ValidateDatabaseName(db);
            if (rp != null) IdentifierValidator.ValidateRetentionPolicyName(rp);
            var mib = ParseRepackTarget(args);
            int? queryBlockPoints = null;
            if (TryGetOption(args, "--query-block-points", out var pointText))
            {
                if (!int.TryParse(pointText, out var points) || points is < 256 or > 8192)
                    throw new ArgumentException("--query-block-points must be an integer in 256..8192");
                if (highCompression)
                    throw new ArgumentException("--query-block-points cannot be combined with --high-compression");
                queryBlockPoints = points;
            }
            var source = Path.TrimEndingDirectorySeparator(Path.GetFullPath(sourceArg));
            var target = Path.TrimEndingDirectorySeparator(Path.GetFullPath(destArg));
            var parent = Path.GetDirectoryName(target) ?? throw new ArgumentException("--output cannot be a filesystem root");

            static bool Inside(string outer, string inner)
            {
                var relative = Path.GetRelativePath(outer, inner);
                return !Path.IsPathRooted(relative) && relative != ".." &&
                    !relative.StartsWith(".." + Path.DirectorySeparatorChar, StringComparison.Ordinal);
            }
            if (Inside(source, target) || Inside(target, source))
                throw new ArgumentException("--data and --output must be separate, non-nested directories");
            foreach (var root in new[] { source, target })
                for (string? part = root; part != null; part = Path.GetDirectoryName(part))
                    if (Path.Exists(part) && File.GetAttributes(part).HasFlag(FileAttributes.ReparsePoint))
                        throw new ArgumentException($"junctions and symbolic links are not supported: {part}");

            try
            {
                if (!File.GetAttributes(source).HasFlag(FileAttributes.Directory))
                    throw new ArgumentException($"--data is a file, not a MiniInflux data directory: '{source}'");
            }
            catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
            {
                throw new ArgumentException($"--data directory not found: '{source}'. Use the server's actual data directory (the parent of meta and db).", ex);
            }
            using var sourceLock = DataDirectoryLock.Acquire(source);
            // Reject a pending restore on either side; never consume recovery state here.
            if (new[] { source, target }.Any(p => Path.Exists(p + ".restore-pending") || Path.Exists(p + ".restore-previous")))
                throw new ArgumentException("complete or resolve the pending restore before repacking");
            Manifest.ValidateExistingCatalogReadOnly(source);
            if (Path.Exists(target)) throw new ArgumentException("--output must not already exist");
            using var targetLock = DataDirectoryLock.Acquire(target);
            if (Path.Exists(target)) throw new ArgumentException("--output must not already exist");

            Directory.CreateDirectory(parent);
            var stage = Path.Combine(parent, ".miniinflux-repack-" + Guid.NewGuid().ToString("N"));
            var clock = System.Diagnostics.Stopwatch.StartNew();
            ShardRepackResult result;
            long copyMilliseconds;
            try
            {
                CopyRepackTree(source, stage);
                copyMilliseconds = clock.ElapsedMilliseconds;
                using (var engine = OpenOfflineEngine(stage, options))
                {
                    var recovery = engine.Recover();
                    if (recovery.SegmentsCorrupted > 0 || recovery.SchemaConflictsSkipped > 0)
                        throw new InvalidDataException("source has corrupt segments or WAL field conflicts; use validate data-dir first");
                    engine.FlushAll();
                    result = OfflineShardRepacker.Run(engine, db, rp, mib, reencode: reencode,
                        highCompression: highCompression, queryBlockPoints: queryBlockPoints);
                    if (!engine.Health.WriteAvailable || engine.Health.FailureCount != 0)
                        throw new IOException("MiniInflux storage reported a failure while repacking");
                    // Synchronize manifest backup with final inputs after all shard swaps.
                    engine.Meta.Save();
                }
                Directory.Move(stage, target);
            }
            finally { DeleteDirectoryBestEffort(stage); }

            if (format == "json")
            {
                var report = new CliRepackResult
                {
                    DataPath = source, OutputPath = target, ShardsRepacked = result.Shards,
                    FilesBefore = result.FilesBefore, FilesAfter = result.FilesAfter,
                    BytesBefore = result.BytesBefore, BytesAfter = result.BytesAfter, Reencode = reencode,
                    HighCompression = highCompression, QueryBlockPoints = queryBlockPoints,
                    CopyMilliseconds = copyMilliseconds, TotalMilliseconds = clock.ElapsedMilliseconds
                };
                output.WriteLine(JsonSerializer.Serialize(report, CliJsonContext.Default.CliRepackResult));
            }
            else
            {
                output.WriteLine("repack complete");
                output.WriteLine($"data_path={source}");
                output.WriteLine($"output_path={target}");
                output.WriteLine($"shards_repacked={result.Shards}");
                output.WriteLine($"files_before={result.FilesBefore}");
                output.WriteLine($"files_after={result.FilesAfter}");
                output.WriteLine($"bytes_before={result.BytesBefore}");
                output.WriteLine($"bytes_after={result.BytesAfter}");
                output.WriteLine($"reencode={reencode.ToString().ToLowerInvariant()}");
                output.WriteLine($"high_compression={highCompression.ToString().ToLowerInvariant()}");
                if (queryBlockPoints.HasValue) output.WriteLine($"query_block_points={queryBlockPoints.Value}");
                output.WriteLine($"copy_ms={copyMilliseconds}");
                output.WriteLine($"total_ms={clock.ElapsedMilliseconds}");
            }
            return 0;
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or ArgumentException or
            InvalidOperationException or UnauthorizedAccessException or OverflowException or JsonException)
        {
            error.WriteLine($"offline repack failed: {ex.Message}");
            return 2;
        }
    }

    private static void CopyRepackTree(string source, string destination)
    {
        Directory.CreateDirectory(destination);
        foreach (var path in Directory.EnumerateFileSystemEntries(source))
        {
            var attributes = File.GetAttributes(path);
            if (attributes.HasFlag(FileAttributes.ReparsePoint))
                throw new IOException($"refusing to copy a symbolic link or junction: {path}");
            var target = Path.Combine(destination, Path.GetFileName(path));
            if (attributes.HasFlag(FileAttributes.Directory)) CopyRepackTree(path, target);
            else File.Copy(path, target);
        }
    }

    private static int RunCompact(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        var dataPath = ResolveDataPath(args, options);
        var dryRun = HasFlag(args, "--dry-run");
        var format = ParseTextOrJsonFormat(args);
        // Note: the dry-run clone cost is intentionally not written to stderr — stderr stays
        // reserved for failures so callers can pipe stdout into a JSON parser without noise.
        var executionDataPath = dryRun ? CreateDryRunDataClone(dataPath) : dataPath;
        try
        {
            using var engine = OpenOfflineEngine(executionDataPath, options);
            engine.Recover();
            engine.FlushAll();
            var compactor = new Compactor(engine.Meta, new ShardManager(engine.RootPath, engine.Meta), engine.Tombstones, engine.Schema, maxL0Segments: 2, maxL1Segments: 1);

            var totalMerged = 0;
            int merged;
            do
            {
                merged = compactor.CompactAll();
                totalMerged += merged;
            } while (merged > 0);

            var stats = compactor.GetStats();

            if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
            {
                var jsonResult = new CliCompactResult
                {
                    DataPath = Path.GetFullPath(dataPath),
                    DryRun = dryRun,
                    ChangesApplied = !dryRun,
                    CompactionTasksMerged = totalMerged,
                    CompactionRunsTotal = stats.TotalRuns,
                    SegmentsMergedTotal = stats.TotalSegmentsMerged,
                    DryRunNotice = dryRun ? DryRunCostNotice : ""
                };
                output.WriteLine(JsonSerializer.Serialize(jsonResult, CliJsonContext.Default.CliCompactResult));
                return 0;
            }

            output.WriteLine($"data_path={Path.GetFullPath(dataPath)}");
            output.WriteLine($"dry_run={dryRun.ToString().ToLowerInvariant()}");
            if (dryRun)
                output.WriteLine("dry_run_notice=" + DryRunCostNotice);
            output.WriteLine($"compaction_tasks_merged={totalMerged}");
            output.WriteLine($"compaction_runs_total={stats.TotalRuns}");
            output.WriteLine($"segments_merged_total={stats.TotalSegmentsMerged}");
            if (dryRun)
                output.WriteLine("changes_applied=false");
            return 0;
        }
        finally
        {
            if (dryRun)
                DeleteDirectoryBestEffort(executionDataPath);
        }
    }

    private static int RunBackup(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        if (args.Length > 0 && string.Equals(args[0], "verify", StringComparison.OrdinalIgnoreCase))
            return RunBackupVerify(args.Skip(1).ToArray(), output, error);

        if (!TryGetOption(args, "--path", out var backupPath))
        {
            error.WriteLine("missing required option --path for backup");
            return 1;
        }

        var dataPath = ResolveDataPath(args, options);
        using (var engine = OpenOfflineEngine(dataPath, options))
        {
            engine.Recover();
            engine.FlushAll();
        }

        BackupManager.CreateBackup(dataPath, backupPath);
        if (string.Equals(ParseTextOrJsonFormat(args), "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliBackupCreateResult { BackupCreated = Path.GetFullPath(backupPath) };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliBackupCreateResult));
            return 0;
        }

        output.WriteLine($"backup_created={Path.GetFullPath(backupPath)}");
        return 0;
    }

    private static int RunBackupVerify(string[] args, TextWriter output, TextWriter error)
    {
        if (!TryGetOption(args, "--path", out var backupPath))
        {
            error.WriteLine("missing required option --path for backup verify");
            return 1;
        }

        if (!Directory.Exists(backupPath))
            return WriteError(error, $"backup path does not exist: {backupPath}");

        var metadataPath = Path.Combine(backupPath, "backup.metadata.json");
        if (!File.Exists(metadataPath))
            return WriteError(error, $"backup metadata file does not exist: {metadataPath}");

        if (!TryReadBackupMetadata(metadataPath, out var metadata, out var metadataError))
            return WriteError(error, $"backup metadata is invalid: {metadataError}");

        try
        {
            BackupManager.ValidateBackup(backupPath);
        }
        catch (Exception ex) when (ex is InvalidDataException or IOException)
        {
            return WriteError(error, $"backup verification failed: {ex.Message}");
        }

        if (string.Equals(ParseTextOrJsonFormat(args), "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliBackupVerifyResult
            {
                BackupPath = Path.GetFullPath(backupPath),
                FormatVersion = metadata!.FormatVersion,
                CreatedAtUtc = metadata.CreatedAtUtc,
                SourceRoot = metadata.SourceRoot,
                Files = metadata.Files.Count,
                Verified = true
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliBackupVerifyResult));
            return 0;
        }

        output.WriteLine($"backup_path={Path.GetFullPath(backupPath)}");
        output.WriteLine($"format_version={metadata!.FormatVersion}");
        output.WriteLine($"created_at_utc={metadata.CreatedAtUtc:O}");
        output.WriteLine($"source_root={metadata.SourceRoot}");
        output.WriteLine($"files={metadata.Files.Count}");
        output.WriteLine("verified=true");
        return 0;
    }

    private static int RunRestore(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        if (!TryGetOption(args, "--path", out var backupPath))
        {
            error.WriteLine("missing required option --path for restore");
            return 1;
        }

        var dataPath = ResolveDataPath(args, options);
        var format = ParseTextOrJsonFormat(args);
        if (HasFlag(args, "--dry-run"))
        {
            try
            {
                BackupManager.ValidateBackup(backupPath);
            }
            catch (Exception ex) when (ex is InvalidDataException or IOException or DirectoryNotFoundException)
            {
                return WriteError(error, $"restore dry-run failed: {ex.Message}");
            }

            if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
            {
                var result = new CliRestoreResult
                {
                    BackupPath = Path.GetFullPath(backupPath),
                    RestoreTarget = Path.GetFullPath(dataPath),
                    PendingRestorePath = Path.GetFullPath(dataPath) + ".restore-pending",
                    DryRun = true,
                    ValidatedBackup = true,
                    ChangesApplied = false,
                    RestartRequired = false
                };
                output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliRestoreResult));
                return 0;
            }

            output.WriteLine($"backup_path={Path.GetFullPath(backupPath)}");
            output.WriteLine($"restore_target={Path.GetFullPath(dataPath)}");
            output.WriteLine($"pending_restore_path={Path.GetFullPath(dataPath)}.restore-pending");
            output.WriteLine("dry_run=true");
            output.WriteLine("validated_backup=true");
            output.WriteLine("changes_applied=false");
            output.WriteLine("restart_required=false");
            return 0;
        }

        BackupManager.PrepareRestore(backupPath, dataPath);
        if (string.Equals(format, "json", StringComparison.OrdinalIgnoreCase))
        {
            var result = new CliRestoreResult
            {
                BackupPath = Path.GetFullPath(backupPath),
                RestoreTarget = Path.GetFullPath(dataPath),
                PendingRestorePath = Path.GetFullPath(dataPath) + ".restore-pending",
                DryRun = false,
                ValidatedBackup = true,
                ChangesApplied = true,
                RestartRequired = true
            };
            output.WriteLine(JsonSerializer.Serialize(result, CliJsonContext.Default.CliRestoreResult));
            return 0;
        }

        output.WriteLine($"restore_prepared={Path.GetFullPath(dataPath)}.restore-pending");
        output.WriteLine("restart_required=true");
        return 0;
    }

    private static int RunImport(string[] args, MiniInfluxOptions options, TextWriter output, TextWriter error)
    {
        const string usage = "Usage: miniinfluxctl import influxdb-portable --path DIR|FILE.manifest --data NEW_DIR --influx-inspect ABSOLUTE_PATH [--db NAME] [--target-mib 1..512] [--dry-run] [--quiet]";
        if (HasFlag(args, "--help") || HasFlag(args, "-h"))
        {
            output.WriteLine(usage);
            return 0;
        }
        if (args.Length == 0 || args[0] != "influxdb-portable" ||
            !TryGetOption(args, "--path", out var source) || !TryGetOption(args, "--data", out var target) ||
            !TryGetOption(args, "--influx-inspect", out var inspector))
        {
            error.WriteLine(usage);
            return 2;
        }
        var format = ParseBenchmarkFormat(args);
        if (format is not ("text" or "json"))
        {
            error.WriteLine("import supports only --format text or json");
            return 2;
        }
        try
        {
            var database = TryGetOption(args, "--db", out var name) ? name : null;
            using var progress = HasFlag(args, "--quiet") ? null : new ImportProgress(error);
            var result = InfluxPortableImport.Import(source, target, inspector, options, HasFlag(args, "--dry-run"), database, ParseRepackTarget(args), progress);
            progress?.Stage(result.DryRun ? "dry_run_complete" : "complete",
                $"data_path={result.Data} field_values={result.FieldValues}");
            if (format == "json")
            {
                using var bytes = new MemoryStream();
                using (var json = new Utf8JsonWriter(bytes))
                {
                    json.WriteStartObject();
                    json.WriteNumber("SchemaVersion", 1);
                    json.WriteString("Command", "import-influxdb-portable");
                    json.WriteString("Manifest", result.Manifest);
                    json.WriteString("DataPath", result.Data);
                    if (database != null) json.WriteString("Database", database);
                    json.WriteNumber("Shards", result.Shards);
                    json.WriteNumber("FieldValues", result.FieldValues);
                    json.WriteBoolean("DryRun", result.DryRun);
                    json.WriteEndObject();
                }
                output.WriteLine(Encoding.UTF8.GetString(bytes.ToArray()));
            }
            else
            {
                output.WriteLine(result.DryRun ? "import verified (dry run; destination unchanged)" : "import complete");
                output.WriteLine($"manifest={result.Manifest}");
                output.WriteLine($"data_path={result.Data}");
                if (database != null) output.WriteLine($"database={database}");
                output.WriteLine($"shards={result.Shards}");
                output.WriteLine($"field_values={result.FieldValues}");
            }
            return 0;
        }
        catch (Exception ex) when (ex is IOException or InvalidDataException or ArgumentException or InvalidOperationException or FormatException
            or OverflowException or System.ComponentModel.Win32Exception or JsonException or KeyNotFoundException or UnauthorizedAccessException)
        {
            error.WriteLine($"InfluxDB portable import failed: {ex.Message}");
            return 2;
        }
    }

    private static int ShowHelp(TextWriter output)
    {
        output.WriteLine("Usage: miniinfluxctl <command> [options]");
        output.WriteLine();
        output.WriteLine("Commands:");
        output.WriteLine();
        output.WriteLine("  benchmark     Run a local write/query benchmark against the data directory.");
        output.WriteLine("  inspect       Inspect internal storage files (segment, wal, manifest, schema, tombstone, storage).");
        output.WriteLine("  validate      Validate data directory integrity.");
        output.WriteLine("  repair        Recover from WAL and scan segments for corruption.");
        output.WriteLine("  compact       Run threshold-based compaction across all shards.");
        output.WriteLine("  repack        Pack imported segments into a new offline data directory.");
        output.WriteLine("  backup        Create or verify a backup.");
        output.WriteLine("  restore       Prepare a backup for restore (requires restart).");
        output.WriteLine("  import        Import an InfluxDB portable backup into a new data directory.");
        output.WriteLine("  help          Show this help.");
        output.WriteLine();
        output.WriteLine("Common Options:");
        output.WriteLine("  --data PATH   Path to the data directory (default: ./data).");
        output.WriteLine("  --format FMT  Output format: text (default) or json.");
        output.WriteLine("  --flush-threshold N                 Points buffered before a flush (default: 50000).");
        output.WriteLine("  --wal-fsync true|false              Flush WAL records to disk (default: true).");
        output.WriteLine("  --wal-fsync-interval-ms N           WAL fsync interval in milliseconds (default: 1000).");
        output.WriteLine("  --wal-max-file-bytes N              Maximum WAL file size in bytes (default: 16777216).");
        output.WriteLine("  --storage-max-series-per-database N Maximum series per database (default: 10000000).");
        output.WriteLine("  --storage-max-fields-per-measurement N Maximum fields per measurement (default: 1024).");
        output.WriteLine("  --storage-max-buffer-points N       Maximum buffered points (default: 1000000).");
        output.WriteLine("  --storage-max-buffer-bytes N        Maximum buffered bytes; 0 disables the cap (default: 0).");
        output.WriteLine();
        output.WriteLine("Commands in detail:");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl benchmark [--points N] [--concurrency N] [--format text|json|prometheus] [--data PATH]");
        output.WriteLine("    Run a self-contained benchmark. Default: 10,000 points, concurrency 1.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl inspect storage [--data PATH] [--format text|json]");
        output.WriteLine("    Report physical file bytes, segment payload/header/footer and codec/block distributions. Offline CRC scan; no changes to data.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl inspect segment --path FILE [--format text|json]");
        output.WriteLine("    Print metadata for a single .seg file.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl inspect wal [--path DIR] [--data PATH] [--format text|json]");
        output.WriteLine("    Print WAL replay summary. --path overrides the default wal/ subdirectory.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl inspect manifest [--data PATH] [--format text|json]");
        output.WriteLine("    Print manifest summary (databases, retention policies, shards, series).");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl inspect schema [--data PATH] [--db NAME] [--measurement NAME] [--format text|json]");
        output.WriteLine("    Print field schema entries. Optionally filter by --db or --measurement.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl inspect tombstone [--data PATH] [--db NAME] [--format text|json]");
        output.WriteLine("    Print tombstone entries. Optionally filter by --db.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl validate data-dir [--data PATH] [--format text|json]");
        output.WriteLine("    Check manifest, schema, tombstone files, and segment/manifest cross-references.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl repair [--data PATH] [--dry-run] [--format text|json]");
        output.WriteLine("    Replay WAL and scan segments. --dry-run clones data to a temp dir first.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl repack --data EXISTING_DIR --output NEW_DIR [--db NAME [--rp NAME]] [--target-mib 1..512] [--reencode] [--high-compression | --query-block-points 256..8192] [--format text|json]");
        output.WriteLine("  miniinfluxctl compact [--data PATH] [--dry-run] [--format text|json]");
        output.WriteLine("    Flush buffer and merge segments across all shards. --dry-run clones data first.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl backup --path DIR [--data PATH] [--format text|json]");
        output.WriteLine("    Create a consistent backup to DIR.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl backup verify --path DIR [--format text|json]");
        output.WriteLine("    Verify the integrity of an existing backup at DIR.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl restore --path DIR [--data PATH] [--dry-run] [--format text|json]");
        output.WriteLine("    Prepare a backup at DIR for restore. The server must be restarted to apply.");
        output.WriteLine("    --dry-run validates the backup without preparing the restore.");
        output.WriteLine();
        output.WriteLine("  miniinfluxctl import influxdb-portable --path DIR|FILE.manifest --data NEW_DIR --influx-inspect ABSOLUTE_PATH [--db NAME] [--target-mib 1..512] [--dry-run] [--quiet] [--format text|json]");
        output.WriteLine("    Use the matching official InfluxDB 1.12 influx_inspect decoder; no InfluxDB server is required.");
        output.WriteLine("    Imports recorded data only. Dry run imports and validates in staging, then discards it.");
        output.WriteLine("    Progress is logged to stderr (heartbeat every 10 seconds); --quiet suppresses progress, not errors.");
        return 0;
    }

    private static TsdbEngine OpenOfflineEngine(string dataPath, MiniInfluxOptions options) =>
        new(
            dataPath,
            options.FlushThreshold,
            options.Wal.MaxWalFileBytes,
            options.Wal.Fsync,
            options.Wal.FsyncIntervalMs,
            rpCheckIntervalMs: 0,
            maxSeriesPerDb: options.Storage.MaxSeriesPerDatabase,
            maxFieldsPerMeasurement: options.Storage.MaxFieldsPerMeasurement,
            flushIntervalMs: 0,
            maxBufferPoints: options.Storage.MaxBufferPoints,
            maxBufferBytes: options.Storage.MaxBufferBytes,
            compactionIntervalMs: 0,
            walSyncOnWrite: options.Wal.SyncOnWrite,
            compactionBlockPoints: options.Storage.CompactionBlockPoints);

    private static string ResolveDataPath(string[] args, MiniInfluxOptions options) =>
        TryGetOption(args, "--data", out var dataPath) ? dataPath : options.DataPath;

    private static bool TryParseBenchmarkOptions(string[] args, out BenchmarkRunOptions options, out string error)
    {
        options = new BenchmarkRunOptions();
        error = string.Empty;

        if (TryGetOption(args, "--points", out var pointsText))
        {
            if (!int.TryParse(pointsText, out var points) || points <= 0)
            {
                error = $"--points must be a positive integer, got '{pointsText}'";
                return false;
            }
            options = options with { PointCount = points };
        }

        if (TryGetOption(args, "--concurrency", out var concurrencyText))
        {
            if (!int.TryParse(concurrencyText, out var concurrency) || concurrency <= 0)
            {
                error = $"--concurrency must be a positive integer, got '{concurrencyText}'";
                return false;
            }
            options = options with { Concurrency = concurrency };
        }

        return true;
    }

    private static string ParseBenchmarkFormat(string[] args)
    {
        for (int i = 0; i < args.Length; i++)
        {
            if (string.Equals(args[i], "--format", StringComparison.OrdinalIgnoreCase) && i + 1 < args.Length)
                return args[i + 1].Trim().ToLowerInvariant();
        }

        return "text";
    }

    private static string ParseTextOrJsonFormat(string[] args)
    {
        var format = ParseBenchmarkFormat(args);
        return string.Equals(format, "json", StringComparison.OrdinalIgnoreCase) ? "json" : "text";
    }

    private static bool HasFlag(string[] args, string flagName) =>
        args.Any(arg => string.Equals(arg, flagName, StringComparison.OrdinalIgnoreCase));

    private static bool TryGetOption(string[] args, string optionName, out string value)
    {
        for (int i = 0; i < args.Length; i++)
        {
            if (!string.Equals(args[i], optionName, StringComparison.OrdinalIgnoreCase))
                continue;

            if (i + 1 < args.Length && !string.IsNullOrWhiteSpace(args[i + 1]))
            {
                value = args[i + 1];
                return true;
            }

            break;
        }

        value = string.Empty;
        return false;
    }

    /// <summary>
    /// Rebuild per-database series/tag index summaries from segment footer metadata so
    /// `inspect manifest` reports the series actually stored, independent of persistence format.
    /// </summary>
    private static void RebuildIndexesFromSegments(string dataPath, ManifestData manifestData)
    {
        foreach (var (dbName, dbInfo) in manifestData.Databases)
        {
            var seriesIndex = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);
            var tagIndex = new Dictionary<string, Dictionary<string, HashSet<string>>>(StringComparer.Ordinal);
            foreach (var rp in dbInfo.RetentionPolicies.Values)
            foreach (var shard in rp.ShardGroups)
            {
                var shardDir = Path.Combine(dataPath, "db", dbName, rp.Name, "shards", shard.Id.ToString("D6"));
                if (!Directory.Exists(shardDir)) continue;
                foreach (var segFile in Directory.GetFiles(shardDir, "*.seg"))
                {
                    List<SegmentColumnMeta> metas;
                    try { metas = SegmentReader.ReadMetadata(segFile); }
                    catch { continue; }
                    foreach (var meta in metas)
                    {
                        if (!seriesIndex.TryGetValue(meta.Measurement, out var seriesSet))
                            seriesIndex[meta.Measurement] = seriesSet = new(StringComparer.Ordinal);
                        seriesSet.Add(meta.TagsCanonical);

                        if (!tagIndex.TryGetValue(meta.Measurement, out var tagMap))
                            tagIndex[meta.Measurement] = tagMap = new(StringComparer.Ordinal);
                        foreach (var (tag, value) in SeriesKey.DecodeTags(meta.TagsCanonical))
                        {
                            if (!tagMap.TryGetValue(tag, out var valueSet))
                                tagMap[tag] = valueSet = new(StringComparer.Ordinal);
                            valueSet.Add(value);
                        }
                    }
                }
            }
            dbInfo.SeriesIndex = seriesIndex;
            dbInfo.TagIndex = tagIndex;
        }
    }

    private static bool TryReadManifestData(string manifestPath, out ManifestData? data, out string error)
    {
        try
        {
            var json = File.ReadAllText(manifestPath);
            data = JsonSerializer.Deserialize(json, ManifestJsonContext.Default.ManifestData);
            if (data == null)
            {
                error = "manifest content is empty";
                return false;
            }

            error = string.Empty;
            return true;
        }
        catch (Exception ex)
        {
            data = null;
            error = ex.Message;
            return false;
        }
    }

    private static bool TryReadSchemaEntries(string schemaPath, out List<SchemaEntry>? entries, out string error)
    {
        try
        {
            var json = File.ReadAllText(schemaPath);
            entries = JsonSerializer.Deserialize(json, SchemaJsonContext.Default.ListSchemaEntry);
            if (entries == null)
            {
                error = "schema content is empty";
                return false;
            }

            error = string.Empty;
            return true;
        }
        catch (Exception ex)
        {
            entries = null;
            error = ex.Message;
            return false;
        }
    }

    private static bool TryReadTombstones(string tombstonePath, out List<Tombstone>? tombstones, out string error)
    {
        try
        {
            var json = File.ReadAllText(tombstonePath);
            tombstones = JsonSerializer.Deserialize(json, TombstoneJsonContext.Default.ListTombstone);
            if (tombstones == null)
            {
                error = "tombstone content is empty";
                return false;
            }

            error = string.Empty;
            return true;
        }
        catch (Exception ex)
        {
            tombstones = null;
            error = ex.Message;
            return false;
        }
    }

    private static bool TryReadBackupMetadata(string metadataPath, out BackupMetadata? metadata, out string error)
    {
        try
        {
            metadata = JsonSerializer.Deserialize(File.ReadAllText(metadataPath), EngineJsonContext.Default.BackupMetadata) as BackupMetadata;
            if (metadata == null)
            {
                error = "backup metadata content is empty";
                return false;
            }

            error = string.Empty;
            return true;
        }
        catch (Exception ex)
        {
            metadata = null;
            error = ex.Message;
            return false;
        }
    }

    private static void ValidateManifestLayout(
        string dataPath,
        ManifestData manifestData,
        List<(string Code, string Message)> issues,
        List<(string Code, string Message)> warnings)
    {
        foreach (var (dbName, dbInfo) in manifestData.Databases)
        {
            foreach (var (rpName, rpInfo) in dbInfo.RetentionPolicies)
            {
                foreach (var shard in rpInfo.ShardGroups)
                {
                    if (shard.EndTimeNs < shard.StartTimeNs)
                    {
                        issues.Add(("shard_range_invalid", $"{dbName}/{rpName}/shard {shard.Id} has end_time_ns < start_time_ns"));
                        continue;
                    }

                    var shardDir = Path.Combine(dataPath, "db", dbName, rpName, "shards", shard.Id.ToString("D6"));
                    if (!Directory.Exists(shardDir))
                    {
                        issues.Add(("shard_dir_missing", $"{dbName}/{rpName}/shard {shard.Id} directory is missing"));
                        continue;
                    }

                    var manifestNames = shard.SegmentFiles
                        .Where(name => !string.IsNullOrWhiteSpace(name))
                        .Select(Path.GetFileName)
                        .Where(name => !string.IsNullOrWhiteSpace(name))
                        .Select(name => name!)
                        .ToList();
                    var duplicateNames = manifestNames
                        .GroupBy(name => name, StringComparer.OrdinalIgnoreCase)
                        .Where(group => group.Count() > 1)
                        .Select(group => group.Key)
                        .OrderBy(name => name, StringComparer.OrdinalIgnoreCase)
                        .ToArray();
                    foreach (var duplicateName in duplicateNames)
                        issues.Add(("manifest_segment_duplicate", $"{dbName}/{rpName}/shard {shard.Id} duplicates segment entry {duplicateName}"));

                    var manifestSet = manifestNames.ToHashSet(StringComparer.OrdinalIgnoreCase);
                    var actualSegments = Directory.GetFiles(shardDir, "*.seg", SearchOption.TopDirectoryOnly)
                        .Select(Path.GetFileName)
                        .Where(name => !string.IsNullOrWhiteSpace(name))
                        .Select(name => name!)
                        .ToHashSet(StringComparer.OrdinalIgnoreCase);

                    foreach (var segmentName in manifestSet.OrderBy(name => name, StringComparer.OrdinalIgnoreCase))
                    {
                        if (!actualSegments.Contains(segmentName))
                            issues.Add(("segment_missing_on_disk", $"{dbName}/{rpName}/shard {shard.Id} manifest references missing file {segmentName}"));
                    }

                    foreach (var segmentName in actualSegments.OrderBy(name => name, StringComparer.OrdinalIgnoreCase))
                    {
                        if (!manifestSet.Contains(segmentName))
                            issues.Add(("segment_orphan_on_disk", $"{dbName}/{rpName}/shard {shard.Id} contains untracked segment file {segmentName}"));
                    }

                    foreach (var tmpFile in Directory.GetFiles(shardDir, "*.tmp", SearchOption.TopDirectoryOnly)
                        .OrderBy(path => path, StringComparer.OrdinalIgnoreCase))
                    {
                        warnings.Add(("temporary_file_present", $"{dbName}/{rpName}/shard {shard.Id} contains temporary file {Path.GetFileName(tmpFile)}"));
                    }
                }
            }
        }
    }

    private static int WriteError(TextWriter error, string message)
    {
        error.WriteLine(message);
        return 1;
    }

    private static string CreateDryRunDataClone(string dataPath)
    {
        var source = Path.GetFullPath(dataPath);
        if (!Directory.Exists(source))
            throw new DirectoryNotFoundException($"data directory does not exist: {source}");

        var cloneRoot = Path.Combine(Path.GetTempPath(), "miniinflux-dryrun", Guid.NewGuid().ToString("N"));
        CopyDirectoryRecursive(source, cloneRoot);
        return cloneRoot;
    }

    private static void CopyDirectoryRecursive(string source, string destination)
    {
        Directory.CreateDirectory(destination);

        foreach (var file in Directory.GetFiles(source))
            File.Copy(file, Path.Combine(destination, Path.GetFileName(file)), overwrite: true);

        foreach (var directory in Directory.GetDirectories(source))
            CopyDirectoryRecursive(directory, Path.Combine(destination, Path.GetFileName(directory)));
    }

    private static void DeleteDirectoryBestEffort(string path)
    {
        try
        {
            if (Directory.Exists(path))
                Directory.Delete(path, recursive: true);
        }
        catch
        {
            // Best effort cleanup for dry-run temp directories.
        }
    }
}
