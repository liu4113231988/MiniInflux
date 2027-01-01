using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using System.Text.Json.Serialization;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Protocol;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Net10.Query;

public sealed class QueryResponse
{
    public List<QueryResult> Results { get; set; } = [];
}

public sealed class QueryDebugResponse
{
    public QueryResponse Response { get; set; } = new();
    public QueryExecutionReport Report { get; set; } = new();
}

public sealed class QueryResult
{
    public int StatementId { get; set; }
    public List<QuerySeries>? Series { get; set; }
    public string? Error { get; set; }
}

public sealed class QuerySeries
{
    public string Name { get; set; } = "";
    public Dictionary<string, string>? Tags { get; set; }
    public List<string> Columns { get; set; } = [];
    public List<List<object?>> Values { get; set; } = [];
    [JsonIgnore]
    public HashSet<string>? TagColumns { get; set; }
}

public sealed class QueryExecutionReport
{
    public long ScannedPoints { get; set; }
    public int RowsReturned { get; set; }
    public long DurationMs { get; set; }
    public bool TimedOut { get; set; }
    public bool Canceled { get; set; }
    public bool UsedAggregatePushdown { get; set; }
    public bool UsedRegexPushdown { get; set; }
    public bool UsedSeriesIndexPushdown { get; set; }
    public bool UsedStreamingRawSelect { get; set; }
    public bool UsedStreamingAggregate { get; set; }
    public bool UsedProjectedColumnScan { get; set; }
    public bool UsedLastValueCache { get; set; }
    public int SegmentMetadataFooterHits { get; set; }
    public int SegmentMetadataFullReads { get; set; }
    public int SegmentColumnsRead { get; set; }
    public int PointsMaterialized { get; set; }
    public string? LimitPushdownStopReason { get; set; }
    public long EstimatedInputBytes { get; set; }
    public long EstimatedResultBytes { get; set; }
    public long PeakEstimatedMemoryBytes { get; set; }
    public string? Error { get; set; }
}

public sealed class QueryExecutionOutcome
{
    public required QueryResponse Response { get; init; }
    public required QueryExecutionReport Report { get; init; }
}

public sealed class QueryJsonExecutionOutcome
{
    public required byte[] Json { get; init; }
    public required QueryExecutionReport Report { get; init; }
}

public sealed class QueryChunkedExecutionOutcome
{
    public required IEnumerable<QueryResponse> Responses { get; init; }
    public required QueryExecutionReport Report { get; init; }
    public bool UsedStreamingRawSelect { get; init; }
}

public sealed class QueryExecutor
{
    private readonly int _maxResponseRows;
    private readonly int _maxQueryPoints;
    private readonly int _maxQueryDurationMs;
    private readonly long _maxQueryMemoryBytes;
    private readonly bool _fairSegmentAdmission;
    private readonly SemaphoreSlim? _requestGate;
    public QueryExecutor(
        int maxResponseRows = 100_000,
        int maxQueryPoints = 1_000_000,
        int maxQueryDurationMs = 0,
        long maxQueryMemoryBytes = 0,
        bool fairSegmentAdmission = false,
        int maxConcurrentQueries = 0)
    {
        _maxResponseRows = maxResponseRows;
        _maxQueryPoints = maxQueryPoints;
        _maxQueryDurationMs = maxQueryDurationMs;
        _maxQueryMemoryBytes = maxQueryMemoryBytes;
        _fairSegmentAdmission = fairSegmentAdmission;
        // A positive server setting applies to independent SELECT requests,
        // including the projected/aggregate fast paths. Zero retains the
        // existing default, with the engine's separate slow-path guard.
        if (maxConcurrentQueries > 0) _requestGate = new SemaphoreSlim(maxConcurrentQueries, maxConcurrentQueries);
    }

    private IDisposable AcquireEntryRead(TsdbEngine engine, CancellationToken token)
    {
        IDisposable Read() => _fairSegmentAdmission ? engine.AcquireQuerySegmentRead(token) : engine.AcquireSegmentRead(token);
        if (_requestGate == null) return Read();
        // Queue before holding a segment lease so a waiting request cannot
        // impede publication. Timeout/cancel includes time waiting here.
        _requestGate.Wait(token);
        try { return new RequestReadLease(Read(), _requestGate); }
        catch { _requestGate.Release(); throw; }
    }

    private sealed class RequestReadLease(IDisposable read, SemaphoreSlim gate) : IDisposable
    {
        private IDisposable? _read = read;
        public void Dispose()
        {
            var lease = Interlocked.Exchange(ref _read, null);
            if (lease == null) return;
            try { lease.Dispose(); }
            finally { gate.Release(); }
        }
    }

    public Task<QueryResponse> ExecuteAsync(TsdbEngine e, string? db, string q, CancellationToken cancellationToken = default, IReadOnlyDictionary<string, System.Text.Json.JsonElement>? queryParams = null)
        => Task.FromResult(ExecuteWithReport(e, db, q, cancellationToken, queryParams).Response);

    // A single request often routes through two layers that each parse the same query text (e.g.
    // the buffered-raw fast path, then the general executor). Parsing is pure CPU and allocation,
    // so memoize the last parse per thread — same-request reuse without cross-request sharing of
    // the mutable ParsedQuery. Parameterized templates are cached under their template text and
    // cloned per request by the binder, so the cached instance is never mutated.
    [ThreadStatic] private static (string Text, ParsedQuery Parsed) t_lastParse;

    private static ParsedQuery ParseMemoized(string q)
    {
        var last = t_lastParse;
        if (last.Parsed != null && string.Equals(last.Text, q, StringComparison.Ordinal))
            return last.Parsed;
        var parsed = MiniInflux.Net10.Protocol.QueryParamBinder.ParseCached(q);
        t_lastParse = (q, parsed);
        return parsed;
    }

    private static ParsedQuery ParseAndBind(string q, IReadOnlyDictionary<string, System.Text.Json.JsonElement>? queryParams)
    {
        var parsed = ParseMemoized(q);
        return MiniInflux.Net10.Protocol.QueryParamBinder.HasUnboundParams(parsed)
            ? MiniInflux.Net10.Protocol.QueryParamBinder.ApplyParams(parsed, queryParams)
            : parsed;
    }

    public QueryJsonExecutionOutcome? TryExecuteBufferedRawDescendingJson(TsdbEngine e, string? db, string query, string? epoch = null, CancellationToken cancellationToken = default, IReadOnlyDictionary<string, System.Text.Json.JsonElement>? queryParams = null)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var report = new QueryExecutionReport();
        ParsedQuery q;
        try
        {
            q = ParseAndBind(query, queryParams);
        }
        catch
        {
            return null;
        }

        if (!CanWriteBufferedRawDescendingJson(q))
            return null;

        try
        {
            using var timeoutCts = _maxQueryDurationMs > 0 ? new CancellationTokenSource(_maxQueryDurationMs) : null;
            using var linkedCts = timeoutCts != null
                ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token)
                : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var token = linkedCts.Token;

            Req(q.SourceDatabase ?? db);
            using var segmentRead = AcquireEntryRead(e, token);
            var sourceDb = q.SourceDatabase ?? db!;
            var sourceRp = q.SourceRpName ?? e.GetDefaultRpName(sourceDb);
            var retentionMin = e.GetRetentionCutoffNs(sourceDb, sourceRp);
            if (retentionMin.HasValue && (!q.MinTimeNs.HasValue || q.MinTimeNs.Value < retentionMin.Value))
                q = q with { MinTimeNs = retentionMin.Value };
            var requestedFields = BuildRequestedFields(q);
            var seriesFilter = BuildSeriesFilter(e, sourceDb, q, report);
            if (seriesFilter is null || seriesFilter.Count != 1)
                return null;

            var rowLimit = EffectiveRowLimit(q);
            var readLimit = rowLimit.HasValue ? checked(Math.Max(0, q.Offset ?? 0) + rowLimit.Value) : int.MaxValue;
            var tagsCanonical = seriesFilter.First();
            var resultMeasurement = ResolveResultMeasurementName(q);
            var fields = ResolveRawFields(e, sourceDb, q, requestedFields);
            var seriesTags = ParseTagsCanonical(tagsCanonical);
            var offset = Math.Max(0, q.Offset ?? 0);
            var epochDivisor = ParseEpochDivisor(epoch);
            if (fields.Count > 0)
            {
                var fieldsRead = e.TryReadFlushedFieldsDescending(
                    sourceDb,
                    sourceRp,
                    q.Measurement!,
                    tagsCanonical,
                    fields,
                    q.MinTimeNs,
                    q.MaxTimeNs,
                    readLimit,
                    token);
                if (fieldsRead != null)
                {
                    report.UsedStreamingRawSelect = true;
                    report.SegmentColumnsRead += fieldsRead.SegmentColumnsRead;
                    report.PointsMaterialized = 0;
                    report.LimitPushdownStopReason = fieldsRead.LimitPushdownStopReason;
                    report.ScannedPoints = fieldsRead.Timestamps.Count;
                    report.EstimatedInputBytes = EstimateFieldRowsBytes(fieldsRead.Timestamps, fieldsRead.Rows);
                    var fieldCols = new List<string>(1 + fields.Count) { "time" };
                    fieldCols.AddRange(MapRawColumnNames(q, fields));
                    var fieldResultBytes = EstimateRawSeriesShellBytes(resultMeasurement, fieldCols);
                    var fieldBuffer = new System.Buffers.ArrayBufferWriter<byte>();
                    using (var writer = new System.Text.Json.Utf8JsonWriter(fieldBuffer))
                        WriteFieldRowsRawJsonResponse(writer, resultMeasurement, seriesTags, fieldCols, fieldsRead, offset, rowLimit ?? int.MaxValue, epochDivisor, report, ref fieldResultBytes);

                    sw.Stop();
                    report.DurationMs = sw.ElapsedMilliseconds;
                    report.EstimatedResultBytes = fieldResultBytes;
                    report.PeakEstimatedMemoryBytes = report.EstimatedInputBytes + fieldResultBytes;
                    return new QueryJsonExecutionOutcome { Json = fieldBuffer.WrittenSpan.ToArray(), Report = report };
                }
            }

            var read = e.TryReadSeriesDescending(
                sourceDb,
                sourceRp,
                q.Measurement!,
                tagsCanonical,
                q.MinTimeNs,
                q.MaxTimeNs,
                requestedFields,
                readLimit,
                token);
            if (read is null)
                return null;
            var points = read.Points;
            report.UsedStreamingRawSelect = true;
            ApplyRawReadReport(report, read);

            var cols = new List<string>(1 + fields.Count) { "time" };
            cols.AddRange(MapRawColumnNames(q, fields));

            var resultBytes = EstimateRawSeriesShellBytes(resultMeasurement, cols);
            report.ScannedPoints = points.Count;
            report.EstimatedInputBytes = EstimatePointsBytes(points);

            var buffer = new System.Buffers.ArrayBufferWriter<byte>();
            using (var writer = new System.Text.Json.Utf8JsonWriter(buffer))
                WriteRawJsonResponse(writer, resultMeasurement, seriesTags, cols, fields, points, offset, rowLimit ?? int.MaxValue, epochDivisor, report, ref resultBytes);

            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            report.EstimatedResultBytes = resultBytes;
            report.PeakEstimatedMemoryBytes = report.EstimatedInputBytes + resultBytes;
            return new QueryJsonExecutionOutcome { Json = buffer.WrittenSpan.ToArray(), Report = report };
        }
        catch (OperationCanceledException) when (_maxQueryDurationMs > 0 && !cancellationToken.IsCancellationRequested)
        {
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            report.TimedOut = true;
            report.Error = $"query timed out after {_maxQueryDurationMs} ms";
            return ErrorJsonOutcome(report);
        }
        catch (OperationCanceledException)
        {
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            report.Canceled = true;
            report.Error = "query canceled";
            return ErrorJsonOutcome(report);
        }
        catch (Exception ex)
        {
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            report.Error = ex.Message;
            return ErrorJsonOutcome(report);
        }
    }

    public QueryChunkedExecutionOutcome ExecuteChunkedWithReport(TsdbEngine e, string? db, string q, int chunkSize, CancellationToken cancellationToken = default, IReadOnlyDictionary<string, System.Text.Json.JsonElement>? queryParams = null)
    {
        var report = new QueryExecutionReport();
        var safeChunkSize = Math.Max(1, chunkSize);
        ParsedQuery? parsed;
        try { parsed = ParseAndBind(q, queryParams); }
        catch (Exception ex)
        {
            // Report parse errors eagerly so the caller can send a clean error response before the
            // chunked body starts; deferring them into the lazy enumeration would corrupt the stream.
            report.Error = ex.Message;
            return new QueryChunkedExecutionOutcome
            {
                Responses = [new QueryResponse { Results = [new QueryResult { StatementId = 0, Error = ex.Message }] }],
                Report = report,
                UsedStreamingRawSelect = false
            };
        }

        if (parsed != null && CanStreamRawSelect(parsed))
        {
            return new QueryChunkedExecutionOutcome
            {
                Responses = ExecuteStreamingRawSelect(e, db, q, parsed, safeChunkSize, report, cancellationToken),
                Report = report,
                UsedStreamingRawSelect = true
            };
        }

        return new QueryChunkedExecutionOutcome
        {
            Responses = ExecuteBufferedChunks(e, db, q, safeChunkSize, report, cancellationToken, queryParams),
            Report = report,
            UsedStreamingRawSelect = false
        };
    }

    public QueryExecutionOutcome ExecuteWithReport(TsdbEngine e, string? db, string q, CancellationToken cancellationToken = default, IReadOnlyDictionary<string, System.Text.Json.JsonElement>? queryParams = null, bool preserveEpochNanoseconds = false)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        var report = new QueryExecutionReport();
        using var timeoutCts = _maxQueryDurationMs > 0 ? new CancellationTokenSource(_maxQueryDurationMs) : null;
        using var linkedCts = timeoutCts != null
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token)
            : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var queryId = RegisterActiveQuery(q, db, linkedCts);
        var previousZone = t_timeZone.Value;
        try
        {
            var token = linkedCts.Token;

            var parsed = ParseAndBind(q, queryParams);
            t_timeZone.Value = ResolveTimeZone(parsed.GroupByTimeZone);
            using var segmentRead = parsed.Kind == QueryKind.Select
                || (parsed.Kind == QueryKind.Explain && parsed.ExplainAnalyze)
                ? AcquireEntryRead(e, token) : null;
            QueryResponse response;
            if (CanStreamRawSelectResponse(e, db, parsed))
            {
                response = ExecuteStreamingRawSelectResponse(e, db, parsed, report, token);
                if (!preserveEpochNanoseconds) FormatTimeColumns(response.Results[0].Series);
            }
            else
            {
                response = new QueryResponse
                {
                    Results = [new QueryResult { StatementId = 0, Series = Run(e, db, parsed, token, report, formatTimeColumns: !preserveEpochNanoseconds) }]
                };
            }
            report.RowsReturned = CountRows(response);
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            return new QueryExecutionOutcome { Response = response, Report = report };
        }
        catch (OperationCanceledException) when (timeoutCts?.IsCancellationRequested == true)
        {
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            report.TimedOut = true;
            report.Error = $"query timed out after {_maxQueryDurationMs} ms";
            return new QueryExecutionOutcome
            {
                Response = new QueryResponse
                {
                    Results = [new QueryResult { StatementId = 0, Error = report.Error }]
                },
                Report = report
            };
        }
        catch (OperationCanceledException)
        {
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            report.Canceled = true;
            report.Error = "query canceled";
            return new QueryExecutionOutcome
            {
                Response = new QueryResponse
                {
                    Results = [new QueryResult { StatementId = 0, Error = report.Error }]
                },
                Report = report
            };
        }
        catch (Exception ex)
        {
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
            report.Error = ex.Message;
            return new QueryExecutionOutcome
            {
                Response = new QueryResponse
                {
                    Results = [new QueryResult { StatementId = 0, Error = ex.Message }]
                },
                Report = report
            };
        }
        finally
        {
            t_timeZone.Value = previousZone;
            UnregisterActiveQuery(queryId);
        }
    }

    IEnumerable<QueryResponse> ExecuteBufferedChunks(TsdbEngine e, string? db, string q, int chunkSize, QueryExecutionReport report, CancellationToken cancellationToken, IReadOnlyDictionary<string, System.Text.Json.JsonElement>? queryParams = null)
    {
        var outcome = ExecuteWithReport(e, db, q, cancellationToken, queryParams);
        CopyReport(outcome.Report, report);
        foreach (var chunk in ChunkResponse(outcome.Response, chunkSize))
            yield return chunk;
    }

    QueryResponse ExecuteStreamingRawSelectResponse(TsdbEngine e, string? db, ParsedQuery q, QueryExecutionReport report, CancellationToken cancellationToken)
    {
        report.UsedStreamingRawSelect = true;
        var rows = new List<List<object?>>();
        QuerySeries? firstSeries = null;
        foreach (var chunk in StreamRawSelectChunks(e, db, q, chunkSize: 4096, report, cancellationToken))
        {
            var series = chunk.Results[0].Series![0];
            firstSeries ??= new QuerySeries { Name = series.Name, Columns = [.. series.Columns], Values = rows };
            rows.AddRange(series.Values);
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, report.EstimatedInputBytes + report.EstimatedResultBytes);
        }

        firstSeries ??= new QuerySeries { Name = q.Measurement ?? "", Columns = ["time"], Values = rows };
        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, report.EstimatedResultBytes);
        EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
        return new QueryResponse { Results = [new QueryResult { StatementId = 0, Series = [firstSeries] }] };
    }

    IEnumerable<QueryResponse> ExecuteStreamingRawSelect(TsdbEngine e, string? db, string queryText, ParsedQuery q, int chunkSize, QueryExecutionReport report, CancellationToken cancellationToken)
    {
        report.UsedStreamingRawSelect = true;
        var sw = System.Diagnostics.Stopwatch.StartNew();
        using var timeoutCts = _maxQueryDurationMs > 0 ? new CancellationTokenSource(_maxQueryDurationMs) : null;
        using var linkedCts = timeoutCts != null
            ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token)
            : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var queryId = RegisterActiveQuery(queryText, db, linkedCts);
        using var enumerator = StreamRawSelectChunks(e, db, q, chunkSize, report, linkedCts.Token, independentEntry: true).GetEnumerator();

        try
        {
            while (true)
            {
                QueryResponse? current = null;
                QueryResponse? error = null;
                var done = false;
                try
                {
                    if (enumerator.MoveNext())
                        current = enumerator.Current;
                    else
                        done = true;
                }
                catch (OperationCanceledException) when (timeoutCts?.IsCancellationRequested == true)
                {
                    report.TimedOut = true;
                    report.Error = $"query timed out after {_maxQueryDurationMs} ms";
                    error = ErrorChunk(report.Error);
                }
                catch (OperationCanceledException)
                {
                    report.Canceled = true;
                    report.Error = "query canceled";
                    error = ErrorChunk(report.Error);
                }
                catch (Exception ex)
                {
                    report.Error = ex.Message;
                    error = ErrorChunk(ex.Message);
                }

                if (error != null)
                {
                    yield return error;
                    yield break;
                }

                if (done)
                    yield break;

                FormatTimeColumns(current!.Results[0].Series);
                yield return current!;
            }
        }
        finally
        {
            UnregisterActiveQuery(queryId);
            sw.Stop();
            report.DurationMs = sw.ElapsedMilliseconds;
        }
    }

    IEnumerable<QueryResponse> StreamRawSelectChunks(TsdbEngine e, string? db, ParsedQuery q, int chunkSize, QueryExecutionReport report, CancellationToken cancellationToken,
        bool independentEntry = false)
    {
        using var segmentRead = independentEntry ? AcquireEntryRead(e, cancellationToken) : e.AcquireSegmentRead(cancellationToken);
        Req(q.SourceDatabase ?? db);
        var sourceDb = q.SourceDatabase ?? db!;
        var sourceRp = q.SourceRpName ?? e.GetDefaultRpName(sourceDb);
        var retentionMin = e.GetRetentionCutoffNs(sourceDb, sourceRp);
        if (retentionMin.HasValue && (!q.MinTimeNs.HasValue || q.MinTimeNs.Value < retentionMin.Value))
            q = q with { MinTimeNs = retentionMin.Value };
        var resultMeasurement = ResolveResultMeasurementName(q);
        var requestedFields = BuildRequestedFields(q);
        var seriesFilter = BuildSeriesFilter(e, sourceDb, q, report);
        var fields = ResolveRawFields(e, sourceDb, q, requestedFields);
        var tags = ResolveRawTags(e, sourceDb, q.Measurement);
        var fieldColumns = MapRawColumnNames(q, fields);
        for (var i = fields.Count - 1; i >= 0; i--)
        {
            if (!tags.Contains(fields[i], StringComparer.Ordinal)) continue;
            fields.RemoveAt(i);
            fieldColumns.RemoveAt(i);
        }
        var cols = new List<string> { "time" };
        cols.AddRange(tags);
        cols.AddRange(fieldColumns);

        var offset = Math.Max(0, q.Offset ?? 0);
        var rowLimit = EffectiveRowLimit(q);
        var skipped = 0;
        var emitted = 0;
        var scanned = 0;
        var chunkRows = new List<List<object?>>(chunkSize);
        long chunkBytes = EstimateRawSeriesShellBytes(resultMeasurement, cols);

        foreach (var point in e.EnumeratePoints(sourceDb, sourceRp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, requestedFields, seriesFilter, q.FieldFilters, cancellationToken))
        {
            cancellationToken.ThrowIfCancellationRequested();
            scanned++;
            EnsureQueryPointLimit(scanned);
            report.ScannedPoints = scanned;
            report.EstimatedInputBytes += EstimatePointBytes(point);

            if (!PassesTagFilters(point, q) || !MatchesFieldFilters(point, q.FieldFilters))
                continue;

            if (skipped < offset)
            {
                skipped++;
                continue;
            }

            if (rowLimit.HasValue && emitted >= rowLimit.Value)
                break;

            var row = BuildRawRow(point, tags, fields);
            chunkRows.Add(row);
            emitted++;
            report.RowsReturned = emitted;
            var rowBytes = 16 + row.Sum(EstimateObjectBytes);
            report.EstimatedResultBytes += rowBytes;
            chunkBytes += rowBytes;
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, chunkBytes);
            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);

            if (chunkRows.Count >= chunkSize)
            {
                yield return RawChunk(resultMeasurement, cols, chunkRows);
                chunkRows = new List<List<object?>>(chunkSize);
                chunkBytes = EstimateRawSeriesShellBytes(resultMeasurement, cols);
            }
        }

        if (chunkRows.Count > 0 || emitted == 0)
            yield return RawChunk(resultMeasurement, cols, chunkRows);
    }

    List<QuerySeries>? Run(TsdbEngine e, string? db, ParsedQuery q, CancellationToken cancellationToken, QueryExecutionReport report, int depth = 0, bool formatTimeColumns = true)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return q.Kind switch
        {
            QueryKind.CreateDatabase => CreateDatabase(e, q),
            QueryKind.ShowDatabases => [new() { Name = "databases", Columns = ["name"], Values = e.ListDatabases().Select(x => new List<object?> { x }).ToList() }],
            QueryKind.ShowMeasurements => ShowMeasurements(e, db, q),
            QueryKind.ShowFieldKeys => ShowFieldKeys(e, db, q),
            QueryKind.ShowTagKeys => ShowTagKeys(e, db, q),
            QueryKind.ShowTagValues => ShowTagValues(e, db, q),
            QueryKind.ShowSeries => ShowSeries(e, db, q),
            QueryKind.ShowSeriesCardinality => ShowSeriesCardinality(e, db, q),
            QueryKind.ShowMeasurementCardinality => ShowMeasurementCardinality(e, db),
            QueryKind.ShowTagValuesCardinality => ShowTagValuesCardinality(e, db, q),
            QueryKind.CreateRetentionPolicy => CreateRetentionPolicy(e, q),
            QueryKind.AlterRetentionPolicy => AlterRetentionPolicy(e, q),
            QueryKind.DropRetentionPolicy => DropRetentionPolicy(e, q),
            QueryKind.ShowRetentionPolicies => ShowRetentionPolicies(e, db, q),
            QueryKind.CreateContinuousQuery => CreateContinuousQuery(e, q),
            QueryKind.ShowContinuousQueries => ShowContinuousQueries(e, q),
            QueryKind.DropContinuousQuery => DropContinuousQuery(e, q),
            QueryKind.DropDatabase => DropDatabase(e, q),
            QueryKind.DropMeasurement => DropMeasurement(e, db, q),
            QueryKind.DropSeries => DropSeriesResult(e, db, q),
            QueryKind.DropShard => DropShard(e, q),
            QueryKind.Delete => DeleteResult(e, db, q),
            QueryKind.Select => formatTimeColumns
                ? FormatTimeColumns(Select(e, db, q, cancellationToken, report, depth))
                : Select(e, db, q, cancellationToken, report, depth),
            QueryKind.Explain => ExplainQuery(e, db, q, cancellationToken, report),
            QueryKind.ShowQueries => ShowQueries(),
            QueryKind.KillQuery => KillQueryResult(q),
            QueryKind.ShowShards => ShowShards(e, q),
            QueryKind.ShowShardGroups => ShowShardGroups(e, q),
            QueryKind.ShowStats => ShowStats(e, db, q),
            QueryKind.ShowDiagnostics => ShowDiagnostics(e, db),
            QueryKind.ShowTagKeyCardinality => ShowTagKeyCardinality(e, db, q),
            QueryKind.ShowFieldKeyCardinality => ShowFieldKeyCardinality(e, db, q),
            _ => throw new NotSupportedException()
        };
    }

    List<QuerySeries>? CreateDatabase(TsdbEngine e, ParsedQuery q)
    {
        if (q.RpDurationNs.HasValue || q.ShardDurationNs.HasValue || q.ShardReplication.HasValue || !string.IsNullOrEmpty(q.ShardGroupName))
        {
            e.CreateDatabaseWithRp(q.Database!, q.RpDurationNs ?? 0, q.ShardDurationNs ?? 0,
                q.ShardReplication ?? 1, q.ShardGroupName ?? "autogen");
        }
        else
        {
            e.CreateDatabase(q.Database!);
        }
        return null;
    }

    List<QuerySeries>? ShowMeasurements(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        var measurements = e.ListMeasurements(db!);
        // Apply WITH MEASUREMENT filter
        if (!string.IsNullOrEmpty(q.MeasurementFilter))
        {
            if (q.MeasurementFilterIsRegex)
                measurements = measurements.Where(m => Regex.IsMatch(m, q.MeasurementFilter)).ToList();
            else
                measurements = measurements.Where(m => m.Equals(q.MeasurementFilter, StringComparison.Ordinal)).ToList();
        }
        if (HasTagFilters(q))
            measurements = measurements.Where(m => e.ListSeries(db!, m).Any(series => PassesTagFilters(ParseTagsCanonical(series), q))).ToList();
        measurements = ApplyShowWindow(measurements, q);
        return [new() { Name = "measurements", Columns = ["name"], Values = measurements.Select(x => new List<object?> { x }).ToList() }];
    }

    static List<T> ApplyShowWindow<T>(IEnumerable<T> items, ParsedQuery q)
    {
        if (q.Offset.HasValue) items = items.Skip(Math.Max(0, q.Offset.Value));
        if (q.Limit.HasValue) items = items.Take(Math.Max(0, q.Limit.Value));
        return items.ToList();
    }

    List<QuerySeries>? ShowFieldKeys(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        return [new()
        {
            Name = q.Measurement ?? "fieldKeys",
            Columns = ["fieldKey", "fieldType"],
            Values = e.ListFieldKeys(db!, q.Measurement).Select(x => new List<object?> { x.Field, x.Kind.ToString().ToLowerInvariant() }).ToList()
        }];
    }

    List<QuerySeries>? ShowTagKeys(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        var keys = new SortedSet<string>(StringComparer.Ordinal);
        foreach (var meas in ResolveFilteredMeasurements(e, db!, q))
        {
            var seriesList = e.ListSeries(db!, meas);
            if (HasTagFilters(q) && !seriesList.Any(series => PassesTagFilters(ParseTagsCanonical(series), q)))
                continue;
            foreach (var key in e.ListTagKeys(db!, meas))
                keys.Add(key);
        }
        return [new() { Name = q.Measurement ?? "tagKeys", Columns = ["tagKey"], Values = ApplyShowWindow(keys, q).Select(x => new List<object?> { x }).ToList() }];
    }

    List<QuerySeries>? ShowTagValues(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        // WITH KEY = "k" selects one key; WITH KEY =~ /regex/ selects every matching key.
        var keys = q.TagKeyRegex != null
            ? e.ListTagKeys(db!, q.Measurement)
                .Where(k => Regex.IsMatch(k, q.TagKeyRegex))
                .Order(StringComparer.Ordinal)
                .ToList()
            : [q.TagKey ?? ""];
        var rows = new List<List<object?>>();
        foreach (var key in keys)
        {
            var values = e.ListSeries(db!, q.Measurement)
                .Select(ParseTagsCanonical)
                .Where(tags => PassesTagFilters(tags, q) && tags.ContainsKey(key))
                .Select(tags => tags[key])
                .Distinct()
                .OrderBy(value => value, StringComparer.Ordinal);
            rows.AddRange(values.Select(value => new List<object?> { key, value }));
        }
        return [new()
        {
            Name = q.Measurement ?? "tagValues",
            Columns = ["key", "value"],
            Values = ApplyShowWindow(rows, q)
        }];
    }

    List<QuerySeries>? ShowSeries(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        var rows = new List<List<object?>>();
        foreach (var meas in ResolveFilteredMeasurements(e, db!, q))
        {
            foreach (var series in e.ListSeries(db!, meas))
            {
                if (HasTagFilters(q) && !PassesTagFilters(ParseTagsCanonical(series), q))
                    continue;
                rows.Add([FormatSeriesKey(meas, series)]);
            }
        }
        return [new() { Name = "series", Columns = ["key"], Values = ApplyShowWindow(rows, q) }];
    }

    /// <summary>
    /// Resolve the measurement list for SHOW SERIES / SHOW TAG KEYS: an explicit FROM wins,
    /// otherwise apply WITH MEASUREMENT regex/exact filtering over all measurements.
    /// </summary>
    IReadOnlyList<string> ResolveFilteredMeasurements(TsdbEngine e, string db, ParsedQuery q)
    {
        if (!string.IsNullOrEmpty(q.Measurement))
            return [q.Measurement];
        var measurements = e.ListMeasurements(db);
        if (string.IsNullOrEmpty(q.MeasurementFilter))
            return measurements;
        return q.MeasurementFilterIsRegex
            ? measurements.Where(m => Regex.IsMatch(m, q.MeasurementFilter)).ToList()
            : measurements.Where(m => m.Equals(q.MeasurementFilter, StringComparison.Ordinal)).ToList();
    }

    List<QuerySeries>? ShowSeriesCardinality(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        return [new() { Name = "series cardinality", Columns = ["count"], Values = [new List<object?> { e.ListSeries(db!, q.Measurement).Count }] }];
    }

    List<QuerySeries>? ShowMeasurementCardinality(TsdbEngine e, string? db)
    {
        Req(db);
        return [new() { Name = "measurement cardinality", Columns = ["count"], Values = [new List<object?> { e.GetMeasurementCardinality(db!) }] }];
    }

    List<QuerySeries>? ShowTagValuesCardinality(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        return [new() { Name = "tag values cardinality", Columns = ["count"], Values = [new List<object?> { e.GetTagValueCardinality(db!, q.Measurement, q.TagKey) }] }];
    }

    List<QuerySeries>? CreateRetentionPolicy(TsdbEngine e, ParsedQuery q)
    {
        Req(q.Database);
        IdentifierValidator.ValidateRetentionPolicyName(q.RpName);
        e.CreateDatabase(q.Database!);
        e.Meta.CreateRetentionPolicy(q.Database!, q.RpName!, q.RpDurationNs ?? 0, q.RpDefault ?? false);
        return null;
    }

    List<QuerySeries>? AlterRetentionPolicy(TsdbEngine e, ParsedQuery q)
    {
        Req(q.Database);
        e.Meta.AlterRetentionPolicy(q.Database!, q.RpName!, q.RpDurationNs, q.RpDefault);
        return null;
    }

    List<QuerySeries>? DropRetentionPolicy(TsdbEngine e, ParsedQuery q)
    {
        Req(q.Database);
        IdentifierValidator.ValidateRetentionPolicyName(q.RpName);
        if (!e.DropRetentionPolicy(q.Database!, q.RpName!))
            throw new InvalidOperationException($"retention policy not found: {q.RpName}");
        return null;
    }

    List<QuerySeries>? ShowRetentionPolicies(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(q.Database ?? db);
        var rpList = e.Meta.ListRetentionPolicies(q.Database ?? db!);
        return [new()
        {
            Name = "retention policies",
            Columns = ["name", "duration", "replicaN", "default"],
            Values = rpList.Select(r => new List<object?> { r.Name, FormatDuration(r.DurationNs), r.Replication, r.IsDefault }).ToList()
        }];
    }

    List<QuerySeries>? ShowShards(TsdbEngine e, ParsedQuery q)
    {
        var databases = string.IsNullOrEmpty(q.Database)
            ? e.ListDatabases()
            : [q.Database!];
        var rows = new List<List<object?>>();
        foreach (var db in databases)
        {
            var allShards = e.Meta.GetAllShards(db);
            foreach (var (rp, shard) in allShards)
            {
                rows.Add(new() { db, rp, (long)shard.Id, shard.SegmentFiles.Count, FormatTime(shard.StartTimeNs), FormatTime(shard.EndTimeNs) });
            }
        }
        return [new() { Name = "shards", Columns = ["database", "retention_policy", "shard_id", "num_segments", "start_time", "end_time"], Values = rows }];
    }

    List<QuerySeries>? ShowShardGroups(TsdbEngine e, ParsedQuery q)
    {
        var databases = string.IsNullOrEmpty(q.Database)
            ? e.ListDatabases()
            : [q.Database!];
        var rows = new List<List<object?>>();
        foreach (var db in databases)
        {
            var allShards = e.Meta.GetAllShards(db);
            foreach (var (rp, shard) in allShards)
            {
                rows.Add(new() { db, rp, (long)shard.Id, FormatTime(shard.StartTimeNs), FormatTime(shard.EndTimeNs) });
            }
        }
        return [new() { Name = "shard groups", Columns = ["database", "retention_policy", "shard_group_id", "start_time", "end_time"], Values = rows }];
    }

    List<QuerySeries>? ShowStats(TsdbEngine e, string? db, ParsedQuery q)
    {
        var target = q.StatsTarget;
        if (string.IsNullOrEmpty(target))
        {
            // Global stats
            var rows = new List<List<object?>>
            {
                new() { "databases", (long)e.ListDatabases().Count },
            };
            if (!string.IsNullOrEmpty(db))
            {
                rows.Add(new() { "measurements", (long)e.ListMeasurements(db!).Count });
                rows.Add(new() { "series", e.ListMeasurements(db!).Sum(measurement => (long)e.ListSeries(db!, measurement).Count) });
            }
            return [new() { Name = "stats", Columns = ["stat", "value"], Values = rows }];
        }

        if (target.Equals("runtime", StringComparison.OrdinalIgnoreCase))
        {
            var rows = new List<List<object?>>
            {
                new() { "heap_bytes", GC.GetTotalMemory(false) },
                new() { "gen0_collections", (long)GC.CollectionCount(0) },
                new() { "gen1_collections", (long)GC.CollectionCount(1) },
                new() { "gen2_collections", (long)GC.CollectionCount(2) }
            };
            return [new() { Name = "runtime", Columns = ["stat", "value"], Values = rows }];
        }

        if (target.Equals("indexes", StringComparison.OrdinalIgnoreCase))
        {
            var databases = string.IsNullOrEmpty(db) ? e.ListDatabases() : [db!];
            var rows = databases.SelectMany(database => new List<List<object?>>
            {
                new() { $"{database}:measurements", (long)e.ListMeasurements(database).Count },
                new() { $"{database}:series", e.ListMeasurements(database).Sum(measurement => (long)e.ListSeries(database, measurement).Count) },
                new() { $"{database}:tag_keys", (long)e.ListTagKeys(database, null).Count },
                new() { $"{database}:field_keys", (long)e.ListFieldKeys(database, null).Select(field => field.Field).Distinct(StringComparer.Ordinal).Count() }
            }).ToList();
            return [new() { Name = "indexes", Columns = ["stat", "value"], Values = rows }];
        }

        // Per-measurement stats
        Req(db);
        var meas = target;
        if (!e.ListMeasurements(db!).Any(name => string.Equals(name, meas, StringComparison.Ordinal)))
            throw new InvalidOperationException($"measurement not found: {meas}");
        var fieldKeys = e.ListFieldKeys(db!, meas);
        var tagKeys = e.ListTagKeys(db!, meas);
        var series = e.ListSeries(db!, meas).Count;
        var rows2 = new List<List<object?>>
        {
            new() { "measurement", meas },
            new() { "field_keys", (long)fieldKeys.Count },
            new() { "tag_keys", (long)tagKeys.Count },
            new() { "series_count", (long)series },
        };
        foreach (var fk in fieldKeys)
            rows2.Add(new() { $"field:{fk.Field}", fk.Kind.ToString().ToLowerInvariant() });
        foreach (var tk in tagKeys)
            rows2.Add(new() { $"tag:{tk}", "" });
        return [new() { Name = $"stats_{meas}", Columns = ["stat", "value"], Values = rows2 }];
    }

    List<QuerySeries>? ShowDiagnostics(TsdbEngine e, string? db)
    {
        var rows = new List<List<object?>>();
        rows.Add(new() { "version", "MiniInflux.NET10" });
        rows.Add(new() { "data_dir", e.RootPath });
        rows.Add(new() { "databases", (long)e.ListDatabases().Count });
        if (!string.IsNullOrEmpty(db))
        {
            rows.Add(new() { "current_database", db! });
            rows.Add(new() { "measurements", (long)e.ListMeasurements(db!).Count });
            rows.Add(new() { "series", e.ListMeasurements(db!).Sum(measurement => (long)e.ListSeries(db!, measurement).Count) });
            rows.Add(new() { "default_rp", e.GetDefaultRpName(db!) });
        }
        using var process = System.Diagnostics.Process.GetCurrentProcess();
        rows.Add(new() { "uptime_ms", (long)(DateTime.UtcNow - process.StartTime.ToUniversalTime()).TotalMilliseconds });
        rows.Add(new() { "dotnet_runtime", Environment.Version.ToString() });
        rows.Add(new() { "processor_count", (long)Environment.ProcessorCount });
        rows.Add(new() { "gc_total_memory_mb", Math.Round(GC.GetTotalMemory(false) / 1024.0 / 1024.0, 2) });
        rows.Add(new() { "gc_gen0", (long)GC.CollectionCount(0) });
        rows.Add(new() { "gc_gen1", (long)GC.CollectionCount(1) });
        rows.Add(new() { "gc_gen2", (long)GC.CollectionCount(2) });
        return [new() { Name = "diagnostics", Columns = ["key", "value"], Values = rows }];
    }

    List<QuerySeries>? ShowTagKeyCardinality(TsdbEngine e, string? db, ParsedQuery q)
    {
        var targetDb = q.Database ?? db;
        Req(targetDb);
        var tagKeys = e.ListTagKeys(targetDb!, q.Measurement);
        return [new() { Name = "tag key cardinality", Columns = ["count"], Values = [new List<object?> { (long)tagKeys.Count }] }];
    }

    List<QuerySeries>? ShowFieldKeyCardinality(TsdbEngine e, string? db, ParsedQuery q)
    {
        var targetDb = q.Database ?? db;
        Req(targetDb);
        var fieldKeyCount = e.ListFieldKeys(targetDb!, q.Measurement)
            .Select(field => field.Field)
            .Distinct(StringComparer.Ordinal)
            .LongCount();
        return [new() { Name = "field key cardinality", Columns = ["count"], Values = [new List<object?> { fieldKeyCount }] }];
    }

    static string FormatTime(long ns) => ns == 0 ? "" : Time(ns);

    List<QuerySeries>? CreateContinuousQuery(TsdbEngine e, ParsedQuery q)
    {
        Req(q.Database);
        Req(q.ContinuousQueryName);
        Req(q.ContinuousQueryText);

        var parsedSelect = InfluxQlParser.Parse(q.ContinuousQueryText!);
        if (parsedSelect.Kind != QueryKind.Select)
            throw new NotSupportedException("continuous query body must be a SELECT statement");
        if (string.IsNullOrWhiteSpace(parsedSelect.IntoTarget))
            throw new NotSupportedException("continuous query requires SELECT ... INTO ...");
        if (!parsedSelect.GroupByNs.HasValue)
            throw new NotSupportedException("continuous query requires GROUP BY time(...)");

        var cadence = q.ContinuousQueryEveryNs ?? parsedSelect.GroupByNs.Value;
        if (cadence <= 0)
            throw new NotSupportedException("continuous query cadence must be positive");
        if (q.ContinuousQueryForNs.HasValue && q.ContinuousQueryForNs.Value > 0)
        {
            if (q.ContinuousQueryForNs.Value < parsedSelect.GroupByNs.Value)
                throw new NotSupportedException("continuous query RESAMPLE FOR must be greater than or equal to GROUP BY time(...)");
            if (q.ContinuousQueryForNs.Value < cadence)
                throw new NotSupportedException("continuous query RESAMPLE FOR must be greater than or equal to RESAMPLE EVERY");
        }

        e.CreateDatabase(q.Database!);
        e.Meta.SaveContinuousQuery(q.Database!, new ContinuousQueryInfo
        {
            Name = q.ContinuousQueryName!,
            Database = q.Database!,
            QueryText = q.ContinuousQueryText!,
            EveryNs = cadence,
            ForNs = q.ContinuousQueryForNs ?? 0,
            RecomputeRecentBuckets = q.ContinuousQueryRecomputeRecentBuckets ?? 0
        });
        return null;
    }

    List<QuerySeries>? ShowContinuousQueries(TsdbEngine e, ParsedQuery q)
    {
        var rows = e.Meta.ListContinuousQueries(q.Database)
            .Select(cq => new List<object?>
            {
                cq.Database,
                cq.Name,
                cq.QueryText,
                FormatDuration(cq.EveryNs),
                cq.ForNs > 0 ? FormatDuration(cq.ForNs) : null,
                cq.RecomputeRecentBuckets > 0 ? cq.RecomputeRecentBuckets : null,
                cq.LastCompletedBucketStartNs == long.MinValue ? null : Time(cq.LastCompletedBucketStartNs)
            })
            .ToList();
        return [new()
        {
            Name = "continuous queries",
            Columns = ["database", "name", "query", "every", "for", "recomputeRecentBuckets", "lastRun"],
            Values = rows
        }];
    }

    List<QuerySeries>? DropContinuousQuery(TsdbEngine e, ParsedQuery q)
    {
        Req(q.Database);
        Req(q.ContinuousQueryName);
        e.Meta.RemoveContinuousQuery(q.Database!, q.ContinuousQueryName!);
        return null;
    }

    List<QuerySeries>? DropDatabase(TsdbEngine e, ParsedQuery q)
    {
        Req(q.Database);
        e.DropDatabase(q.Database!);
        return null;
    }

    List<QuerySeries>? DropMeasurement(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        e.DropMeasurement(db!, q.Measurement!);
        return null;
    }

    List<QuerySeries>? DropSeriesResult(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        DropSeries(e, db!, q);
        return null;
    }

    List<QuerySeries>? DropShard(TsdbEngine e, ParsedQuery q)
    {
        var shardId = q.Limit ?? 0;
        if (!e.DropShard(shardId))
            throw new InvalidOperationException($"shard not found: {shardId}");
        return null;
    }

    List<QuerySeries>? DeleteResult(TsdbEngine e, string? db, ParsedQuery q)
    {
        Req(db);
        Delete(e, db!, q);
        return null;
    }

    List<QuerySeries> Select(TsdbEngine e, string? db, ParsedQuery q, CancellationToken cancellationToken, QueryExecutionReport report, int depth = 0)
    {
        Req(q.SourceDatabase ?? db);
        var sourceDb = q.SourceDatabase ?? db!;
        var sourceRp = q.SourceRpName ?? e.GetDefaultRpName(sourceDb);
        var retentionMin = e.GetRetentionCutoffNs(sourceDb, sourceRp);
        if (retentionMin.HasValue && (!q.MinTimeNs.HasValue || q.MinTimeNs.Value < retentionMin.Value))
            q = q with { MinTimeNs = retentionMin.Value };
        var resultMeasurement = ResolveResultMeasurementName(q);
        q = ExpandCountStar(e, sourceDb, q);
        ValidateSelectSemantics(q);
        HashSet<string>? requestedFields = null;
        if (q.Select.Count > 0 && !(q.Select.Count == 1 && q.Select[0].Field == "*"))
            requestedFields = new HashSet<string>(q.Select.Select(x => x.Field), StringComparer.Ordinal);
        if (requestedFields != null)
            foreach (var filter in q.FieldFilters)
                requestedFields.Add(filter.Field);

        List<Point> pts;
        var pointsAreDescending = false;
        var tagFiltersApplied = false;
        var filtersMayChangePoints = true;
        if (q.Subquery != null)
        {
            if (depth >= QueryPermission.MaxSubqueryDepth)
                throw new NotSupportedException($"subquery nesting exceeds the maximum depth of {QueryPermission.MaxSubqueryDepth}");
            var innerSeries = Run(e, db, q.Subquery, cancellationToken, report, depth + 1) ?? [];
            pts = MaterializeSubqueryPoints(innerSeries);
            EnsureQueryPointLimit(pts.Count);
            var materializedPointBytes = EstimatePointsBytes(pts);
            var innerSeriesBytes = EstimateQuerySeriesBytes(innerSeries);
            report.EstimatedInputBytes = Math.Max(report.EstimatedInputBytes, materializedPointBytes);
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, innerSeriesBytes + materializedPointBytes);
            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
        }
        else
        {
            var seriesFilter = BuildSeriesFilter(e, sourceDb, q, report);
            var lvcResult = TryServeFromLastValueCache(e, sourceDb, sourceRp, q, seriesFilter, report, cancellationToken);
            if (lvcResult != null)
            {
                var lvcBytes = EstimateQuerySeriesBytes(lvcResult);
                report.EstimatedResultBytes = lvcBytes;
                report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, report.EstimatedInputBytes + lvcBytes);
                EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                if (!string.IsNullOrWhiteSpace(q.IntoTarget))
                {
                    var selectIntoBytes = EstimateSelectIntoPointBytes(e, sourceDb, q, lvcResult);
                    report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, lvcBytes + selectIntoBytes);
                    EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                    return SelectIntoResult(e, sourceDb, q, lvcResult, report);
                }
                return lvcResult;
            }
            if (!q.GroupByNs.HasValue && q.Select.Any(s => s.Func != ""))
            {
                var pushedDown = q.GroupByTags.Count == 0
                    ? TrySelectFunctionsWithPushdown(e, sourceDb, sourceRp, q, requestedFields, seriesFilter, cancellationToken, report)
                    : TryGroupByTagFunctionsWithPushdown(e, sourceDb, sourceRp, q, requestedFields, seriesFilter, cancellationToken, report, resultMeasurement);
                if (pushedDown != null)
                {
                    var resultBytes = EstimateQuerySeriesBytes(pushedDown);
                    report.EstimatedResultBytes = resultBytes;
                    report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, report.EstimatedInputBytes + resultBytes);
                    EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                    if (!string.IsNullOrWhiteSpace(q.IntoTarget))
                    {
                        var selectIntoBytes = EstimateSelectIntoPointBytes(e, sourceDb, q, pushedDown);
                        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, resultBytes + selectIntoBytes);
                        EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                        return SelectIntoResult(e, sourceDb, q, pushedDown, report);
                    }
                    return pushedDown;
                }

                // Fast count fallback: read only timestamps from segments, skip value-block decoding.
                // This avoids the expensive ReadAllPoints path when the metadata pushdown fails due
                // to overlapping segments, missing stats, or buffered-point conflicts.
                if (q.GroupByTags.Count == 0 && !q.GroupByAllTags)
                {
                    var fastCount = TryFastCountFallback(e, sourceDb, sourceRp, q, requestedFields, seriesFilter, cancellationToken, report);
                    if (fastCount != null)
                    {
                        var resultBytes = EstimateQuerySeriesBytes(fastCount);
                        report.EstimatedResultBytes = resultBytes;
                        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, report.EstimatedInputBytes + resultBytes);
                        EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                        if (!string.IsNullOrWhiteSpace(q.IntoTarget))
                        {
                            var selectIntoBytes = EstimateSelectIntoPointBytes(e, sourceDb, q, fastCount);
                            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, resultBytes + selectIntoBytes);
                            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                            return SelectIntoResult(e, sourceDb, q, fastCount, report);
                        }
                        return fastCount;
                    }
                }
            }

            var streamedAggregate = TryGroupByStreamingFunctions(e, sourceDb, sourceRp, q, requestedFields, seriesFilter, cancellationToken, report, resultMeasurement);
            if (streamedAggregate != null)
            {
                report.EstimatedResultBytes = EstimateQuerySeriesBytes(streamedAggregate);
                report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, report.EstimatedInputBytes + report.EstimatedResultBytes);
                EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                return streamedAggregate;
            }

            var projectedRaw = TryReadProjectedRaw(e, sourceDb, sourceRp, q, seriesFilter, cancellationToken, report, resultMeasurement);
            if (projectedRaw != null)
                return projectedRaw;

            var rawFieldResult = TryReadRawFieldDescending(e, sourceDb, sourceRp, q, requestedFields, seriesFilter, _maxResponseRows, cancellationToken, report, resultMeasurement);
            if (rawFieldResult != null)
                return rawFieldResult;

            var descendingRead = TryReadRawDescending(e, sourceDb, sourceRp, q, requestedFields, seriesFilter, _maxResponseRows, cancellationToken);
            if (descendingRead != null)
            {
                pts = descendingRead.Points;
                pointsAreDescending = true;
                tagFiltersApplied = true;
                filtersMayChangePoints = q.FieldFilters.Count != 0;
                report.UsedStreamingRawSelect = true;
                ApplyRawReadReport(report, descendingRead);
            }
            else
            {
                var ascendingRead = TryReadRawAscending(e, sourceDb, sourceRp, q, requestedFields, seriesFilter, _maxResponseRows, cancellationToken);
                if (ascendingRead != null)
                {
                    // pts must be ASC for the Skip/Take below; ReadAllPoints returns ascending, so
                    // pointsAreDescending stays false and the global read already honors the limit.
                    pts = ascendingRead.Points;
                    tagFiltersApplied = true;
                    report.UsedStreamingRawSelect = true;
                    ApplyRawReadReport(report, ascendingRead);
                }
                else
                {
                    // ponytail: push LIMIT down into ReadAllPoints so we never fully materialize every
                    // point across all segments before applying Skip/Take. Deduplication can only shrink
                    // the result set, so stopping once (offset + limit) points are gathered is safe —
                    // but per-point field filters also shrink the set and run AFTER this read
                    // (ApplyFieldFilters below), so the limit must not be pushed down while any field
                    // filter is present, otherwise matching points beyond the raw read budget would be
                    // silently dropped and the query could return fewer rows than LIMIT.
                    var readLimit = q.Limit.HasValue && q.FieldFilters.Count == 0 ? q.Offset + q.Limit.Value : (int?)null;
                    pts = e.ReadAllPoints(sourceDb, sourceRp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, requestedFields, seriesFilter, q.FieldFilters, cancellationToken, readLimit);
                }
            }
            EnsureQueryPointLimit(pts.Count);
            report.ScannedPoints += pts.Count;
            report.EstimatedInputBytes = EstimatePointsBytes(pts);
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, report.EstimatedInputBytes);
            EnsureQueryMemoryLimit(report.EstimatedInputBytes);
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (!tagFiltersApplied) pts = ApplyTagFilters(pts, q.TagFilters);
        if (!tagFiltersApplied && q.HasOrFilters) pts = ApplyOrTagFilters(pts, q.OrTagFilterGroups);
        cancellationToken.ThrowIfCancellationRequested();
        pts = ApplyFieldFilters(pts, q.FieldFilters);
        if (q.Desc && !pointsAreDescending) pts.Reverse();

        var filteredInputBytes = filtersMayChangePoints ? EstimatePointsBytes(pts) : report.EstimatedInputBytes;
        report.EstimatedInputBytes = Math.Max(report.EstimatedInputBytes, filteredInputBytes);
        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes);

        if (q.GroupByNs.HasValue || q.GroupByTags.Count > 0 || q.GroupByAllTags)
        {
            if (IsRawSelect(q))
            {
                var rawGrouped = RawGroupByTags(e, sourceDb, pts, q, resultMeasurement);
                var rawGroupedBytes = EstimateQuerySeriesBytes(rawGrouped);
                report.EstimatedResultBytes = rawGroupedBytes;
                report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + rawGroupedBytes);
                EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                if (!string.IsNullOrWhiteSpace(q.IntoTarget))
                {
                    var selectIntoBytes = EstimateSelectIntoPointBytes(e, sourceDb, q, rawGrouped);
                    report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + rawGroupedBytes + selectIntoBytes);
                    EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                    return SelectIntoResult(e, sourceDb, q, rawGrouped, report);
                }
                return rawGrouped;
            }

            var groupingStateBytes = EstimateGroupingStateBytes(pts, q.GroupByTags, q.GroupByAllTags, q.GroupByNs);
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + groupingStateBytes);
            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);

            // 并行聚合优化：对大数据集使用并行处理
            var aggregateResult = pts.Count > 10000 && (q.GroupByTags.Count > 0 || q.GroupByAllTags)
                ? AggGroupByParallel(pts, q, cancellationToken, resultMeasurement)
                : AggGroupBy(pts, q, cancellationToken, resultMeasurement);
                
            report.EstimatedResultBytes = EstimateQuerySeriesBytes(aggregateResult);
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + groupingStateBytes + report.EstimatedResultBytes);
            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
            if (!string.IsNullOrWhiteSpace(q.IntoTarget))
            {
                var selectIntoBytes = EstimateSelectIntoPointBytes(e, sourceDb, q, aggregateResult);
                report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + groupingStateBytes + report.EstimatedResultBytes + selectIntoBytes);
                EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                return SelectIntoResult(e, sourceDb, q, aggregateResult, report);
            }
            return aggregateResult;
        }

        if (q.Select.Any(s => s.Func != ""))
        {
            var functionStateBytes = EstimateFunctionStateBytes(pts, q.Select.Where(s => s.Func != "").ToList());
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + functionStateBytes);
            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);

            var functionResult = SelectFunctions(pts, q, cancellationToken, resultMeasurement);
            report.EstimatedResultBytes = EstimateQuerySeriesBytes(functionResult);
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + functionStateBytes + report.EstimatedResultBytes);
            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
            if (!string.IsNullOrWhiteSpace(q.IntoTarget))
            {
                var selectIntoBytes = EstimateSelectIntoPointBytes(e, sourceDb, q, functionResult);
                report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + functionStateBytes + report.EstimatedResultBytes + selectIntoBytes);
                EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
                return SelectIntoResult(e, sourceDb, q, functionResult, report);
            }
            return functionResult;
        }

        var rowLimit = EffectiveRowLimit(q);
        var distinctField = q.Select.SingleOrDefault(item => item.IsDistinct)?.Field;
        if (distinctField != null)
            pts = pts.DistinctBy(point => point.Fields.TryGetValue(distinctField, out var field)
                ? field.ToObject()
                : point.Tags.GetValueOrDefault(distinctField)).ToList();
        if (!pointsAreDescending || (q.Offset ?? 0) != 0)
        {
            var skippedPts = pts.Skip(q.Offset ?? 0);
            pts = (rowLimit.HasValue ? skippedPts.Take(rowLimit.Value) : skippedPts).ToList();
        }

        var isStar = q.Select.Count == 1 && q.Select[0].Field == "*";
        var fields = isStar
            ? pointsAreDescending
                ? ResolveRawFields(e, sourceDb, q, requestedFields)
                : pts.SelectMany(p => p.Fields.Keys).Distinct().Order().ToList()
            : q.Select.Select(x => x.Field).ToList();
        var tags = pointsAreDescending && pts.Count > 0
            ? pts[0].Tags.Keys.Order().ToList()
            : pts.SelectMany(p => p.Tags.Keys).Distinct().Order().ToList();
        // Raw SELECT columns use the item alias ("SELECT value AS v" => column "v"); the
        // field list stays alias-free so point lookup keeps working.
        var fieldColumns = MapRawColumnNames(q, fields);
        for (var i = fields.Count - 1; i >= 0; i--)
        {
            if (!tags.Contains(fields[i], StringComparer.Ordinal)) continue;
            fields.RemoveAt(i);
            fieldColumns.RemoveAt(i);
        }
        var cols = new List<string> { "time" };
        cols.AddRange(tags);
        cols.AddRange(fieldColumns);

        var vals = new List<List<object?>>(pts.Count);
        var rowCapacity = 1 + tags.Count + fields.Count;
        var rawResultBytes = EstimateRawSeriesShellBytes(resultMeasurement, cols);
        foreach (var p in pts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var row = new List<object?>(rowCapacity) { p.TimestampNs };
            foreach (var t in tags)
                row.Add(p.Tags.TryGetValue(t, out var v)
                    ? v
                    : p.Fields.TryGetValue(t, out var legacyTag) && legacyTag.Kind == FieldKind.String
                        ? legacyTag.String
                        : null);
            foreach (var f in fields) row.Add(p.Fields.TryGetValue(f, out var v) ? v.ToObject() : null);
            vals.Add(row);
            rawResultBytes += 32 + EstimateRowBytes(row);
        }

        EnsureWithinLimit(vals.Count);

        List<QuerySeries> rawResult = ApplySeriesWindow(
        [
            new()
            {
                Name = resultMeasurement,
                Columns = cols,
                Values = vals,
                TagColumns = new HashSet<string>(tags, StringComparer.Ordinal)
            }
        ], q.SeriesOffset, q.SeriesLimit);
        report.EstimatedResultBytes = rawResultBytes;
        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + report.EstimatedResultBytes);
        EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
        if (!string.IsNullOrWhiteSpace(q.IntoTarget))
        {
            var selectIntoBytes = EstimateSelectIntoPointBytes(e, sourceDb, q, rawResult);
            report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, filteredInputBytes + report.EstimatedResultBytes + selectIntoBytes);
            EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
            return SelectIntoResult(e, sourceDb, q, rawResult, report);
        }
        return rawResult;
    }

    List<QuerySeries>? TryReadProjectedRaw(TsdbEngine e, string db, string rp, ParsedQuery q,
        HashSet<string>? seriesFilter, CancellationToken ct, QueryExecutionReport report, string measurement)
    {
        // Preserve the existing LIMIT and descending plans. This targets a full,
        // ascending single-series history query (common when exporting trends).
        if (!CanStreamRawSelect(q) || q.Limit.HasValue || q.FieldFilters.Count != 0
            || seriesFilter?.Count != 1 || q.Select.Count != 1 || q.Select[0].Field == "*")
            return null;
        var field = q.Select[0].Field;
        var tags = ParseTagsCanonical(seriesFilter.First());
        if (tags.ContainsKey(field) || !PassesTagFilters(tags, q)) return null;
        var columns = e.TryReadDisjointFieldColumns(db, rp, q.Measurement!, field,
            q.MinTimeNs, q.MaxTimeNs, seriesFilter, ct);
        if (columns == null || columns.Count == 0) return null;

        var tagKeys = tags.Keys.Order().ToList();
        var names = new List<string> { "time" };
        names.AddRange(tagKeys);
        names.Add(q.Select[0].Alias);
        var rows = new List<List<object?>>();
        var offset = Math.Max(0, q.Offset ?? 0);
        var limit = EffectiveRowLimit(q);
        var scanned = 0;
        long resultBytes = EstimateRawSeriesShellBytes(measurement, names);
        var inputBytes = columns.Sum(c => 96L * c.Timestamps.Count + 256);
        foreach (var column in columns)
        {
            for (var i = 0; i < column.Timestamps.Count; i++)
            {
                ct.ThrowIfCancellationRequested();
                var ts = column.Timestamps[i];
                if (q.MinTimeNs.HasValue && ts < q.MinTimeNs.Value) continue;
                if (q.MaxTimeNs.HasValue && ts > q.MaxTimeNs.Value) break;
                EnsureQueryPointLimit(++scanned);
                if (scanned <= offset || (limit.HasValue && rows.Count >= limit.Value)) continue;
                var row = new List<object?>(names.Count) { ts };
                foreach (var tag in tagKeys) row.Add(tags[tag]);
                row.Add(column.Values[i].ToObject());
                rows.Add(row);
                resultBytes += 32 + EstimateRowBytes(row);
                EnsureQueryMemoryLimit(inputBytes + resultBytes);
            }
        }
        if (rows.Count == 0) return null;
        report.UsedStreamingRawSelect = true;
        report.UsedProjectedColumnScan = true;
        report.SegmentColumnsRead += columns.Count;
        report.ScannedPoints += scanned;
        report.EstimatedInputBytes = inputBytes;
        report.EstimatedResultBytes = resultBytes;
        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, inputBytes + resultBytes);
        return ApplySeriesWindow([new QuerySeries
        {
            Name = measurement, Columns = names, Values = rows,
            TagColumns = new HashSet<string>(tagKeys, StringComparer.Ordinal)
        }], q.SeriesOffset, q.SeriesLimit);
    }

    List<QuerySeries>? TryReadRawFieldDescending(TsdbEngine e, string sourceDb, string sourceRp, ParsedQuery q,
        HashSet<string>? requestedFields, HashSet<string>? seriesFilter, int maxResponseRows, CancellationToken cancellationToken,
        QueryExecutionReport report, string resultMeasurement)
    {
        if (!q.Desc
            || q.Subquery != null
            || q.GroupByNs.HasValue
            || q.Select.Any(s => !string.IsNullOrEmpty(s.Func))
            || q.Select.Any(s => s.IsDistinct)
            || !string.IsNullOrWhiteSpace(q.IntoTarget)
            || string.IsNullOrWhiteSpace(q.Measurement)
            || (seriesFilter == null && (q.TagFilters.Count != 0 || q.HasOrFilters))
            || q.FieldFilters.Count != 0)
            return null;

        var fields = ResolveRawFields(e, sourceDb, q, requestedFields);
        if (fields.Count == 0)
            return null;

        var series = seriesFilter ?? e.ListSeries(sourceDb, q.Measurement).ToHashSet(StringComparer.Ordinal);
        if (series.Count == 0)
            return null;

        var rowLimit = EffectiveRowLimit(maxResponseRows, q.Limit);
        var offset = Math.Max(0, q.Offset ?? 0);
        var readLimit = rowLimit.HasValue ? checked(offset + rowLimit.Value) : int.MaxValue;
        var tagKeys = ResolveRawTags(e, sourceDb, q.Measurement);
        var columns = new List<string> { "time" };
        columns.AddRange(tagKeys);
        columns.AddRange(fields);
        var rows = new List<(long Timestamp, List<object?> Row, string TagsCanonical)>();
        long resultBytes = EstimateRawSeriesShellBytes(resultMeasurement, columns);
        long inputBytes = 0;
        var scanned = 0;
        var segmentColumnsRead = 0;
        var pointsMaterialized = 0;
        var usedFallbackForSeries = false;
        var fieldSet = new HashSet<string>(fields, StringComparer.Ordinal);
        var groupedByTags = q.GroupByTags.Count > 0 || q.GroupByAllTags;
        var globalReadUsed = false;

        // Single-pass global descending read across all series. This walks segments newest-first
        // and stops once the limit is satisfied, avoiding the per-series scan and the full-scan
        // fallback that dominated high-cardinality "ORDER BY time DESC ... LIMIT n" queries.
        // Group-by-tag queries still need per-series reads (LIMIT applies per group), so they
        // keep the per-series path below.
        if (!groupedByTags)
        {
            var globalRead = e.TryReadGlobalDescending(sourceDb, sourceRp, q.Measurement, q.MinTimeNs, q.MaxTimeNs,
                requestedFields, seriesFilter, readLimit, cancellationToken);
            if (globalRead != null)
            {
                globalReadUsed = true;
                foreach (var point in globalRead.Points)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    inputBytes += EstimatePointBytes(point);
                    scanned++;
                    var row = new List<object?>(columns.Count) { point.TimestampNs };
                    foreach (var tag in tagKeys)
                        row.Add(point.Tags.TryGetValue(tag, out var value) ? value : null);
                    foreach (var field in fields)
                        row.Add(point.Fields.TryGetValue(field, out var fv) ? fv.ToObject() : null);
                    rows.Add((point.TimestampNs, row, ToCanonicalTagKey(point.Tags)));
                }
                segmentColumnsRead += globalRead.SegmentColumnsRead;
                report.LimitPushdownStopReason = globalRead.LimitPushdownStopReason;
                usedFallbackForSeries = globalRead.PointsMaterialized > 0;
            }
        }

        if (!globalReadUsed)
        {
            // Per-series path: used for GROUP BY tags, or when the global read was unavailable.
            if (!groupedByTags)
                usedFallbackForSeries = true;
            foreach (var tagsCanonical in series)
            {
                var read = e.TryReadFlushedFieldsDescending(sourceDb, sourceRp, q.Measurement, tagsCanonical, fields, q.MinTimeNs, q.MaxTimeNs, readLimit, cancellationToken);
                var tags = ParseTagsCanonical(tagsCanonical);
                if (read == null)
                {
                    // Fast path unavailable for this series (buffer points exist or field alignment mismatch).
                    // Fall back to full point read for this series only instead of aborting the entire fast path.
                    usedFallbackForSeries = true;
                    var singleSeriesFilter = new HashSet<string>(StringComparer.Ordinal) { tagsCanonical };
                    foreach (var point in e.EnumeratePoints(sourceDb, sourceRp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, fieldSet, singleSeriesFilter, null, cancellationToken))
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        scanned++;
                        pointsMaterialized++;
                        inputBytes += EstimatePointBytes(point);
                        var row = new List<object?>(columns.Count) { point.TimestampNs };
                        foreach (var tag in tagKeys)
                            row.Add(tags.TryGetValue(tag, out var value) ? value : null);
                        foreach (var field in fields)
                            row.Add(point.Fields.TryGetValue(field, out var fv) ? fv.ToObject() : null);
                        rows.Add((point.TimestampNs, row, tagsCanonical));
                    }
                    continue;
                }

                scanned += read.Timestamps.Count;
                inputBytes += EstimateFieldRowsBytes(read.Timestamps, read.Rows);
                segmentColumnsRead += read.SegmentColumnsRead;
                for (var i = 0; i < read.Timestamps.Count; i++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var row = new List<object?>(columns.Count) { read.Timestamps[i] };
                    foreach (var tag in tagKeys)
                        row.Add(tags.TryGetValue(tag, out var value) ? value : null);
                    foreach (var value in read.Rows[i])
                        row.Add(value.HasValue ? value.Value.ToObject() : null);
                    rows.Add((read.Timestamps[i], row, tagsCanonical));
                }
            }
        }

        var orderedRows = groupedByTags
            ? rows.GroupBy(row => BuildGroupByTagKey(ParseTagsCanonical(row.TagsCanonical), q.GroupByTags, q.GroupByAllTags), StringComparer.Ordinal)
                .SelectMany(group => group.OrderByDescending(row => row.Timestamp).Skip(offset).Take(rowLimit ?? int.MaxValue))
                .ToList()
            : rows.OrderByDescending(row => row.Timestamp).Skip(offset).Take(rowLimit ?? int.MaxValue).ToList();
        foreach (var row in orderedRows)
            resultBytes += 16 + row.Row.Sum(EstimateObjectBytes);

        report.UsedStreamingRawSelect = true;
        report.ScannedPoints += scanned;
        report.RowsReturned = orderedRows.Count;
        report.SegmentColumnsRead += segmentColumnsRead;
        report.PointsMaterialized = pointsMaterialized;
        if (!globalReadUsed)
            report.LimitPushdownStopReason = usedFallbackForSeries ? "mixed-fallback" : (series.Count == 1 ? "segment-limit" : "series-limit");
        report.EstimatedInputBytes = inputBytes;
        report.EstimatedResultBytes = resultBytes;
        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, inputBytes + resultBytes);
        EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);

        // When GROUP BY tags is specified, return one series per tag value combination
        if (groupedByTags)
        {
            var grouped = orderedRows.GroupBy(r => BuildGroupByTagKey(ParseTagsCanonical(r.TagsCanonical), q.GroupByTags, q.GroupByAllTags), StringComparer.Ordinal);
            var groupedColumns = new List<string> { "time" };
            groupedColumns.AddRange(fields);
            var result = new List<QuerySeries>();
            foreach (var group in grouped)
            {
                var groupTagDict = BuildGroupByTags(group.Key, q.GroupByTags, q.GroupByAllTags);
                result.Add(new QuerySeries
                {
                    Name = resultMeasurement,
                    Tags = groupTagDict,
                    Columns = groupedColumns,
                    Values = group.Select(r => r.Row.Skip(1 + tagKeys.Count).ToList()).ToList()
                });
            }
            return ApplySeriesWindow(result, q.SeriesOffset, q.SeriesLimit);
        }

        return
        [
            new()
            {
                Name = resultMeasurement,
                Columns = columns,
                Values = orderedRows.Select(r => r.Row).ToList(),
                TagColumns = new HashSet<string>(tagKeys, StringComparer.Ordinal)
            }
        ];
    }

    static TsdbEngine.DescendingSeriesReadResult? TryReadRawDescending(TsdbEngine e, string sourceDb, string sourceRp, ParsedQuery q,
        HashSet<string>? requestedFields, HashSet<string>? seriesFilter, int maxResponseRows, CancellationToken cancellationToken)
    {
        if (!q.Desc
            || q.Subquery != null
            || q.GroupByNs.HasValue
            || q.GroupByTags.Count > 0
            || q.GroupByAllTags
            || q.Select.Any(s => !string.IsNullOrEmpty(s.Func))
            || q.Select.Any(s => s.IsDistinct)
            || !string.IsNullOrWhiteSpace(q.IntoTarget)
            || string.IsNullOrWhiteSpace(q.Measurement)
            || seriesFilter == null
            || seriesFilter.Count != 1
            || q.FieldFilters.Count != 0
            || q.HasOrFilters)
            return null;

        var rowLimit = EffectiveRowLimit(maxResponseRows, q.Limit);
        var readLimit = rowLimit.HasValue ? checked(Math.Max(0, q.Offset ?? 0) + rowLimit.Value) : int.MaxValue;
        return e.TryReadSeriesDescending(sourceDb, sourceRp, q.Measurement, seriesFilter.First(), q.MinTimeNs, q.MaxTimeNs, requestedFields, readLimit, cancellationToken);
    }

    static TsdbEngine.DescendingSeriesReadResult? TryReadRawAscending(TsdbEngine e, string sourceDb, string sourceRp, ParsedQuery q,
        HashSet<string>? requestedFields, HashSet<string>? seriesFilter, int maxResponseRows, CancellationToken cancellationToken)
    {
        if (q.Desc
            || q.Subquery != null
            || q.GroupByNs.HasValue
            || q.GroupByTags.Count > 0
            || q.GroupByAllTags
            || q.Select.Any(s => !string.IsNullOrEmpty(s.Func))
            || q.Select.Any(s => s.IsDistinct)
            || !string.IsNullOrWhiteSpace(q.IntoTarget)
            || string.IsNullOrWhiteSpace(q.Measurement)
            || !q.Limit.HasValue
            || q.Limit.Value <= 0
            || (seriesFilter == null && (q.TagFilters.Count != 0 || q.HasOrFilters))
            || q.FieldFilters.Count != 0)
            return null;

        var rowLimit = EffectiveRowLimit(maxResponseRows, q.Limit.Value);
        var readLimit = rowLimit.HasValue ? checked(Math.Max(0, q.Offset ?? 0) + rowLimit.Value) : int.MaxValue;
        return e.TryReadGlobalAscending(sourceDb, sourceRp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, requestedFields, seriesFilter, readLimit, cancellationToken);
    }

    List<QuerySeries>? TryGroupByStreamingFunctions(TsdbEngine e, string db, string rp, ParsedQuery q,
        HashSet<string>? requestedFields, HashSet<string>? seriesFilter, CancellationToken cancellationToken,
        QueryExecutionReport report, string resultMeasurement)
    {
        if (HasUnresolvedTagPredicates(q, seriesFilter)) return null;
        var items = q.Select.Where(x => x.Func != "").ToList();
        var countStar = items.Count > 0 && items.All(i => i.Func == "count" && i.Field == "*");
        if (!string.IsNullOrWhiteSpace(q.IntoTarget)
            || q.Subquery != null
            || (!countStar && !q.GroupByNs.HasValue && q.GroupByTags.Count == 0 && !q.GroupByAllTags))
            return null;

        if (items.Count == 0 || items.Count != q.Select.Count)
            return null;
        if (items.Any(item => item.IsCountDistinct))
            return null;
        if (items.Any(i => !IsSimpleStreamingAggregate(i) || (i.Field == "*" && i.Func != "count")))
            return null;

        // Every streaming state already computes count/sum/min/max together.
        // Several aggregate items over the same field can share that state:
        // each value is visited once, in exactly the same chronological order.
        var fields = items.Select(i => i.Field).Distinct(StringComparer.Ordinal).ToArray();
        var fieldIndexes = fields.Select((field, index) => (field, index))
            .ToDictionary(x => x.field, x => x.index, StringComparer.Ordinal);
        var itemStateIndexes = items.Select(i => fieldIndexes[i.Field]).ToArray();
        var stateBudgetPerGroup = 160L + 64L * fields.Length;
        var groups = new Dictionary<(string TagKey, long? BucketTime), StreamingAggregateGroup>();
        var scanned = 0;
        var projected = q.FieldFilters.Count == 0 && items.All(i => i.Field == items[0].Field && i.Field != "*")
            && !string.IsNullOrWhiteSpace(q.Measurement)
            ? e.TryReadDisjointFieldColumns(db, rp, q.Measurement, items[0].Field,
                q.MinTimeNs, q.MaxTimeNs, seriesFilter, cancellationToken)
            : null;
        if (projected != null && projected.Count != 0)
        {
            // A field-only column scan avoids allocating a Point and dictionaries
            // per sample. Retain chronological summation order inside every group,
            // even when several series contribute to the same time bucket.
            var tagKeys = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var column in projected)
            {
                if (tagKeys.ContainsKey(column.TagsCanonical)) continue;
                var tags = ParseTagsCanonical(column.TagsCanonical);
                if (!PassesTagFilters(tags, q)) { projected = null; break; }
                tagKeys[column.TagsCanonical] = BuildGroupByTagKey(tags, q.GroupByTags, q.GroupByAllTags);
            }
            if (projected != null)
            {
                using var phaseTiming = ReadPhaseProfile.Measure(ReadPhaseProfile.Phase.Aggregate);
                var inputBytes = projected.Sum(c => 96L * c.Timestamps.Count + 256);
                var stateBytes = 0L;
                foreach (var partition in projected.GroupBy(c => tagKeys[c.TagsCanonical], StringComparer.Ordinal))
                {
                    var lastBucket = (long?)null;
                    StreamingAggregateGroup? current = null;
                    void Add(long ts, FieldValue value)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        EnsureQueryPointLimit(++scanned);
                        var bucket = q.GroupByNs.HasValue ? BucketTime(ts, q.GroupByNs.Value, q.GroupByOffsetNs ?? 0) : (long?)null;
                        if (current == null || bucket != lastBucket)
                        {
                            if (!groups.TryGetValue((partition.Key, bucket), out current))
                            {
                                groups[(partition.Key, bucket)] = current = new StreamingAggregateGroup(fields.Length);
                                stateBytes += stateBudgetPerGroup;
                                EnsureQueryMemoryLimit(inputBytes + stateBytes);
                            }
                            lastBucket = bucket;
                        }
                        current.MaxTime = Math.Max(current.MaxTime, ts);
                        if (value.AsDouble() is { } number)
                            current.States[0].Add(number);
                    }

                    var cols = partition.ToList();
                    if (cols.All(c => c.TagsCanonical == cols[0].TagsCanonical))
                    {
                        foreach (var column in cols)
                            for (var i = 0; i < column.Timestamps.Count; i++)
                            {
                                var ts = column.Timestamps[i];
                                if (q.MinTimeNs.HasValue && ts < q.MinTimeNs.Value) continue;
                                if (q.MaxTimeNs.HasValue && ts > q.MaxTimeNs.Value) break;
                                Add(ts, column.Values[i]);
                            }
                    }
                    else
                    {
                        // Only shared groups need a k-way merge. Column order is
                        // canonical series then time, providing deterministic ties.
                        var heap = new PriorityQueue<(int Col, int Row), (long Ts, int Col)>();
                        void Push(int col, int row)
                        {
                            var ts = cols[col].Timestamps;
                            while (row < ts.Count && q.MinTimeNs.HasValue && ts[row] < q.MinTimeNs.Value) row++;
                            if (row < ts.Count && (!q.MaxTimeNs.HasValue || ts[row] <= q.MaxTimeNs.Value))
                                heap.Enqueue((col, row), (ts[row], col));
                        }
                        for (var i = 0; i < cols.Count; i++) Push(i, 0);
                        while (heap.TryDequeue(out var next, out var priority))
                        {
                            Add(priority.Ts, cols[next.Col].Values[next.Row]);
                            Push(next.Col, next.Row + 1);
                        }
                    }
                }
                report.ScannedPoints += scanned;
                report.EstimatedInputBytes += inputBytes;
                report.SegmentColumnsRead += projected.Count;
                report.UsedProjectedColumnScan = true;
                report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, inputBytes + stateBytes);
            }
        }
        if (projected == null || projected.Count == 0)
        {
            var groupKeys = new Dictionary<string, string>(StringComparer.Ordinal);
            var hasTagFilters = HasTagFilters(q);
            foreach (var point in e.EnumeratePoints(db, rp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, requestedFields, seriesFilter, q.FieldFilters, cancellationToken))
            {
                cancellationToken.ThrowIfCancellationRequested();
                scanned++;
                if (!countStar)
                    EnsureQueryPointLimit(scanned);
                report.ScannedPoints = scanned;
                report.EstimatedInputBytes += EstimatePointBytes(point);
                if ((hasTagFilters && !PassesTagFilters(point, q)) || !MatchesFieldFilters(point, q.FieldFilters))
                    continue;

                var canonical = point.TagsCanonical ?? ToCanonicalTagKey(point.Tags);
                if (!groupKeys.TryGetValue(canonical, out var tagKey))
                    groupKeys[canonical] = tagKey = BuildGroupByTagKey(point.Tags, q.GroupByTags, q.GroupByAllTags);
                long? bucketTime = q.GroupByNs.HasValue
                    ? BucketTime(point.TimestampNs, q.GroupByNs.Value, q.GroupByOffsetNs ?? 0)
                    : null;
                var key = (tagKey, bucketTime);
                if (!groups.TryGetValue(key, out var group))
                {
                    group = new StreamingAggregateGroup(fields.Length);
                    groups[key] = group;
                    EnsureQueryMemoryLimit(groups.Count * stateBudgetPerGroup);
                }
                group.MaxTime = Math.Max(group.MaxTime, point.TimestampNs);

                for (var i = 0; i < fields.Length; i++)
                {
                    if (fields[i] == "*")
                        group.States[i].AddCount();
                    else if (point.Fields.TryGetValue(fields[i], out var value) && value.AsDouble() is { } number)
                        group.States[i].Add(number);
                }
            }

        }

        if (groups.Count == 0)
            return null;

        var seriesMap = new Dictionary<string, QuerySeries>();
        foreach (var (key, group) in groups.OrderBy(g => g.Key.BucketTime ?? g.Value.MaxTime))
        {
            var tagsDict = BuildGroupByTags(key.TagKey, q.GroupByTags, q.GroupByAllTags);
            var seriesKey = key.TagKey;
            if (!seriesMap.TryGetValue(seriesKey, out var series))
            {
                series = new QuerySeries
                {
                    Name = resultMeasurement,
                    Tags = tagsDict,
                    Columns = ["time", .. items.Select(x => x.Alias)],
                    Values = []
                };
                seriesMap[seriesKey] = series;
            }

            var row = new List<object?> { key.BucketTime ?? group.MaxTime };
            for (var i = 0; i < items.Count; i++)
                row.Add(group.States[itemStateIndexes[i]].Value(items[i].Func));
            series.Values.Add(row);
        }

        if (q.GroupByNs.HasValue && q.Fill != FillMode.None && q.MinTimeNs.HasValue && q.MaxTimeNs.HasValue)
            ApplyFill(seriesMap, q, q.GroupByNs.Value, items, _maxResponseRows);

        var rowLimit = EffectiveRowLimit(q);
        foreach (var series in seriesMap.Values)
        {
            series.Values = OrderRowsByTime(series.Values, q.Desc);
            var skippedRows = series.Values.Skip(q.Offset ?? 0);
            series.Values = (rowLimit.HasValue ? skippedRows.Take(rowLimit.Value) : skippedRows).ToList();
        }

        var result = ApplySeriesWindow(seriesMap.Values, q.SeriesOffset, q.SeriesLimit);
        EnsureWithinLimit(result.Sum(s => s.Values.Count));
        report.UsedStreamingAggregate = true;
        report.RowsReturned = result.Sum(s => s.Values.Count);
        // Groups and output rows coexist until the result is returned.
        var resultBytes = EstimateQuerySeriesBytes(result);
        var stateBytesEstimate = groups.Count * stateBudgetPerGroup;
        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, stateBytesEstimate + resultBytes);
        EnsureQueryMemoryLimit(report.PeakEstimatedMemoryBytes);
        return result;
    }

    /// <summary>
    /// Expands COUNT(*) into one COUNT(field) per measurement field, matching InfluxDB 1.x
    /// semantics. Every execution path (metadata pushdown, streaming aggregate, grouped rows)
    /// then sees the same select items instead of one path emitting a single count column.
    /// </summary>
    static ParsedQuery ExpandCountStar(TsdbEngine e, string db, ParsedQuery q)
    {
        if (q.Select.Count == 0 || !q.Select.Any(s => s.Func == "count" && s.Field == "*"))
            return q;
        if (string.IsNullOrWhiteSpace(q.Measurement))
            return q;

        var fields = e.Schema.GetFields(db, q.Measurement)
            .Select(field => field.FieldKey)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToList();
        if (fields.Count == 0)
            return q;

        var expanded = new List<SelectItem>(q.Select.Count);
        foreach (var item in q.Select)
        {
            if (item.Func == "count" && item.Field == "*")
                expanded.AddRange(fields.Select(field => new SelectItem("count", field, CountStarAlias(field))));
            else
                expanded.Add(item);
        }
        return q with { Select = expanded };
    }

    /// <summary>
    /// Rejects SELECT/GROUP BY combinations this engine cannot evaluate without silently
    /// changing their meaning (raw fields collapsed into COUNT, mixed aggregate/raw items).
    /// </summary>
    static void ValidateSelectSemantics(ParsedQuery q)
    {
        if (q.Kind != QueryKind.Select || q.Select.Count == 0)
            return;

        var distinctCount = q.Select.Count(item => item.IsDistinct);
        if (distinctCount > 1)
            throw new InvalidOperationException("DISTINCT() queries must select a single field");

        var hasFunction = q.Select.Any(item => item.Func != "");
        var hasRawField = q.Select.Any(item => item.Func == "" && !item.IsDistinct);
        if (hasFunction && hasRawField)
            throw new InvalidOperationException("mixing aggregate and non-aggregate queries is not supported");

        if (q.GroupByNs.HasValue)
        {
            if (distinctCount > 0)
                throw new InvalidOperationException("DISTINCT() cannot be combined with GROUP BY time()");
            if (!hasFunction)
                throw new InvalidOperationException("GROUP BY requires at least one aggregate function");
        }
    }

    static bool IsRawSelect(ParsedQuery q) =>
        q.Select.Count > 0 && q.Select.All(item => item.Func == "");

    /// <summary>
    /// Raw (non-aggregate) SELECT with GROUP BY tag(s): one series per tag group, tags in
    /// QuerySeries.Tags and only fields in the column list, matching InfluxDB raw grouping.
    /// </summary>
    List<QuerySeries> RawGroupByTags(TsdbEngine e, string db, List<Point> pts, ParsedQuery q, string resultMeasurement)
    {
        var tagKeys = new HashSet<string>(ResolveRawTags(e, db, q.Measurement), StringComparer.Ordinal);
        var isStar = q.Select.Count == 1 && q.Select[0].Field == "*";
        var columns = new List<string> { "time" };
        var fields = new List<string>();
        var distinctColumns = new HashSet<int>();

        if (isStar)
        {
            foreach (var field in pts.SelectMany(p => p.Fields.Keys).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal))
            {
                if (tagKeys.Contains(field)) continue;
                fields.Add(field);
                columns.Add(field);
            }
        }
        else
        {
            foreach (var item in q.Select)
            {
                if (tagKeys.Contains(item.Field)) continue;
                fields.Add(item.Field);
                columns.Add(item.Alias);
                if (item.IsDistinct) distinctColumns.Add(columns.Count - 1);
            }
        }

        var groups = new Dictionary<string, (Dictionary<string, string>? Tags, List<Point> Points)>(StringComparer.Ordinal);
        foreach (var point in pts)
        {
            var key = BuildGroupByTagKey(point.Tags, q.GroupByTags, q.GroupByAllTags);
            if (!groups.TryGetValue(key, out var entry))
            {
                entry = (BuildGroupByTags(key, q.GroupByTags, q.GroupByAllTags), []);
                groups[key] = entry;
            }
            entry.Points.Add(point);
        }

        var offset = Math.Max(0, q.Offset ?? 0);
        var rowLimit = EffectiveRowLimit(q);
        var seriesList = new List<QuerySeries>(groups.Count);
        foreach (var entry in groups.Values)
        {
            var ordered = entry.Points.OrderBy(p => p.TimestampNs).ToList();
            if (q.Desc) ordered.Reverse();

            var seen = distinctColumns.ToDictionary(index => index, _ => new HashSet<object?>());
            var values = new List<List<object?>>();
            var skipped = 0;
            foreach (var point in ordered)
            {
                var row = new List<object?>(columns.Count) { point.TimestampNs };
                foreach (var field in fields)
                    row.Add(point.Fields.TryGetValue(field, out var value) ? value.ToObject() : null);

                var duplicate = false;
                foreach (var index in distinctColumns)
                {
                    if (!seen[index].Add(row[index]))
                    {
                        duplicate = true;
                        break;
                    }
                }
                if (duplicate) continue;

                if (skipped < offset)
                {
                    skipped++;
                    continue;
                }
                if (rowLimit.HasValue && values.Count >= rowLimit.Value) break;
                values.Add(row);
            }

            if (values.Count == 0) continue;
            seriesList.Add(new QuerySeries
            {
                Name = resultMeasurement,
                Tags = entry.Tags,
                Columns = columns,
                Values = values
            });
        }

        return ApplySeriesWindow(seriesList, q.SeriesOffset, q.SeriesLimit);
    }

    List<QuerySeries> AggGroupBy(List<Point> pts, ParsedQuery q, CancellationToken cancellationToken, string resultMeasurement)
    {
        long? step = q.GroupByNs;
        var tagNames = q.GroupByTags;
        var groupByAllTags = q.GroupByAllTags;
        var items = q.Select.Where(x => x.Func != "").ToList();
        if (items.Count == 0) items = [new("count", "*", "count")];
        var hasRowExpandingFunctions = items.Any(IsRowExpandingGroupFunction);

        // Fast path: GROUP BY time only (no tag grouping) - avoids tuple key + BuildGroupByTagKey per point.
        if (step.HasValue && tagNames.Count == 0 && !groupByAllTags)
        {
            return AggGroupByTimeOnly(pts, q, cancellationToken, resultMeasurement, step, items, hasRowExpandingFunctions);
        }

        // General path: GROUP BY tag, optionally with time.
        var groups = new Dictionary<(string TagKey, long? BucketTime), List<Point>>();
        foreach (var p in pts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var tagKey = BuildGroupByTagKey(p.Tags, tagNames, groupByAllTags);
            long? bucketTime = step.HasValue ? BucketTime(p.TimestampNs, step.Value, q.GroupByOffsetNs ?? 0) : null;
            var key = (tagKey, bucketTime);
            if (!groups.TryGetValue(key, out var list))
            {
                list = [];
                groups[key] = list;
            }
            list.Add(p);
        }

        var seriesMap = new Dictionary<string, QuerySeries>();
        foreach (var (key, groupPts) in groups.OrderBy(g => g.Key.BucketTime ?? 0))
        {
            cancellationToken.ThrowIfCancellationRequested();
            var tagsDict = BuildGroupByTags(key.TagKey, tagNames, groupByAllTags);
            var seriesKey = key.TagKey;
            if (!seriesMap.TryGetValue(seriesKey, out var series))
            {
                var cols = new List<string> { "time" };
                cols.AddRange(items.Select(x => x.Alias));
                series = new QuerySeries { Name = resultMeasurement, Tags = tagsDict, Columns = cols, Values = [] };
                seriesMap[seriesKey] = series;
            }

            foreach (var row in BuildGroupedRows(groupPts, items, key.BucketTime, cancellationToken))
                series.Values.Add(row);
        }

        if (!hasRowExpandingFunctions && step.HasValue && q.Fill != FillMode.None && q.MinTimeNs.HasValue && q.MaxTimeNs.HasValue)
            ApplyFill(seriesMap, q, step.Value, items, _maxResponseRows);

        var rowLimit = EffectiveRowLimit(q);
        foreach (var s in seriesMap.Values)
        {
            s.Values = OrderRowsByTime(s.Values, q.Desc);
            var skippedRows = s.Values.Skip(q.Offset ?? 0);
            s.Values = (rowLimit.HasValue ? skippedRows.Take(rowLimit.Value) : skippedRows).ToList();
        }

        var seriesList = ApplySeriesWindow(seriesMap.Values, q.SeriesOffset, q.SeriesLimit);
        EnsureWithinLimit(seriesList.Sum(s => s.Values.Count));
        return seriesList;
    }

    /// <summary>
    /// Parallel GROUP BY implementation for large datasets with tag grouping.
    /// Uses parallel processing to speed up grouping operations on multi-core systems.
    /// </summary>
    List<QuerySeries> AggGroupByParallel(List<Point> pts, ParsedQuery q, CancellationToken cancellationToken, string resultMeasurement)
    {
        long? step = q.GroupByNs;
        var tagNames = q.GroupByTags;
        var groupByAllTags = q.GroupByAllTags;
        var items = q.Select.Where(x => x.Func != "").ToList();
        if (items.Count == 0) items = [new("count", "*", "count")];
        var hasRowExpandingFunctions = items.Any(IsRowExpandingGroupFunction);

        // For time-only grouping, use the optimized single-threaded path
        if (step.HasValue && tagNames.Count == 0 && !groupByAllTags)
        {
            return AggGroupByTimeOnly(pts, q, cancellationToken, resultMeasurement, step, items, hasRowExpandingFunctions);
        }

        // Parallel grouping: divide points into chunks and process in parallel
        var processorCount = Environment.ProcessorCount;
        var chunkSize = Math.Max(pts.Count / processorCount, 1000);
        var chunks = new List<List<Point>>(processorCount);
        for (int i = 0; i < pts.Count; i += chunkSize)
        {
            var count = Math.Min(chunkSize, pts.Count - i);
            var chunk = new List<Point>(count);
            for (int j = 0; j < count; j++)
                chunk.Add(pts[i + j]);
            chunks.Add(chunk);
        }

        // Parallel grouping phase
        var allGroups = new Dictionary<(string TagKey, long? BucketTime), List<Point>>[chunks.Count];
        var options = new ParallelOptions
        {
            CancellationToken = cancellationToken,
            MaxDegreeOfParallelism = processorCount
        };

        Parallel.For(0, chunks.Count, options, i =>
        {
            cancellationToken.ThrowIfCancellationRequested();
            var chunkGroups = new Dictionary<(string TagKey, long? BucketTime), List<Point>>();
            
            foreach (var p in chunks[i])
            {
                cancellationToken.ThrowIfCancellationRequested();
                var tagKey = BuildGroupByTagKey(p.Tags, tagNames, groupByAllTags);
                long? bucketTime = step.HasValue ? BucketTime(p.TimestampNs, step.Value, q.GroupByOffsetNs ?? 0) : null;
                var key = (tagKey, bucketTime);
                
                if (!chunkGroups.TryGetValue(key, out var list))
                {
                    list = [];
                    chunkGroups[key] = list;
                }
                list.Add(p);
            }
            
            allGroups[i] = chunkGroups;
        });

        // Merge phase: combine all chunk results
        var finalGroups = new Dictionary<(string TagKey, long? BucketTime), List<Point>>();
        foreach (var chunkGroups in allGroups)
        {
            if (chunkGroups == null) continue;
            
            foreach (var kvp in chunkGroups)
            {
                var key = kvp.Key;
                var groupPts = kvp.Value;
                if (!finalGroups.TryGetValue(key, out var finalList))
                {
                    finalList = [];
                    finalGroups[key] = finalList;
                }
                finalList.AddRange(groupPts);
            }
        }

        // Build result series (single-threaded for now to maintain consistency)
        var seriesMap = new Dictionary<string, QuerySeries>();
        foreach (var kvp in finalGroups.OrderBy(g => g.Key.BucketTime ?? 0))
        {
            var key = kvp.Key;
            var groupPts = kvp.Value;
            cancellationToken.ThrowIfCancellationRequested();
            var tagsDict = BuildGroupByTags(key.TagKey, tagNames, groupByAllTags);
            var seriesKey = key.TagKey;
            if (!seriesMap.TryGetValue(seriesKey, out var series))
            {
                var cols = new List<string> { "time" };
                cols.AddRange(items.Select(x => x.Alias));
                series = new QuerySeries { Name = resultMeasurement, Tags = tagsDict, Columns = cols, Values = [] };
                seriesMap[seriesKey] = series;
            }

            foreach (var row in BuildGroupedRows(groupPts, items, key.BucketTime, cancellationToken))
                series.Values.Add(row);
        }

        if (!hasRowExpandingFunctions && step.HasValue && q.Fill != FillMode.None && q.MinTimeNs.HasValue && q.MaxTimeNs.HasValue)
            ApplyFill(seriesMap, q, step.Value, items, _maxResponseRows);

        var rowLimit = EffectiveRowLimit(q);
        foreach (var s in seriesMap.Values)
        {
            s.Values = OrderRowsByTime(s.Values, q.Desc);
            var skippedRows = s.Values.Skip(q.Offset ?? 0);
            s.Values = (rowLimit.HasValue ? skippedRows.Take(rowLimit.Value) : skippedRows).ToList();
        }

        var seriesList = ApplySeriesWindow(seriesMap.Values, q.SeriesOffset, q.SeriesLimit);
        EnsureWithinLimit(seriesList.Sum(s => s.Values.Count));
        return seriesList;
    }

    /// <summary>
    /// Optimized GROUP BY time only - avoids tuple key overhead and BuildGroupByTagKey call per point.
    /// Uses long key directly and produces a single series.
    /// </summary>
    List<QuerySeries> AggGroupByTimeOnly(List<Point> pts, ParsedQuery q, CancellationToken cancellationToken,
        string resultMeasurement, long? step, List<SelectItem> items, bool hasRowExpandingFunctions)
    {
        var groups = new Dictionary<long, List<Point>>();
        foreach (var p in pts)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var bucketTime = BucketTime(p.TimestampNs, step!.Value, q.GroupByOffsetNs ?? 0);
            if (!groups.TryGetValue(bucketTime, out var list))
            {
                list = [];
                groups[bucketTime] = list;
            }
            list.Add(p);
        }

        var cols = new List<string> { "time" };
        cols.AddRange(items.Select(x => x.Alias));
        var series = new QuerySeries { Name = resultMeasurement, Columns = cols, Values = [] };

        foreach (var (bucketTime, groupPts) in groups.OrderBy(g => g.Key))
        {
            cancellationToken.ThrowIfCancellationRequested();
            foreach (var row in BuildGroupedRows(groupPts, items, bucketTime, cancellationToken))
                series.Values.Add(row);
        }

        if (!hasRowExpandingFunctions && step.HasValue && q.Fill != FillMode.None && q.MinTimeNs.HasValue && q.MaxTimeNs.HasValue)
        {
            var singleSeriesMap = new Dictionary<string, QuerySeries> { [""] = series };
            ApplyFill(singleSeriesMap, q, step.Value, items, _maxResponseRows);
        }

        var rowLimit = EffectiveRowLimit(q);
        series.Values = OrderRowsByTime(series.Values, q.Desc);
        var skippedRows = series.Values.Skip(q.Offset ?? 0);
        series.Values = (rowLimit.HasValue ? skippedRows.Take(rowLimit.Value) : skippedRows).ToList();

        return ApplySeriesWindow([series], q.SeriesOffset, q.SeriesLimit);
    }

    private sealed class StreamingAggregateGroup(int itemCount)
    {
        public readonly StreamingAggregateState[] States = Enumerable.Range(0, itemCount).Select(_ => new StreamingAggregateState()).ToArray();
        public long MaxTime;
    }

    private sealed class StreamingAggregateState
    {
        private double _sum;
        private double _min;
        private double _max;
        private long _count;

        public void Add(double value)
        {
            if (_count == 0)
            {
                _min = value;
                _max = value;
            }
            else
            {
                if (value < _min) _min = value;
                if (value > _max) _max = value;
            }

            _sum += value;
            _count++;
        }

        public void AddCount() => _count++;

        public object? Value(string func) => func switch
        {
            "count" => _count,
            "sum" => _count == 0 ? null : _sum,
            "mean" => _count == 0 ? null : _sum / _count,
            "min" => _count == 0 ? null : _min,
            "max" => _count == 0 ? null : _max,
            _ => null
        };
    }

    static bool IsSimpleStreamingAggregate(SelectItem item) => item.Func is "count" or "sum" or "mean" or "min" or "max";

    static List<List<object?>> BuildGroupedRows(List<Point> groupPts, List<SelectItem> items, long? bucketTimeNs, CancellationToken cancellationToken)
    {
        // ponytail: pairs are built once per distinct field and shared across the aggregate items of
        // this group, instead of re-filtering and re-sorting the group for every item.
        var pairsByField = new Dictionary<string, List<(long TimestampNs, FieldValue Value)>>(StringComparer.Ordinal);
        List<(long TimestampNs, FieldValue Value)> PairsFor(string field)
        {
            if (!pairsByField.TryGetValue(field, out var pairs))
                pairs = pairsByField[field] = BuildValuePairs(groupPts, field);
            return pairs;
        }

        if (!items.Any(IsRowExpandingGroupFunction))
        {
            var row = new List<object?> { bucketTimeNs ?? 0L };
            foreach (var it in items)
            {
                var pairs = PairsFor(it.Field);
                var groupValues = pairs.Select(p => p.Value).ToList();
                var groupTimestamps = pairs.Select(p => p.TimestampNs).ToList();
                row.Add(Calc(groupValues, it.Func, it.Param, groupTimestamps, it.UnitNs, it.IsCountDistinct));
            }
            return [row];
        }

        var timelines = new List<SortedDictionary<long, object?>>(items.Count);
        foreach (var item in items)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (IsRowExpandingGroupFunction(item))
            {
                timelines.Add(BuildFunctionSeries(groupPts, item));
                continue;
            }

            var pairs = PairsFor(item.Field);
            var values = pairs.Select(p => p.Value).ToList();
            var timestamps = pairs.Select(p => p.TimestampNs).ToList();
            var scalar = Calc(values, item.Func, item.Param, timestamps, item.UnitNs, item.IsCountDistinct);
            var timeline = new SortedDictionary<long, object?>();
            if (bucketTimeNs.HasValue)
                timeline[bucketTimeNs.Value] = scalar;
            timelines.Add(timeline);
        }

        var allTimes = timelines.SelectMany(t => t.Keys).Distinct().Order().ToList();
        if (allTimes.Count == 0)
        {
            var fallbackTime = bucketTimeNs ?? 0L;
            var row = new List<object?> { fallbackTime };
            foreach (var timeline in timelines)
                row.Add(timeline.TryGetValue(fallbackTime, out var value) ? value : null);
            return [row];
        }

        var rows = new List<List<object?>>();
        foreach (var time in allTimes)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var row = new List<object?> { time };
            foreach (var timeline in timelines)
                row.Add(timeline.TryGetValue(time, out var value) ? value : null);
            rows.Add(row);
        }
        return rows;
    }

    static bool IsRowExpandingGroupFunction(SelectItem item) => item.Func is
        "top" or "bottom" or "sample"
        or "difference" or "non_negative_difference"
        or "derivative" or "non_negative_derivative"
        or "moving_average" or "cumulative_sum" or "integral" or "elapsed"
        or "abs" or "ceil" or "floor" or "round" or "sqrt"
        or "exp" or "log" or "log2" or "ln"
        or "sin" or "cos" or "tan" or "atan2";

    HashSet<string>? BuildSeriesFilter(TsdbEngine e, string db, ParsedQuery q, QueryExecutionReport report)
    {
        if (string.IsNullOrWhiteSpace(q.Measurement))
            return null;

        var fieldKeys = e.ListFieldKeys(db, q.Measurement)
            .ToDictionary(f => f.Field, f => f.Kind, StringComparer.Ordinal);

        // For OR filters, build a union of all matching series from each OR group
        if (q.HasOrFilters)
        {
            var allSeries = new HashSet<string>(StringComparer.Ordinal);
            foreach (var group in q.OrTagFilterGroups)
            {
                HashSet<string>? groupMatches = null;
                foreach (var filter in group)
                {
                    var matches = GetMatchingSeries(e, db, q.Measurement, filter, fieldKeys);
                    if (matches == null)
                        return null;
                    if (groupMatches == null)
                        groupMatches = new HashSet<string>(matches, StringComparer.Ordinal);
                    else
                        groupMatches.IntersectWith(matches);
                }
                if (groupMatches != null)
                    allSeries.UnionWith(groupMatches);
            }
            if (allSeries.Count > 0)
            {
                report.UsedSeriesIndexPushdown = true;
                return allSeries;
            }
            return null;
        }

        if (q.TagFilters.Count == 0)
            return null;

        HashSet<string>? candidates = null;
        foreach (var filter in q.TagFilters)
        {
            var matches = GetMatchingSeries(e, db, q.Measurement, filter, fieldKeys);
            // If any predicate cannot be resolved against the series index, the whole filter set
            // must be evaluated point-by-point. Returning a partial candidate set here would drop
            // predicates without telling the caller, which produces silently wrong query results.
            if (matches == null) return null;
            report.UsedSeriesIndexPushdown = true;
            if (filter.Op is TagOp.Regex or TagOp.NotRegex) report.UsedRegexPushdown = true;

            var set = new HashSet<string>(matches, StringComparer.Ordinal);
            candidates = candidates == null
                ? set
                : new HashSet<string>(candidates.Intersect(set, StringComparer.Ordinal), StringComparer.Ordinal);
        }

        return candidates;
    }

    /// <summary>
    /// True when the query has tag predicates that could not be fully resolved to a series set.
    /// Fast paths must fall back to the point-by-point filter path in that case.
    /// </summary>
    static bool HasUnresolvedTagPredicates(ParsedQuery q, HashSet<string>? seriesFilter) =>
        seriesFilter == null && (q.TagFilters.Count != 0 || q.HasOrFilters);

    /// <summary>
    /// Get matching series for a single tag filter, handling field ambiguity checks.
    /// Returns null if the filter cannot be resolved (ambiguous with field).
    /// </summary>
    static IReadOnlyList<string>? GetMatchingSeries(TsdbEngine e, string db, string measurement, TagFilter filter, Dictionary<string, FieldKind> fieldKeys)
    {
        // A quoted string predicate can target a string field. Do not apply tag-index pushdown when ambiguous.
        if (fieldKeys.TryGetValue(filter.Key, out var fieldKind))
        {
            // String field always ambiguous with tag values.
            if (fieldKind == FieldKind.String)
                return null;

            // For numeric fields (Float/Integer/Boolean): only skip pushdown if the filter value
            // could actually be parsed as that numeric type (ambiguous case).
            // Non-numeric strings like "00HAA10AA311XQ05.OUT" can never equal a numeric field value,
            // so tag-index pushdown remains correct and safe.
            if (CanStringMatchNumericField(filter.Value, fieldKind))
                return null;
        }

        return filter.Op switch
        {
            TagOp.Eq => e.GetSeriesForTagValue(db, measurement, filter.Key, filter.Value),
            TagOp.Neq => e.GetSeriesForTagKey(db, measurement, filter.Key)
                .Except(e.GetSeriesForTagValue(db, measurement, filter.Key, filter.Value), StringComparer.Ordinal)
                .ToArray(),
            TagOp.Regex => e.GetSeriesForTagRegex(db, measurement, filter.Key, filter.Value),
            TagOp.NotRegex => e.GetSeriesForTagRegex(db, measurement, filter.Key, filter.Value, negate: true),
            _ => null
        };
    }

    static bool CanStringMatchNumericField(string value, FieldKind fieldKind)
    {
        if (string.IsNullOrEmpty(value))
            return true;

        switch (fieldKind)
        {
            case FieldKind.Float:
                return double.TryParse(value, out _);
            case FieldKind.Integer:
                return long.TryParse(value, out _);
            case FieldKind.Boolean:
                return bool.TryParse(value, out _) || value == "1" || value == "0";
            default:
                return true;
        }
    }

    List<QuerySeries> SelectIntoResult(TsdbEngine e, string defaultDb, ParsedQuery q, List<QuerySeries> seriesList, QueryExecutionReport report)
    {
        var written = ExecuteSelectInto(e, defaultDb, q, seriesList);
        // InfluxDB 1.x reports SELECT ... INTO as a single "result" series with a written count
        // instead of echoing the source rows.
        return [new()
        {
            Name = "result",
            Columns = ["time", "written"],
            Values = [new List<object?> { 0L, written }]
        }];
    }

    int ExecuteSelectInto(TsdbEngine e, string defaultDb, ParsedQuery q, List<QuerySeries> seriesList)
    {
        var target = ParseIntoTarget(e, defaultDb, q.IntoTarget!, q.Measurement ?? "result");
        var knownFields = new HashSet<string>(e.ListFieldKeys(q.SourceDatabase ?? defaultDb, q.Measurement).Select(f => f.Field), StringComparer.OrdinalIgnoreCase);
        var points = ConvertSeriesToPoints(target.Measurement, seriesList, q, knownFields);
        if (points.Count == 0)
            return 0;
        e.Write(target.Database, target.RetentionPolicy, points);
        return points.Count;
    }

    long EstimateSelectIntoPointBytes(TsdbEngine e, string defaultDb, ParsedQuery q, List<QuerySeries> seriesList)
    {
        var target = ParseIntoTarget(e, defaultDb, q.IntoTarget!, q.Measurement ?? "result");
        var knownFields = new HashSet<string>(e.ListFieldKeys(q.SourceDatabase ?? defaultDb, q.Measurement).Select(f => f.Field), StringComparer.OrdinalIgnoreCase);
        return EstimateConvertedPointBytes(target.Measurement, seriesList, q, knownFields);
    }

    static IntoTarget ParseIntoTarget(TsdbEngine e, string defaultDb, string rawTarget, string fallbackMeasurement)
    {
        var parts = InfluxQlParser.SplitQualifiedIdentifier(rawTarget);
        return parts.Length switch
        {
            1 => new IntoTarget(defaultDb, DefaultRpName(e, defaultDb), parts[0]),
            2 => new IntoTarget(parts[0], DefaultRpName(e, parts[0]), parts[1]),
            3 => new IntoTarget(parts[0], parts[1], parts[2]),
            _ => new IntoTarget(defaultDb, DefaultRpName(e, defaultDb), string.IsNullOrWhiteSpace(rawTarget) ? fallbackMeasurement : UnqTarget(rawTarget))
        };
    }

    static string DefaultRpName(TsdbEngine e, string db) =>
        string.IsNullOrWhiteSpace(db) ? "autogen" : e.GetDefaultRpName(db);

    static string UnqTarget(string value)
    {
        value = value.Trim();
        return value.Length >= 2 && value[0] == '"' && value[^1] == '"' ? value[1..^1] : value;
    }

    static List<Point> ConvertSeriesToPoints(string measurement, List<QuerySeries> seriesList, ParsedQuery query, HashSet<string> knownFields)
    {
        var selectedColumns = new HashSet<string>(
            query.Select.Select(s => s.Func == "" ? s.Field : s.Alias),
            StringComparer.OrdinalIgnoreCase);

        var points = new List<Point>();
        foreach (var series in seriesList)
        {
            var tagKeys = new HashSet<string>(series.Tags?.Keys ?? Enumerable.Empty<string>(), StringComparer.Ordinal);
            if (series.TagColumns != null)
                tagKeys.UnionWith(series.TagColumns);
            foreach (var row in series.Values)
            {
                if (row.Count == 0)
                    continue;
                var timeIndex = IndexOfColumn(series.Columns, "time");
                var timestampNs = timeIndex >= 0 ? ParseTimeNs(row[timeIndex]) : 0;
                var tags = series.Tags == null
                    ? new Dictionary<string, string>(StringComparer.Ordinal)
                    : new Dictionary<string, string>(series.Tags, StringComparer.Ordinal);
                var fields = new Dictionary<string, FieldValue>(StringComparer.Ordinal);
                for (int i = 0; i < series.Columns.Count && i < row.Count; i++)
                {
                    var column = series.Columns[i];
                    if (string.Equals(column, "time", StringComparison.OrdinalIgnoreCase))
                        continue;

                    var value = row[i];
                    if (value == null)
                        continue;

                    if (tagKeys.Contains(column))
                    {
                        tags[column] = value.ToString() ?? "";
                        continue;
                    }

                    if (ShouldTreatAsTag(query, selectedColumns, knownFields, column, value))
                    {
                        tags[column] = value.ToString() ?? "";
                        continue;
                    }

                    fields[column] = ToFieldValue(value);
                }

                if (fields.Count == 0)
                    continue;

                points.Add(new Point
                {
                    Measurement = measurement,
                    Tags = tags,
                    Fields = fields,
                    TimestampNs = timestampNs
                });
            }
        }
        return points;
    }

    static long EstimateConvertedPointBytes(string measurement, List<QuerySeries> seriesList, ParsedQuery query, HashSet<string> knownFields)
    {
        var selectedColumns = new HashSet<string>(
            query.Select.Select(s => s.Func == "" ? s.Field : s.Alias),
            StringComparer.OrdinalIgnoreCase);

        long total = 0;
        foreach (var series in seriesList)
        {
            var tagKeys = new HashSet<string>(series.Tags?.Keys ?? Enumerable.Empty<string>(), StringComparer.Ordinal);
            if (series.TagColumns != null)
                tagKeys.UnionWith(series.TagColumns);

            foreach (var row in series.Values)
            {
                if (row.Count == 0)
                    continue;

                var tags = series.Tags == null
                    ? new Dictionary<string, string>(StringComparer.Ordinal)
                    : new Dictionary<string, string>(series.Tags, StringComparer.Ordinal);
                var fields = new Dictionary<string, FieldValue>(StringComparer.Ordinal);

                for (int i = 0; i < series.Columns.Count && i < row.Count; i++)
                {
                    var column = series.Columns[i];
                    if (string.Equals(column, "time", StringComparison.OrdinalIgnoreCase))
                        continue;

                    var value = row[i];
                    if (value == null)
                        continue;

                    if (tagKeys.Contains(column))
                    {
                        tags[column] = value.ToString() ?? "";
                        continue;
                    }

                    if (ShouldTreatAsTag(query, selectedColumns, knownFields, column, value))
                    {
                        tags[column] = value.ToString() ?? "";
                        continue;
                    }

                    fields[column] = ToFieldValue(value);
                }

                if (fields.Count == 0)
                    continue;

                total += EstimatePointBytes(new Point
                {
                    Measurement = measurement,
                    Tags = tags,
                    Fields = fields,
                    TimestampNs = 0
                });
            }
        }

        return total;
    }

    static List<Point> MaterializeSubqueryPoints(List<QuerySeries> seriesList)
    {
        var points = new List<Point>();
        foreach (var series in seriesList)
        {
            var timeIndex = IndexOfColumn(series.Columns, "time");
            var seriesTags = series.Tags == null
                ? new Dictionary<string, string>(StringComparer.Ordinal)
                : new Dictionary<string, string>(series.Tags, StringComparer.Ordinal);
            var tagColumns = new HashSet<string>(seriesTags.Keys, StringComparer.Ordinal);
            if (series.TagColumns != null)
                tagColumns.UnionWith(series.TagColumns);

            foreach (var row in series.Values)
            {
                var timestampNs = timeIndex >= 0 && timeIndex < row.Count ? ParseTimeNs(row[timeIndex]) : 0;
                var tags = new Dictionary<string, string>(seriesTags, StringComparer.Ordinal);
                var fields = new Dictionary<string, FieldValue>(StringComparer.Ordinal);
                for (int i = 0; i < series.Columns.Count && i < row.Count; i++)
                {
                    var column = series.Columns[i];
                    if (string.Equals(column, "time", StringComparison.OrdinalIgnoreCase))
                        continue;

                    var value = row[i];
                    if (value == null)
                        continue;

                    if (tagColumns.Contains(column))
                    {
                        tags[column] = value.ToString() ?? "";
                        continue;
                    }

                    fields[column] = ToFieldValue(value);
                }

                if (fields.Count == 0)
                    continue;

                points.Add(new Point
                {
                    Measurement = series.Name,
                    Tags = tags,
                    Fields = fields,
                    TimestampNs = timestampNs
                });
            }
        }

        return points.OrderBy(p => p.TimestampNs).ToList();
    }

    static bool ShouldTreatAsTag(ParsedQuery query, HashSet<string> selectedColumns, HashSet<string> knownFields, string column, object value)
    {
        if (query.Select.Any(s => s.Func != ""))
            return false;
        if (knownFields.Contains(column))
            return false;
        if (selectedColumns.Contains(column) && value is not string)
            return false;
        if (query.Select.Count == 1 && query.Select[0].Field == "*" && value is not string)
            return false;
        return value is string;
    }

    static int IndexOfColumn(List<string> columns, string name)
    {
        for (int i = 0; i < columns.Count; i++)
            if (string.Equals(columns[i], name, StringComparison.OrdinalIgnoreCase))
                return i;
        return -1;
    }

    static FieldValue ToFieldValue(object value) => value switch
    {
        FieldValue fv => fv,
        string s => FieldValue.FromString(s),
        bool b => FieldValue.FromBoolean(b),
        byte or sbyte or short or ushort or int or uint or long => FieldValue.FromInteger(Convert.ToInt64(value)),
        float or double or decimal => FieldValue.FromDouble(Convert.ToDouble(value)),
        _ => FieldValue.FromString(value.ToString() ?? "")
    };

    void EnsureWithinLimit(int rowCount)
    {
        if (_maxResponseRows > 0 && rowCount > _maxResponseRows)
            throw new InvalidOperationException($"query response row limit exceeded: {rowCount} > {_maxResponseRows}");
    }

    void EnsureQueryPointLimit(int pointCount)
    {
        if (_maxQueryPoints > 0 && pointCount > _maxQueryPoints)
            throw new InvalidOperationException($"query point limit exceeded: {pointCount} > {_maxQueryPoints}");
    }

    void EnsureQueryMemoryLimit(long bytes)
    {
        if (_maxQueryMemoryBytes > 0 && bytes > _maxQueryMemoryBytes)
            throw new InvalidOperationException($"query memory limit exceeded: {bytes} > {_maxQueryMemoryBytes}");
    }

    /// <summary>
    /// Sample size threshold: at or below this, compute exactly; above, sample and extrapolate.
    /// </summary>
    private const int EstimateSampleThreshold = 2048;
    private const int EstimateSampleSize = 1024;

    /// <summary>
    /// Estimate total bytes for a list of points using sampling for large collections.
    /// </summary>
    static long EstimatePointsBytes(List<Point> points)
    {
        var count = points.Count;
        if (count == 0) return 0;
        if (count <= EstimateSampleThreshold)
            return points.Sum(EstimatePointBytes);

        // Sample evenly and extrapolate
        long sampled = 0;
        var step = Math.Max(1, count / EstimateSampleSize);
        var taken = 0;
        for (var i = 0; i < count; i += step)
        {
            sampled += EstimatePointBytes(points[i]);
            taken++;
        }
        return sampled * count / taken;
    }

    static long EstimateFieldRowsBytes(List<long> timestamps, List<FieldValue?[]> rows)
    {
        long size = 48 + timestamps.Count * 8L;
        foreach (var row in rows)
            foreach (var value in row)
                if (value.HasValue)
                    size += EstimateFieldValueBytes(value.Value);
        return size;
    }

    static long EstimateGroupingStateBytes(List<Point> points, List<string> groupByTags, bool groupByAllTags, long? groupByNs)
    {
        if (points.Count == 0)
            return 0;

        // The grouping pass that follows (AggGroupBy/AggGroupByParallel) computes these exact
        // keys again, so a full traversal here duplicates that work — one string key per point.
        // Sample like EstimatePointsBytes/EstimateFunctionStateBytes do and scale linearly:
        // with ~1 point per group the total tracks the point count, and with many points per
        // group the sampled distinct-group count already matches the full set.
        var useSample = points.Count > EstimateSampleThreshold;
        var groups = new Dictionary<(string TagKey, long? BucketTime), int>();
        if (useSample)
        {
            var stride = (double)points.Count / EstimateSampleSize;
            for (var i = 0; i < EstimateSampleSize; i++)
                CountGroupingKey(groups, points[(int)(i * stride)], groupByTags, groupByAllTags, groupByNs);
        }
        else
        {
            foreach (var point in points)
                CountGroupingKey(groups, point, groupByTags, groupByAllTags, groupByNs);
        }

        long size = 0;
        foreach (var group in groups)
            size += 112 + EstimateStringBytes(group.Key.TagKey) + 16 + group.Value * 8L;
        return useSample ? size * points.Count / EstimateSampleSize : size;
    }

    static void CountGroupingKey(Dictionary<(string TagKey, long? BucketTime), int> groups, Point point,
        List<string> groupByTags, bool groupByAllTags, long? groupByNs)
    {
        var tagKey = BuildGroupByTagKey(point.Tags, groupByTags, groupByAllTags);
        long? bucketTime = groupByNs.HasValue ? point.TimestampNs / groupByNs.Value * groupByNs.Value : null;
        var key = (tagKey, bucketTime);
        groups.TryGetValue(key, out var count);
        groups[key] = count + 1;
    }

    static long EstimateFunctionStateBytes(List<Point> points, List<SelectItem> items)
    {
        long timelineBytes = 0;
        long maxInputWindowBytes = 0;
        var allTimesUpperBound = new HashSet<long>();
        var count = points.Count;
        var useSample = count > EstimateSampleThreshold;

        foreach (var item in items)
        {
            var matchingCount = useSample
                ? CountMatchingNumericPointsSampled(points, item.Field)
                : CountMatchingNumericPoints(points, item.Field);
            if (matchingCount == 0)
                continue;

            var outputCount = EstimateFunctionOutputCount(matchingCount, item);
            timelineBytes += EstimateTimelineBytes(outputCount);
            maxInputWindowBytes = Math.Max(maxInputWindowBytes, EstimateFunctionInputBytes(matchingCount));

            if (useSample)
                CollectAllTimesSampled(points, item.Field, allTimesUpperBound);
            else
                CollectAllTimes(points, item.Field, allTimesUpperBound);
        }

        return timelineBytes + maxInputWindowBytes + allTimesUpperBound.Count * 8L;
    }

    static void CollectAllTimes(List<Point> points, string field, HashSet<long> allTimes)
    {
        foreach (var point in points)
        {
            if (field == "*") { allTimes.Add(point.TimestampNs); continue; }
            if (point.Fields.TryGetValue(field, out var value) && value.AsDouble().HasValue)
                allTimes.Add(point.TimestampNs);
        }
    }

    static void CollectAllTimesSampled(List<Point> points, string field, HashSet<long> allTimes)
    {
        var count = points.Count;
        var step = Math.Max(1, count / EstimateSampleSize);
        for (var i = 0; i < count; i += step)
        {
            var point = points[i];
            if (field == "*") { allTimes.Add(point.TimestampNs); continue; }
            if (point.Fields.TryGetValue(field, out var value) && value.AsDouble().HasValue)
                allTimes.Add(point.TimestampNs);
        }
    }

    static int CountMatchingNumericPointsSampled(List<Point> points, string field)
    {
        var count = points.Count;
        var step = Math.Max(1, count / EstimateSampleSize);
        var matches = 0;
        var taken = 0;
        for (var i = 0; i < count; i += step)
        {
            var point = points[i];
            if (field == "*")
            {
                if (point.Fields.Values.Any(v => v.AsDouble().HasValue)) matches++;
            }
            else if (point.Fields.TryGetValue(field, out var value) && value.AsDouble().HasValue)
            {
                matches++;
            }
            taken++;
        }
        return matches * count / Math.Max(1, taken);
    }

    static long EstimatePointBytes(Point point)
    {
        long size = 96 + EstimateStringBytes(point.Measurement) + 8;
        foreach (var tag in point.Tags)
            size += 32 + EstimateStringBytes(tag.Key) + EstimateStringBytes(tag.Value);
        foreach (var field in point.Fields)
            size += 48 + EstimateStringBytes(field.Key) + EstimateFieldValueBytes(field.Value);
        return size;
    }

    static long EstimateQuerySeriesBytes(List<QuerySeries> seriesList)
    {
        long size = 0;
        foreach (var series in seriesList)
        {
            size += 96 + EstimateStringBytes(series.Name);
            if (series.Tags != null)
                foreach (var tag in series.Tags)
                    size += 32 + EstimateStringBytes(tag.Key) + EstimateStringBytes(tag.Value);
            foreach (var col in series.Columns)
                size += 16 + EstimateStringBytes(col);
            size += EstimateRowListBytes(series.Values);
        }
        return size;
    }

    /// <summary>
    /// Estimate bytes for all rows in a series using sampling for large collections.
    /// </summary>
    static long EstimateRowListBytes(List<List<object?>> values)
    {
        var count = values.Count;
        if (count == 0) return 0;
        if (count <= EstimateSampleThreshold)
        {
            long size = 0;
            foreach (var row in values)
                size += 32 + row.Sum(EstimateObjectBytes);
            return size;
        }

        // Sample evenly and extrapolate
        long sampled = 0;
        var step = Math.Max(1, count / EstimateSampleSize);
        var taken = 0;
        for (var i = 0; i < count; i += step)
        {
            var row = values[i];
            sampled += 32 + row.Sum(EstimateObjectBytes);
            taken++;
        }
        return sampled * count / taken;
    }

    static long EstimateRowBytes(List<object?> row)
    {
        long size = 0;
        foreach (var value in row)
            size += EstimateObjectBytes(value);
        return size;
    }

    static long EstimateFieldValueBytes(FieldValue value) => value.Kind switch
    {
        FieldKind.String => 24 + EstimateStringBytes(value.String),
        _ => 16
    };

    static long EstimateObjectBytes(object? value) => value switch
    {
        null => 0,
        string s => 24 + EstimateStringBytes(s),
        bool => 8,
        byte or sbyte or short or ushort or int or uint or long or ulong => 8,
        float or double or decimal => 8,
        _ => 24 + EstimateStringBytes(value.ToString())
    };

    static long EstimateStringBytes(string? value) => string.IsNullOrEmpty(value) ? 0 : 24 + value.Length * 2L;

    static int CountMatchingNumericPoints(List<Point> points, string field)
    {
        if (field == "*")
            return points.Count;

        return points.Count(point =>
            point.Fields.TryGetValue(field, out var value)
            && value.AsDouble().HasValue);
    }

    static int EstimateFunctionOutputCount(int matchingCount, SelectItem item)
    {
        if (matchingCount <= 0)
            return 0;

        return item.Func switch
        {
            "difference" or "non_negative_difference" or "derivative" or "non_negative_derivative" or "integral" or "elapsed" => Math.Max(0, matchingCount - 1),
            "moving_average" => Math.Max(0, matchingCount - Math.Max(1, (int)item.Param) + 1),
            "cumulative_sum" => matchingCount,
            "top" or "bottom" or "sample" => Math.Min(matchingCount, Math.Max(1, (int)item.Param)),
            _ => 1
        };
    }

    static long EstimateFunctionInputBytes(int matchingCount) => 96 + matchingCount * 40L;

    static long EstimateTimelineBytes(int outputCount) => 96 + outputCount * 48L;

    static void ApplyFill(Dictionary<string, QuerySeries> seriesMap, ParsedQuery q, long step, List<SelectItem> items, int maxResponseRows)
    {
        var offset = q.GroupByOffsetNs ?? 0;
        var minBucket = BucketTime(q.MinTimeNs!.Value, step, offset);
        var maxBucket = BucketTime(q.MaxTimeNs!.Value, step, offset);
        // Reject the fill before materializing anything: a tiny step (e.g. 1ns) over a wide time
        // range would otherwise build millions of bucket rows per series first and only hit the
        // response-row limit afterwards — i.e. OOM before the error. The projection mirrors
        // EnsureWithinLimit: buckets per series × series count must stay within the cap.
        if (maxResponseRows > 0 && maxBucket >= minBucket)
        {
            var buckets = (double)(maxBucket - minBucket) / step + 1;
            var projectedRows = buckets * Math.Max(1, seriesMap.Count);
            if (projectedRows > maxResponseRows)
                throw new InvalidOperationException($"query response row limit exceeded: fill would produce more than {maxResponseRows} rows");
        }
        foreach (var series in seriesMap.Values)
        {
            var timeSet = new HashSet<long>();
            foreach (var row in series.Values)
                timeSet.Add(ParseTimeNs(row[0]));
            var filledRows = new List<List<object?>>();
            var prevValues = new object?[items.Count];
            var original = series.Values.ToDictionary(row => ParseTimeNs(row[0]), row => row);
            // ponytail: per-column valid (time, value) pairs sorted by time, so linear fill locates
            // its neighbors by binary search instead of two full scans per missing bucket per column.
            var validByCol = new List<(long T, double V)>[items.Count];
            for (int i = 0; i < items.Count; i++)
            {
                var valid = new List<(long T, double V)>();
                foreach (var row in series.Values)
                    if (row.Count > i + 1 && TryDouble(row[i + 1], out var d))
                        valid.Add((ParseTimeNs(row[0]), d));
                valid.Sort((a, b) => a.T.CompareTo(b.T));
                validByCol[i] = valid;
            }
            for (long t = minBucket; t <= maxBucket; t += step)
            {
                if (timeSet.Contains(t))
                {
                    if (original.TryGetValue(t, out var existing))
                    {
                        filledRows.Add(existing);
                        for (int i = 0; i < items.Count; i++)
                            if (existing.Count > i + 1 && existing[i + 1] != null) prevValues[i] = existing[i + 1];
                        continue;
                    }
                }
                var row = new List<object?> { t };
                for (int i = 0; i < items.Count; i++)
                {
                    row.Add(q.Fill switch
                    {
                        FillMode.Zero => 0,
                        FillMode.Number => q.FillValue,
                        FillMode.Previous => prevValues[i],
                        FillMode.Linear => LinearFill(validByCol[i], t),
                        _ => null
                    });
                }
                filledRows.Add(row);
            }
            series.Values = filledRows.OrderBy(r => ParseTimeNs(r[0])).ToList();
        }
    }

    static List<Point> ApplyTagFilters(List<Point> pts, List<TagFilter> filters)
    {
        if (filters.Count == 0) return pts;
        return pts.Where(point => MatchesTagFilters(point, filters)).ToList();
    }

    static List<Point> ApplyOrTagFilters(List<Point> pts, List<List<TagFilter>> orGroups)
    {
        if (orGroups.Count == 0) return pts;
        return pts.Where(point => MatchesOrTagFilters(point, orGroups)).ToList();
    }

    static List<Point> ApplyFieldFilters(List<Point> pts, List<FieldFilter> filters)
    {
        if (filters.Count == 0) return pts;
        return pts.Where(p =>
        {
            foreach (var f in filters)
            {
                if (!p.Fields.TryGetValue(f.Field, out var fv)) return false;
                var numVal = fv.AsDouble();
                if (!numVal.HasValue) return false;
                var ok = f.Op switch
                {
                    FieldOp.Eq => Math.Abs(numVal.Value - f.Value) < 1e-9,
                    FieldOp.Neq => Math.Abs(numVal.Value - f.Value) >= 1e-9,
                    FieldOp.Gt => numVal.Value > f.Value,
                    FieldOp.Gte => numVal.Value >= f.Value,
                    FieldOp.Lt => numVal.Value < f.Value,
                    FieldOp.Lte => numVal.Value <= f.Value,
                    _ => false
                };
                if (!ok) return false;
            }
            return true;
        }).ToList();
    }

    static void Delete(TsdbEngine e, string db, ParsedQuery q)
    {
        var targetDb = q.SourceDatabase ?? db;
        var targetRp = q.SourceRpName;
        if (!HasTagFilters(q) && q.FieldFilters.Count == 0)
        {
            if (targetRp != null)
                e.DeleteFromMeasurement(targetDb, targetRp, q.Measurement!, q.MinTimeNs, q.MaxTimeNs);
            else
                e.DeleteFromMeasurement(targetDb, q.Measurement!, q.MinTimeNs, q.MaxTimeNs);
            return;
        }

        if (targetRp != null)
        {
            e.DeleteFromMeasurement(targetDb, targetRp, q.Measurement!, q.MinTimeNs, q.MaxTimeNs, p =>
                PassesTagFilters(p, q) && MatchesFieldFilters(p, q.FieldFilters));
            return;
        }

        e.DeleteFromMeasurement(targetDb, q.Measurement!, q.MinTimeNs, q.MaxTimeNs, p =>
            PassesTagFilters(p, q) && MatchesFieldFilters(p, q.FieldFilters));
    }

    static void DropSeries(TsdbEngine e, string db, ParsedQuery q)
    {
        var measurements = q.Measurements.Count > 0
            ? q.Measurements
            : q.Measurement != null ? [q.Measurement] : e.ListMeasurements(db).ToList();
        foreach (var measurement in measurements)
        {
            var points = e.Meta.ListRetentionPolicies(db)
                .Select(r => r.Name)
                .DefaultIfEmpty(e.GetDefaultRpName(db))
                .SelectMany(rp => e.ReadAllPoints(db, rp, measurement, q.MinTimeNs, q.MaxTimeNs, fieldFilters: q.FieldFilters))
                .ToList();
            points = points.Where(point => PassesTagFilters(point, q)).ToList();
            points = ApplyFieldFilters(points, q.FieldFilters);
            var series = points.Select(p => SeriesKey.From(p).TagsCanonical).Distinct(StringComparer.Ordinal).ToList();
            if (!HasTagFilters(q) && q.FieldFilters.Count == 0 && series.Count == 0)
                series = e.ListSeries(db, measurement).ToList();
            e.DropSeries(db, measurement, series);
        }
    }

    // P1 Last Value Cache fast path — write-path updated, footer-validated, AOT-friendly dictionary lookup (<10ms)
    List<QuerySeries>? TryServeFromLastValueCache(TsdbEngine e, string sourceDb, string sourceRp, ParsedQuery q, HashSet<string>? seriesFilter, QueryExecutionReport report, CancellationToken cancellationToken)
    {
        // Only measurement-scoped queries, no subquery, no time GROUP BY
        if (string.IsNullOrWhiteSpace(q.Measurement) || q.Subquery != null || q.GroupByNs.HasValue) return null;
        if (q.IntoTarget != null) return null; // SELECT INTO must write, not cache-read
        // Time filter excluding cached latest requires scan for older point — fall back if cached ts outside range
        // Field filters would need value inspection — fall back
        if (q.FieldFilters.Count > 0) return null;
        if (q.HasOrFilters) return null;
        // A null seriesFilter means BuildSeriesFilter could not resolve every tag predicate (for
        // example a predicate that is ambiguous with a string field). Never serve cached points
        // without applying those predicates; fall back to the point-by-point scan instead.
        if (seriesFilter == null && q.TagFilters.Count > 0) return null;
        // last() path
        var isLastFunc = q.Select.Count > 0 && q.Select.All(s => s.Func == "last");
        if (isLastFunc)
        {
            var cached = TryServeLastFunctionViaCache(e, sourceDb, sourceRp, q, seriesFilter, report, cancellationToken);
            if (cached != null) report.UsedLastValueCache = true;
            return cached;
        }
        // raw "current value" path: SELECT * or SELECT field1,field2 ORDER BY time DESC LIMIT 1
        var isRawCurrent = q.Select.All(s => string.IsNullOrEmpty(s.Func) && !s.IsDistinct) && !q.GroupByNs.HasValue && q.Desc && q.Limit.HasValue && q.Limit.Value == 1 && (q.Offset ?? 0) == 0;
        if (isRawCurrent)
        {
            var raw = TryServeRawLastViaCache(e, sourceDb, sourceRp, q, seriesFilter, report);
            if (raw != null) report.UsedLastValueCache = true;
            return raw;
        }
        return null;
    }

    List<QuerySeries>? TryServeLastFunctionViaCache(TsdbEngine e, string db, string rp, ParsedQuery q, HashSet<string>? seriesFilter, QueryExecutionReport report, CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        var measurement = q.Measurement!;
        // resolve allowed series canonicals
        HashSet<string> allowed;
        if (seriesFilter != null) allowed = new HashSet<string>(seriesFilter, StringComparer.Ordinal);
        else
        {
            var all = e.ListSeries(db, measurement);
            if (all.Count == 0) return [new() { Name = ResolveResultMeasurementName(q), Columns = ["time", .. q.Select.Select(s => s.Alias)], Values = [] }];
            allowed = new HashSet<string>(all, StringComparer.Ordinal);
        }
        if (allowed.Count == 0) return [new() { Name = ResolveResultMeasurementName(q), Columns = ["time", .. q.Select.Select(s => s.Alias)], Values = [] }];
        // fetch cached points, check completeness and time bounds
        var cachedPoints = new List<Point>(allowed.Count);
        foreach (var tags in allowed)
        {
            if (!e.TryGetLastValue(db, rp, measurement, tags, out var pt))
            {
                // cache miss — try to backfill from segments (single last point) then retry cache
                var backfilled = BackfillLastValueCacheEntry(e, db, rp, measurement, tags, ct);
                if (backfilled == null) return null; // cannot serve from cache
                pt = backfilled;
            }
            // time range filter check — if cached not in range, older last within range needed => fallback
            if (q.MinTimeNs.HasValue && pt.TimestampNs < q.MinTimeNs.Value) return null;
            if (q.MaxTimeNs.HasValue && pt.TimestampNs > q.MaxTimeNs.Value) return null;
            // LAST(field) selects the latest point that *has that field*. If the newest cached
            // point lacks a requested field, an older point may be the answer, so use the normal
            // scan path instead of returning an incomplete cache result.
            if (q.Select.Any(s => !pt.Fields.ContainsKey(s.Field))) return null;
            if (e.Tombstones.HasTombstones(db) && e.Tombstones.FilterDeleted(db, [pt], rp).Count == 0) return null; // tombstoned
            cachedPoints.Add(pt);
        }
        // verify requested fields exist in at least one cached point, else last(field) would be null correctly but we can still answer (empty)
        // grouping
        var resultMeasurement = ResolveResultMeasurementName(q);
        // No GROUP BY tag: global last
        if (q.GroupByTags.Count == 0 && !q.GroupByAllTags)
        {
            // Reuse existing function logic over the small cachedPoints set (<10ms)
            var rows = BuildFunctionRows(cachedPoints, q.Select.Where(s => s.Func != "").ToList(), ct);
            rows = OrderRowsByTime(rows, q.Desc);
            var rowLimit = EffectiveRowLimit(q);
            var skippedRows = rows.Skip(q.Offset ?? 0);
            rows = (rowLimit.HasValue ? skippedRows.Take(rowLimit.Value) : skippedRows).ToList();
            EnsureWithinLimit(rows.Count);
            var cols = new List<string> { "time" };
            cols.AddRange(q.Select.Select(s => s.Alias));
            return [new QuerySeries { Name = resultMeasurement, Columns = cols, Values = rows }];
        }
        // GROUP BY tag(s) or GROUP BY * => per-group last
        var grouped = GroupPointsByTag(cachedPoints, q.GroupByTags, q.GroupByAllTags);
        var result = new List<QuerySeries>(grouped.Count);
        foreach (var kv in grouped)
        {
            var groupPoints = kv.Value;
            var rows = BuildFunctionRows(groupPoints, q.Select.Where(s => s.Func != "").ToList(), ct);
            rows = OrderRowsByTime(rows, q.Desc);
            var rowLimit = EffectiveRowLimit(q);
            var skippedRows = rows.Skip(q.Offset ?? 0);
            rows = (rowLimit.HasValue ? skippedRows.Take(rowLimit.Value) : skippedRows).ToList();
            if (rows.Count == 0) continue;
            var cols = new List<string> { "time" };
            cols.AddRange(q.Select.Select(s => s.Alias));
            result.Add(new QuerySeries { Name = resultMeasurement, Tags = kv.Key, Columns = cols, Values = rows });
        }
        // order groups by tag for determinism
        result.Sort((a, b) => string.Compare(string.Join(",", (a.Tags ?? new()).OrderBy(k => k.Key).Select(k => k.Key + "=" + k.Value)), string.Join(",", (b.Tags ?? new()).OrderBy(k => k.Key).Select(k => k.Key + "=" + k.Value)), StringComparison.Ordinal));
        return result;
    }

    List<QuerySeries>? TryServeRawLastViaCache(TsdbEngine e, string db, string rp, ParsedQuery q, HashSet<string>? seriesFilter, QueryExecutionReport report)
    {
        var measurement = q.Measurement!;
        HashSet<string> allowed;
        if (seriesFilter != null) allowed = new HashSet<string>(seriesFilter, StringComparer.Ordinal);
        else
        {
            var all = e.ListSeries(db, measurement);
            if (all.Count == 0) return [new() { Name = ResolveResultMeasurementName(q), Columns = ["time"], Values = [] }];
            allowed = new HashSet<string>(all, StringComparer.Ordinal);
        }
        if (allowed.Count == 0) return [new() { Name = ResolveResultMeasurementName(q), Columns = ["time"], Values = [] }];
        var cachedPoints = new List<Point>(allowed.Count);
        foreach (var tags in allowed)
        {
            if (!e.TryGetLastValue(db, rp, measurement, tags, out var pt))
            {
                var backfilled = BackfillLastValueCacheEntry(e, db, rp, measurement, tags, CancellationToken.None);
                if (backfilled == null) return null;
                pt = backfilled;
            }
            if (q.MinTimeNs.HasValue && pt.TimestampNs < q.MinTimeNs.Value) return null;
            if (q.MaxTimeNs.HasValue && pt.TimestampNs > q.MaxTimeNs.Value) return null;
            if (e.Tombstones.HasTombstones(db) && e.Tombstones.FilterDeleted(db, [pt], rp).Count == 0) return null;
            cachedPoints.Add(pt);
        }
        var resultMeasurement = ResolveResultMeasurementName(q);
        var isStar = q.Select.Count == 1 && q.Select[0].Field == "*";
        var requestedFields = isStar ? null : new HashSet<string>(q.Select.Select(s => s.Field), StringComparer.Ordinal);
        // Mirror the full-scan raw schema exactly: tag keys become columns, fields follow the
        // SELECT alias, and a * query expands to the measurement's field keys.
        var fieldList = ResolveRawFields(e, db, q, requestedFields);
        if (isStar && fieldList.Count == 0)
            fieldList = cachedPoints.SelectMany(p => p.Fields.Keys).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList();
        var fieldColumns = isStar ? new List<string>(fieldList) : q.Select.Select(s => s.Alias).ToList();
        var tagKeys = ResolveRawTags(e, db, measurement);
        for (var i = fieldList.Count - 1; i >= 0; i--)
        {
            if (!tagKeys.Contains(fieldList[i], StringComparer.Ordinal)) continue;
            fieldList.RemoveAt(i);
            fieldColumns.RemoveAt(i);
        }

        // GROUP BY handling for raw current value
        if (q.GroupByTags.Count == 0 && !q.GroupByAllTags)
        {
            // global raw last — single most recent point among cached
            var latest = cachedPoints.OrderByDescending(p => p.TimestampNs).FirstOrDefault();
            if (latest == null) return [new() { Name = resultMeasurement, Columns = ["time"], Values = [] }];
            var cols = new List<string> { "time" };
            cols.AddRange(tagKeys);
            cols.AddRange(fieldColumns);
            var row = new List<object?>(cols.Count) { latest.TimestampNs };
            foreach (var tag in tagKeys)
                row.Add(latest.Tags.TryGetValue(tag, out var tagValue) ? tagValue : null);
            foreach (var field in fieldList)
                row.Add(latest.Fields.TryGetValue(field, out var fv) ? fv.ToObject() : null);
            return ApplySeriesWindow([new QuerySeries
            {
                Name = resultMeasurement,
                Columns = cols,
                Values = [row],
                TagColumns = new HashSet<string>(tagKeys, StringComparer.Ordinal)
            }], q.SeriesOffset, q.SeriesLimit);
        }
        var grouped = GroupPointsByTag(cachedPoints, q.GroupByTags, q.GroupByAllTags);
        var result = new List<QuerySeries>(grouped.Count);
        foreach (var kv in grouped)
        {
            var latest = kv.Value.OrderByDescending(p => p.TimestampNs).First();
            var cols = new List<string> { "time" };
            cols.AddRange(fieldColumns);
            var row = new List<object?>(cols.Count) { latest.TimestampNs };
            foreach (var field in fieldList) row.Add(latest.Fields.TryGetValue(field, out var fv) ? fv.ToObject() : null);
            result.Add(new QuerySeries { Name = resultMeasurement, Tags = kv.Key.Count > 0 ? kv.Key : null, Columns = cols, Values = [row] });
        }
        result.Sort((a, b) => string.Compare(string.Join(",", (a.Tags ?? new()).OrderBy(k => k.Key).Select(k => k.Key + "=" + k.Value)), string.Join(",", (b.Tags ?? new()).OrderBy(k => k.Key).Select(k => k.Key + "=" + k.Value)), StringComparison.Ordinal));
        return ApplySeriesWindow(result, q.SeriesOffset, q.SeriesLimit);
    }

    static Dictionary<Dictionary<string,string>, List<Point>> GroupPointsByTag(List<Point> points, List<string> groupByTags, bool groupByAllTags)
    {
        var groups = new Dictionary<string, (Dictionary<string,string> Tags, List<Point> Points)>(StringComparer.Ordinal);
        // ponytail: keys are built from a fixed sorted tag order without allocating a tag dictionary
        // per point — the dictionary is only materialized when a group is first created.
        var sortedTags = groupByTags.OrderBy(k => k, StringComparer.Ordinal).ToList();
        foreach (var p in points)
        {
            string key;
            if (groupByAllTags)
            {
                key = SeriesKey.From(p).TagsCanonical;
            }
            else
            {
                key = BuildGroupByTagKey(p.Tags, sortedTags, groupByAllTags: false);
            }
            if (!groups.TryGetValue(key, out var entry))
            {
                Dictionary<string,string> keyTags;
                if (groupByAllTags)
                    keyTags = new Dictionary<string,string>(p.Tags, StringComparer.Ordinal);
                else
                {
                    keyTags = new Dictionary<string,string>(StringComparer.Ordinal);
                    foreach (var g in sortedTags)
                        if (p.Tags.TryGetValue(g, out var v)) keyTags[g] = v;
                }
                entry = (keyTags, new List<Point>());
                groups[key] = entry;
            }
            entry.Points.Add(p);
        }
        var res = new Dictionary<Dictionary<string,string>, List<Point>>(DictionaryComparer.Instance);
        foreach (var kv in groups) res[kv.Value.Tags] = kv.Value.Points;
        return res;
    }

    sealed class DictionaryComparer : IEqualityComparer<Dictionary<string,string>>
    {
        public static readonly DictionaryComparer Instance = new();
        public bool Equals(Dictionary<string,string>? x, Dictionary<string,string>? y) => x == y || (x != null && y != null && x.Count == y.Count && x.OrderBy(k => k.Key).SequenceEqual(y.OrderBy(k => k.Key)));
        public int GetHashCode(Dictionary<string,string> obj) { var h = 17; foreach (var kv in obj.OrderBy(k => k.Key)) { h = h * 31 + kv.Key.GetHashCode(); h = h * 31 + kv.Value.GetHashCode(); } return h; }
    }

    Point? BackfillLastValueCacheEntry(TsdbEngine e, string db, string rp, string measurement, string tagsCanonical, CancellationToken ct)
    {
        // footer-assisted backfill: read the single most recent point for this series from segments/buffer
        // Use existing TryReadSeriesDescending limit 1 (buffer+segments, validated via footer maxTime)
        var read = e.TryReadSeriesDescending(db, rp, measurement, tagsCanonical, null, null, null, 1, ct);
        if (read != null && read.Points.Count > 0)
        {
            var pt = read.Points[0];
            e.LastValueCache.Update(db, rp, pt);
            return pt;
        }
        // also try buffered alone
        var buf = e.TryReadBufferedSeriesDescending(db, rp, measurement, tagsCanonical, null, null, null, 1, ct);
        if (buf != null && buf.Points.Count > 0)
        {
            var pt = buf.Points[0];
            e.LastValueCache.Update(db, rp, pt);
            return pt;
        }
        return null;
    }

    List<QuerySeries> SelectFunctions(List<Point> pts, ParsedQuery q, CancellationToken cancellationToken, string resultMeasurement)
    {
        var series = new QuerySeries
        {
            Name = resultMeasurement,
            Columns = ["time"]
        };
        series.Columns.AddRange(q.Select.Select(s => s.Alias));

        var rows = BuildFunctionRows(pts, q.Select.Where(s => s.Func != "").ToList(), cancellationToken);
        rows = OrderRowsByTime(rows, q.Desc);
        var rowLimit = EffectiveRowLimit(q);
        var skippedRows = rows.Skip(q.Offset ?? 0);
        rows = (rowLimit.HasValue ? skippedRows.Take(rowLimit.Value) : skippedRows).ToList();
        EnsureWithinLimit(rows.Count);
        series.Values = rows;
        return ApplySeriesWindow([series], q.SeriesOffset, q.SeriesLimit);
    }

    static List<List<object?>> BuildFunctionRows(List<Point> pts, List<SelectItem> items, CancellationToken cancellationToken)
    {
        if (items.Count == 0) return [];
        var timelines = items.Select(item => BuildFunctionSeries(pts, item)).ToList();
        var allTimes = timelines.SelectMany(t => t.Keys).Distinct().Order().ToList();
        var rows = new List<List<object?>>();
        foreach (var time in allTimes)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var row = new List<object?> { time };
            foreach (var timeline in timelines)
                row.Add(timeline.TryGetValue(time, out var value) ? value : null);
            rows.Add(row);
        }
        return rows;
    }

    static SortedDictionary<long, object?> BuildFunctionSeries(List<Point> pts, SelectItem item)
    {
        if (item.Func == "count" && item.Field == "*")
        {
            var countResult = new SortedDictionary<long, object?>();
            if (pts.Count > 0) countResult[pts.Max(p => p.TimestampNs)] = (long)pts.Count;
            return countResult;
        }

        var fieldValues = pts
            .Where(point => point.Fields.ContainsKey(item.Field))
            .Select(point => (point.TimestampNs, Value: point.Fields[item.Field]))
            .OrderBy(point => point.TimestampNs)
            .ToList();
        if (item.Func == "mode" && fieldValues.Count > 0)
        {
            var mode = fieldValues.GroupBy(value => value.Value)
                .OrderByDescending(group => group.Count())
                .ThenBy(group => group.Min(value => value.TimestampNs))
                .First();
            return new SortedDictionary<long, object?> { [mode.Last().TimestampNs] = mode.Key.ToObject() };
        }
        if (item.Func is "count" or "first" or "last" && fieldValues.Count > 0)
        {
            var timestamp = item.Func == "first" ? fieldValues[0].TimestampNs : fieldValues[^1].TimestampNs;
            return new SortedDictionary<long, object?>
            {
                [timestamp] = Calc(fieldValues.Select(value => value.Value).ToList(), item.Func, isCountDistinct: item.IsCountDistinct)
            };
        }

        var values = fieldValues
            .Where(value => value.Value.AsDouble().HasValue)
            .Select(value => (value.TimestampNs, Value: value.Value.AsDouble()!.Value))
            .ToList();

        var result = new SortedDictionary<long, object?>();
        if (values.Count == 0) return result;

        switch (item.Func)
        {
            case "difference":
                for (int i = 1; i < values.Count; i++) result[values[i].TimestampNs] = values[i].Value - values[i - 1].Value;
                break;
            case "non_negative_difference":
                for (int i = 1; i < values.Count; i++)
                {
                    var diff = values[i].Value - values[i - 1].Value;
                    if (diff >= 0) result[values[i].TimestampNs] = diff;
                }
                break;
            case "derivative":
            case "non_negative_derivative":
                var unitNs = item.UnitNs ?? 1_000_000_000L;
                for (int i = 1; i < values.Count; i++)
                {
                    var deltaNs = values[i].TimestampNs - values[i - 1].TimestampNs;
                    if (deltaNs <= 0) continue;
                    var rate = (values[i].Value - values[i - 1].Value) * unitNs / deltaNs;
                    if (item.Func != "non_negative_derivative" || rate >= 0)
                        result[values[i].TimestampNs] = rate;
                }
                break;
            case "abs":
            case "ceil":
            case "floor":
            case "round":
            case "sqrt":
            case "exp":
            case "log":
            case "log2":
            case "ln":
            case "sin":
            case "cos":
            case "tan":
            case "atan2":
                foreach (var value in values)
                    result[value.TimestampNs] = item.Func switch
                    {
                        "abs" => Math.Abs(value.Value),
                        "ceil" => Math.Ceiling(value.Value),
                        "floor" => Math.Floor(value.Value),
                        "round" => Math.Round(value.Value, (int)item.Param),
                        "sqrt" => Math.Sqrt(value.Value),
                        "exp" => Math.Exp(value.Value),
                        "log" => Math.Log(value.Value),
                        "log2" => Math.Log2(value.Value),
                        "sin" => Math.Sin(value.Value),
                        "cos" => Math.Cos(value.Value),
                        "tan" => Math.Tan(value.Value),
                        // Pragmatic subset: ATAN2(field, constant) treats the second argument as x.
                        "atan2" => Math.Atan2(value.Value, item.Param),
                        _ => Math.Log(value.Value)
                    };
                break;
            case "moving_average":
                var window = Math.Max(1, (int)item.Param);
                for (int i = window - 1; i < values.Count; i++)
                    result[values[i].TimestampNs] = values.Skip(i - window + 1).Take(window).Average(v => v.Value);
                break;
            case "cumulative_sum":
                double sum = 0;
                foreach (var value in values) { sum += value.Value; result[value.TimestampNs] = sum; }
                break;
            case "integral":
                var integralUnitNs = item.UnitNs ?? 1_000_000_000L;
                double area = 0;
                for (int i = 1; i < values.Count; i++)
                {
                    var deltaNs = values[i].TimestampNs - values[i - 1].TimestampNs;
                    if (deltaNs <= 0) continue;
                    area += ((values[i - 1].Value + values[i].Value) / 2.0) * deltaNs / integralUnitNs;
                    result[values[i].TimestampNs] = area;
                }
                break;
            case "top":
                AddRankedValues(result, values.OrderByDescending(v => v.Value).ThenBy(v => v.TimestampNs), item.Param);
                break;
            case "bottom":
                AddRankedValues(result, values.OrderBy(v => v.Value).ThenBy(v => v.TimestampNs), item.Param);
                break;
            case "sample":
                AddSampledValues(result, values, item.Param);
                break;
            case "elapsed":
                var elapsedUnitNs = item.UnitNs ?? 1_000_000_000L;
                for (int i = 1; i < values.Count; i++) result[values[i].TimestampNs] = (values[i].TimestampNs - values[i - 1].TimestampNs) / (double)elapsedUnitNs;
                break;
            case "holt_winters":
            case "holt_winters_with_monthly":
                CalcHoltWinters(values, (int)item.Param, (int)item.Param2, result);
                break;
            default:
                var pairs = BuildValuePairs(pts, item.Field);
                result[values[^1].TimestampNs] = Calc(pairs.Select(p => p.Value).ToList(), item.Func, item.Param, pairs.Select(p => p.TimestampNs).ToList(), item.UnitNs, item.IsCountDistinct);
                break;
        }
        return result;
    }

    static object? Calc(List<FieldValue> vs, string fn, double param = 0, List<long>? timestamps = null, long? unitNs = null, bool isCountDistinct = false)
    {
        if (fn == "count") return isCountDistinct ? vs.Distinct().LongCount() : (long)vs.Count;
        if (vs.Count == 0) return null;
        if (fn == "mode")
            return vs.GroupBy(value => value).OrderByDescending(group => group.Count()).First().Key.ToObject();
        var nums = vs.Select(v => v.AsDouble()).Where(x => x.HasValue).Select(x => x!.Value).ToList();
        var effectiveUnitNs = unitNs ?? 1_000_000_000L;
        return fn switch
        {
            "sum" => nums.Count == 0 ? null : nums.Sum(),
            "mean" => nums.Count == 0 ? null : nums.Average(),
            "min" => nums.Count == 0 ? null : nums.Min(),
            "max" => nums.Count == 0 ? null : nums.Max(),
            "first" => vs[0].ToObject(),
            "last" => vs[^1].ToObject(),
            "spread" => nums.Count == 0 ? null : nums.Max() - nums.Min(),
            "stddev" => nums.Count < 2 ? null : StdDev(nums),
            "median" => nums.Count == 0 ? null : Percentile(nums, 50),
            "percentile" => nums.Count == 0 ? null : Percentile(nums, param),
            "derivative" => CalcDerivative(timestamps, nums, false, effectiveUnitNs),
            "non_negative_derivative" => CalcDerivative(timestamps, nums, true, effectiveUnitNs),
            "difference" => nums.Count < 2 ? null : nums[^1] - nums[0],
            "non_negative_difference" => nums.Count < 2 || nums[^1] < nums[0] ? null : nums[^1] - nums[0],
            "abs" => nums.Count == 0 ? null : Math.Abs(nums[^1]),
            "ceil" => nums.Count == 0 ? null : Math.Ceiling(nums[^1]),
            "floor" => nums.Count == 0 ? null : Math.Floor(nums[^1]),
            "round" => nums.Count == 0 ? null : Math.Round(nums[^1]),
            "sqrt" => nums.Count == 0 ? null : Math.Sqrt(nums[^1]),
            "exp" => nums.Count == 0 ? null : Math.Exp(nums[^1]),
            "log" => nums.Count == 0 ? null : Math.Log(nums[^1]),
            "log2" => nums.Count == 0 ? null : Math.Log2(nums[^1]),
            "ln" => nums.Count == 0 ? null : Math.Log(nums[^1]),
            "sin" => nums.Count == 0 ? null : Math.Sin(nums[^1]),
            "cos" => nums.Count == 0 ? null : Math.Cos(nums[^1]),
            "tan" => nums.Count == 0 ? null : Math.Tan(nums[^1]),
            "atan2" => nums.Count == 0 ? null : Math.Atan2(nums[^1], param),
            "cumulative_sum" => nums.Count == 0 ? null : nums.Sum(),
            "moving_average" => nums.Count == 0 ? null : nums.Average(),
            "integral" => timestamps == null ? null : CalcIntegral(timestamps, nums, effectiveUnitNs),
            "histogram" => nums.Count == 0 ? 0L : (long)nums.Count(v => v <= param),
            _ => null
        };
    }

    /// <summary>
    /// Holt-Winters multiplicative forecasting. Produces <paramref name="predictions"/> future
    /// values at timestamps continuing from the last input point, spaced by the average interval.
    /// Returns an empty result (no forecast) when season_length is invalid or there are fewer
    /// than two full seasons of data, matching InfluxDB behavior.
    /// </summary>
    static void CalcHoltWinters(List<(long TimestampNs, double Value)> values, int predictions, int seasonLength, SortedDictionary<long, object?> result)
    {
        if (values.Count == 0 || predictions <= 0 || seasonLength < 1) return;
        var m = Math.Min(seasonLength, values.Count);
        var ys = values.Select(v => v.Value).ToArray();
        var n = ys.Length;

        // Average interval between consecutive points, used to space the forecast timestamps.
        long intervalNs = 0;
        if (n >= 2)
        {
            long total = 0;
            for (var i = 1; i < n; i++) total += values[i].TimestampNs - values[i - 1].TimestampNs;
            intervalNs = total / (n - 1);
        }
        if (intervalNs <= 0) intervalNs = 1_000_000_000L;
        var lastTs = values[^1].TimestampNs;

        // Need at least two full seasons to initialize the seasonal components.
        if (n < 2 * m)
            return;

        // Initial level = average of the first season.
        var level = 0.0;
        for (var i = 0; i < m; i++) level += ys[i];
        level /= m;

        // Initial trend = (avg second season - avg first season) / m.
        var season2 = 0.0;
        for (var i = m; i < 2 * m; i++) season2 += ys[i];
        season2 /= m;
        var trend = (season2 - level) / m;

        // Initial seasonal indices (multiplicative).
        var seasonal = new double[m];
        for (var i = 0; i < m; i++) seasonal[i] = ys[i] / (level != 0 ? level : 1.0);

        const double alpha = 0.4, beta = 0.1, gamma = 0.3;
        for (var t = m; t < n; t++)
        {
            var prevLevel = level;
            var sIdx = t % m;
            level = alpha * (ys[t] / seasonal[sIdx]) + (1 - alpha) * (prevLevel + trend);
            trend = beta * (level - prevLevel) + (1 - beta) * trend;
            seasonal[sIdx] = gamma * (ys[t] / level) + (1 - gamma) * seasonal[sIdx];
        }

        for (var h = 1; h <= predictions; h++)
        {
            var sIdx = (n - m + (h - 1)) % m;
            var forecast = (level + h * trend) * seasonal[sIdx];
            result[lastTs + h * intervalNs] = forecast;
        }
    }

    static double StdDev(List<double> nums)
    {
        if (nums.Count < 2) return 0;
        var mean = nums.Average();
        var sumSq = nums.Sum(x => (x - mean) * (x - mean));
        return Math.Sqrt(sumSq / (nums.Count - 1));
    }

    static double Percentile(List<double> nums, double p)
    {
        if (nums.Count == 0) return 0;
        var sorted = nums.Order().ToList();
        var rank = (p / 100.0) * (sorted.Count - 1);
        var lower = (int)Math.Floor(rank);
        var upper = (int)Math.Ceiling(rank);
        if (lower == upper) return sorted[lower];
        return sorted[lower] + (rank - lower) * (sorted[upper] - sorted[lower]);
    }

    static double? CalcDerivative(List<long>? timestamps, List<double> nums, bool nonNegative, long unitNs)
    {
        if (timestamps == null || timestamps.Count < 2 || nums.Count < 2) return null;
        var valDiff = nums[^1] - nums[0];
        var timeDiffNs = timestamps[^1] - timestamps[0];
        if (timeDiffNs <= 0) return null;
        var rate = valDiff * unitNs / timeDiffNs;
        if (nonNegative && rate < 0) return null;
        return rate;
    }

    static double? CalcIntegral(List<long> timestamps, List<double> nums, long unitNs)
    {
        if (timestamps.Count < 2 || nums.Count < 2) return null;
        double area = 0;
        for (int i = 1; i < Math.Min(timestamps.Count, nums.Count); i++)
        {
            var deltaNs = timestamps[i] - timestamps[i - 1];
            if (deltaNs <= 0) continue;
            area += ((nums[i - 1] + nums[i]) / 2.0) * deltaNs / unitNs;
        }
        return area;
    }

    /// <summary>
    /// Active query registry for SHOW QUERIES / KILL QUERY.
    /// </summary>
    static long _nextQueryId;
    static readonly Dictionary<long, ActiveQueryInfo> _activeQueries = new();
    static readonly object _activeQueriesLock = new();

    record ActiveQueryInfo(long Id, string Query, string? Database, long StartedAtMs, CancellationTokenSource Cancellation);

    static long RegisterActiveQuery(string query, string? db, CancellationTokenSource cancellation)
    {
        lock (_activeQueriesLock)
        {
            var id = ++_nextQueryId;
            _activeQueries[id] = new ActiveQueryInfo(id, query, db, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(), cancellation);
            return id;
        }
    }

    static void UnregisterActiveQuery(long id)
    {
        lock (_activeQueriesLock)
        {
            _activeQueries.Remove(id);
        }
    }

    static bool CancelQuery(long id)
    {
        CancellationTokenSource? cancellation;
        lock (_activeQueriesLock)
            cancellation = _activeQueries.GetValueOrDefault(id)?.Cancellation;
        if (cancellation == null) return false;
        cancellation.Cancel();
        return true;
    }

    List<QuerySeries>? ShowQueries()
    {
        lock (_activeQueriesLock)
        {
            return [new()
            {
                Name = "queries",
                Columns = ["qid", "query", "database", "duration"],
                Values = _activeQueries.Values
                    .Select(q => new List<object?>
                    {
                        (long)q.Id,
                        q.Query,
                        q.Database ?? "",
                        DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() - q.StartedAtMs
                    })
                    .ToList()
            }];
        }
    }

    List<QuerySeries>? KillQueryResult(ParsedQuery q)
    {
        if (q.KillQueryId.HasValue && !CancelQuery(q.KillQueryId.Value))
            throw new InvalidOperationException($"no such query: {q.KillQueryId.Value}");
        return null;
    }

    List<QuerySeries>? ExplainQuery(TsdbEngine e, string? db, ParsedQuery q, CancellationToken cancellationToken, QueryExecutionReport report)
    {
        var inner = q.ExplainedQuery ?? throw new InvalidOperationException("EXPLAIN query is missing its SELECT statement");
        var innerReport = new QueryExecutionReport();
        var sw = System.Diagnostics.Stopwatch.StartNew();
        using var phases = q.ExplainAnalyze ? new ReadPhaseProfile() : null;
        if (q.ExplainAnalyze)
        {
            try { Run(e, db, inner, cancellationToken, innerReport); }
            catch (OperationCanceledException) { throw; }
            catch (Exception ex) { innerReport.Error = ex.Message; }
        }
        sw.Stop();

        var rows = new List<List<object?>>
        {
            new() { "QUERY PLAN", "SCAN" },
            new() { "measurement", inner.Measurement ?? "" },
            new() { "scanned_points", (long)innerReport.ScannedPoints },
            new() { "rows_returned", (long)innerReport.RowsReturned },
            new() { "duration_ms", sw.ElapsedMilliseconds },
            new() { "used_series_index_pushdown", innerReport.UsedSeriesIndexPushdown },
            new() { "used_aggregate_pushdown", innerReport.UsedAggregatePushdown },
            new() { "used_streaming_raw_select", innerReport.UsedStreamingRawSelect },
            new() { "used_projected_column_scan", innerReport.UsedProjectedColumnScan },
            new() { "estimated_input_bytes", innerReport.EstimatedInputBytes },
            new() { "estimated_result_bytes", innerReport.EstimatedResultBytes },
            new() { "segment_columns_read", innerReport.SegmentColumnsRead },
            new() { "points_materialized", innerReport.PointsMaterialized },
        };
        if (phases != null)
        {
            foreach (var (phase, name) in new[]
            {
                (ReadPhaseProfile.Phase.Projection, "projected_read"),
                (ReadPhaseProfile.Phase.Planning, "projected_plan"),
                (ReadPhaseProfile.Phase.OpenSegment, "segment_open"),
                (ReadPhaseProfile.Phase.VerifyCrc, "crc_verify"),
                (ReadPhaseProfile.Phase.Payload, "column_payload"),
                (ReadPhaseProfile.Phase.Decode, "column_decode"),
                (ReadPhaseProfile.Phase.Aggregate, "projected_aggregate"),
                (ReadPhaseProfile.Phase.OffsetIndexBuild, "offset_index_build")
            })
            {
                rows.Add(new() { name + "_ms", phases.Milliseconds(phase) });
                rows.Add(new() { name + "_calls", phases.Calls(phase) });
            }
            rows.Add(new() { "timestamp_memo_hits", phases.Calls(ReadPhaseProfile.Phase.TimestampMemoHit) });
            rows.Add(new() { "value_memo_hits", phases.Calls(ReadPhaseProfile.Phase.ValueMemoHit) });
            rows.Add(new() { "offset_index_block_reads", phases.Calls(ReadPhaseProfile.Phase.OffsetIndexBlock) });
        }
        if (!string.IsNullOrEmpty(innerReport.Error))
            rows.Add(new() { "error", innerReport.Error });

        return [new() { Name = "explain", Columns = ["KEY", "VALUE"], Values = rows }];
    }

    static List<(long TimestampNs, FieldValue Value)> BuildValuePairs(List<Point> points, string field)
    {
        if (field == "*")
            return points.OrderBy(p => p.TimestampNs)
                .Select(p => (p.TimestampNs, FieldValue.FromInteger(p.Fields.Count)))
                .ToList();

        return points
            .Where(p => p.Fields.ContainsKey(field))
            .OrderBy(p => p.TimestampNs)
            .Select(p => (p.TimestampNs, p.Fields[field]))
            .ToList();
    }

    static void AddRankedValues(SortedDictionary<long, object?> result, IEnumerable<(long TimestampNs, double Value)> ordered, double param)
    {
        var take = Math.Max(1, (int)param);
        foreach (var value in ordered.Take(take))
            result[value.TimestampNs] = value.Value;
    }

    static void AddSampledValues(SortedDictionary<long, object?> result, List<(long TimestampNs, double Value)> values, double param)
    {
        var take = Math.Max(1, (int)param);
        if (values.Count <= take)
        {
            foreach (var value in values) result[value.TimestampNs] = value.Value;
            return;
        }

        var step = (double)(values.Count - 1) / Math.Max(1, take - 1);
        var used = new HashSet<int>();
        for (int i = 0; i < take; i++)
        {
            var index = (int)Math.Round(i * step, MidpointRounding.AwayFromZero);
            if (!used.Add(index)) continue;
            var value = values[index];
            result[value.TimestampNs] = value.Value;
        }
    }

    List<QuerySeries>? TrySelectFunctionsWithPushdown(
        TsdbEngine e,
        string db,
        string rp,
        ParsedQuery q,
        HashSet<string>? requestedFields,
        HashSet<string>? seriesFilter,
        CancellationToken cancellationToken,
        QueryExecutionReport report)
    {
        if (HasUnresolvedTagPredicates(q, seriesFilter) || e.Tombstones.HasTombstones(db)) return null;
        var items = q.Select.Where(s => s.Func != "").ToList();
        if (items.Count == 0) return null;
        if (items.Any(item => item.IsCountDistinct)) return null;
        if (items.Any(i => i.Func is "difference" or "non_negative_difference" or "derivative" or "non_negative_derivative" or "moving_average" or "cumulative_sum" or "elapsed" or "top" or "bottom" or "sample" or "integral" or "percentile" or "median" or "stddev" or "spread" or "first" or "last" or "mode" or "abs" or "ceil" or "floor" or "round" or "sqrt" or "exp" or "log" or "log2" or "ln" or "sin" or "cos" or "tan" or "atan2" or "holt_winters" or "holt_winters_with_monthly" or "histogram"))
            return null;
        if (q.FieldFilters.Count > 0) return null;

        var countStarFields = IsCountStar(items)
            ? e.Schema.GetFields(db, q.Measurement).Select(field => field.FieldKey).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList()
            : [];
        if (IsCountStar(items) && countStarFields.Count == 0) return null;
        var aggregateFields = countStarFields.Count == 0 ? requestedFields : new HashSet<string>(countStarFields, StringComparer.Ordinal);
        var aggregateItems = countStarFields.Count == 0
            ? items
            : countStarFields.Select(field => new SelectItem("count", field, CountStarAlias(field))).ToList();

        var bufferPoints = e.ReadBufferedPoints(db, rp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, aggregateFields, seriesFilter);
        report.ScannedPoints += bufferPoints.Count;
        var dedupedBufferPoints = DeduplicateAggregatePoints(bufferPoints);
        var metadata = e.ReadSegmentMetadataWithStats(db, rp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, aggregateFields, seriesFilter, cancellationToken);
        report.SegmentMetadataFooterHits += metadata.FooterHits;
        report.SegmentMetadataFullReads += metadata.FullReads;
        var metas = metadata.Metas;
        if (metas.Count == 0 && dedupedBufferPoints.Count == 0) return null;
        if (metas.Count > 0)
        {
            if (metas.Any(m => !IsFullCoverage(m, q.MinTimeNs, q.MaxTimeNs) || m.Stats == null)) return null;
            if (HasPotentialAggregateDuplicates(metas, dedupedBufferPoints, aggregateItems)) return null;
            report.ScannedPoints += metas.Sum(m => (long)m.PointCount);
        }

        var row = new List<object?> { MaxTime(metas, dedupedBufferPoints) };
        foreach (var item in aggregateItems)
        {
            var relevantMetas = metas.Where(m => m.Field == item.Field).ToList();
            if (relevantMetas.Count == 0 && !dedupedBufferPoints.Any(p => p.Fields.ContainsKey(item.Field))) return null;
            row.Add(CalcPushdownValue(item.Func, item.Field, relevantMetas, dedupedBufferPoints));
        }

        if (e.Tombstones.HasTombstones(db)) return null;
        report.UsedAggregatePushdown = true;
        return [new QuerySeries
        {
            Name = q.Measurement ?? "",
            Columns = ["time", .. aggregateItems.Select(i => i.Alias)],
            Values = [row]
        }];
    }

    /// <summary>
    /// Fast count fallback used when the metadata-based aggregate pushdown fails (e.g. due to
    /// overlapping segments or missing stats). Reads only timestamp blocks from segments,
    /// skipping the expensive value-block decoding that ReadAllPoints performs.
    /// Handles count(*) and count(field) without GROUP BY time/tags.
    /// </summary>
    List<QuerySeries>? TryFastCountFallback(
        TsdbEngine e,
        string db,
        string rp,
        ParsedQuery q,
        HashSet<string>? requestedFields,
        HashSet<string>? seriesFilter,
        CancellationToken cancellationToken,
        QueryExecutionReport report)
    {
        if (HasUnresolvedTagPredicates(q, seriesFilter)) return null;
        var items = q.Select.Where(s => s.Func != "").ToList();
        if (items.Count == 0) return null;
        if (items.Any(item => item.IsCountDistinct)) return null;
        // Only handle count queries (not sum, min, max, mean, etc.)
        if (items.Any(i => i.Func != "count")) return null;
        if (q.FieldFilters.Count > 0) return null;

        // For count(*), expand to per-field counts (InfluxDB 1.x semantics).
        var countStarFields = IsCountStar(items)
            ? e.Schema.GetFields(db, q.Measurement).Select(field => field.FieldKey).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList()
            : [];
        if (IsCountStar(items) && countStarFields.Count == 0) return null;

        var aggregateFields = countStarFields.Count == 0 ? requestedFields : new HashSet<string>(countStarFields, StringComparer.Ordinal);
        var aggregateItems = countStarFields.Count == 0
            ? items
            : countStarFields.Select(field => new SelectItem("count", field, CountStarAlias(field))).ToList();

        var countResult = e.CountPointsByField(db, rp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, aggregateFields, seriesFilter, cancellationToken);
        if (countResult == null) return null;

        report.ScannedPoints += countResult.ScannedPoints;
        report.PeakEstimatedMemoryBytes = Math.Max(report.PeakEstimatedMemoryBytes, countResult.PeakEstimatedBytes);
        report.UsedAggregatePushdown = true;

        var row = new List<object?> { countResult.MaxTimestampNs };
        foreach (var item in aggregateItems)
            row.Add(countResult.FieldCounts.TryGetValue(item.Field, out var count) ? (object?)count : 0L);

        return [new QuerySeries
        {
            Name = q.Measurement ?? "",
            Columns = ["time", .. aggregateItems.Select(i => i.Alias)],
            Values = [row]
        }];
    }

    List<QuerySeries>? TryGroupByTagFunctionsWithPushdown(
        TsdbEngine e,
        string db,
        string rp,
        ParsedQuery q,
        HashSet<string>? requestedFields,
        HashSet<string>? seriesFilter,
        CancellationToken cancellationToken,
        QueryExecutionReport report,
        string resultMeasurement)
    {
        if (HasUnresolvedTagPredicates(q, seriesFilter) || e.Tombstones.HasTombstones(db)) return null;
        if (q.GroupByTags.Count == 0 || q.GroupByNs.HasValue || q.GroupByAllTags)
            return null;

        var items = q.Select.Where(s => s.Func != "").ToList();
        if (items.Count == 0)
            return null;
        if (items.Any(item => item.IsCountDistinct))
            return null;
        if (items.Any(i => i.Func is "difference" or "non_negative_difference" or "derivative" or "non_negative_derivative" or "moving_average" or "cumulative_sum" or "elapsed" or "top" or "bottom" or "sample" or "integral" or "percentile" or "median" or "stddev" or "spread" or "first" or "last" or "mode" or "abs" or "ceil" or "floor" or "round" or "sqrt" or "exp" or "log" or "log2" or "ln" or "sin" or "cos" or "tan" or "atan2" or "holt_winters" or "holt_winters_with_monthly" or "histogram"))
            return null;
        if (q.FieldFilters.Count > 0)
            return null;
        var countStarFields = IsCountStar(items)
            ? e.Schema.GetFields(db, q.Measurement).Select(field => field.FieldKey).Distinct(StringComparer.Ordinal).Order(StringComparer.Ordinal).ToList()
            : [];
        if (IsCountStar(items) && countStarFields.Count == 0)
            return null;
        if (items.Any(i => i.Field == "*") && countStarFields.Count == 0)
            return null;
        var aggregateFields = countStarFields.Count == 0 ? requestedFields : new HashSet<string>(countStarFields, StringComparer.Ordinal);
        var aggregateItems = countStarFields.Count == 0
            ? items
            : countStarFields.Select(field => new SelectItem("count", field, CountStarAlias(field))).ToList();

        var bufferPoints = e.ReadBufferedPoints(db, rp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, aggregateFields, seriesFilter);
        report.ScannedPoints += bufferPoints.Count;
        var dedupedBufferPoints = DeduplicateAggregatePoints(bufferPoints);

        var metadata = e.ReadSegmentMetadataWithStats(db, rp, q.Measurement, q.MinTimeNs, q.MaxTimeNs, aggregateFields, seriesFilter, cancellationToken);
        report.SegmentMetadataFooterHits += metadata.FooterHits;
        report.SegmentMetadataFullReads += metadata.FullReads;
        var metas = metadata.Metas;
        if (metas.Count == 0 && dedupedBufferPoints.Count == 0)
            return null;
        if (metas.Count > 0)
        {
            if (metas.Any(m => !IsFullCoverage(m, q.MinTimeNs, q.MaxTimeNs) || m.Stats == null))
                return null;
            if (HasPotentialAggregateDuplicates(metas, dedupedBufferPoints, aggregateItems))
                return null;
            report.ScannedPoints += metas.Sum(m => (long)m.PointCount);
        }

        var parsedTags = new Dictionary<string, Dictionary<string, string>>(StringComparer.Ordinal);
        var groupedMetas = metas.GroupBy(meta =>
        {
            if (!parsedTags.TryGetValue(meta.TagsCanonical, out var tags))
            {
                tags = ParseTagsCanonical(meta.TagsCanonical);
                parsedTags[meta.TagsCanonical] = tags;
            }
            return BuildGroupByTagKey(tags, q.GroupByTags, q.GroupByAllTags);
        }).ToDictionary(g => g.Key, g => g.ToList(), StringComparer.Ordinal);

        var groupedBufferPoints = dedupedBufferPoints.GroupBy(point => BuildGroupByTagKey(point.Tags, q.GroupByTags, q.GroupByAllTags))
            .ToDictionary(g => g.Key, g => g.ToList(), StringComparer.Ordinal);

        var groupKeys = groupedMetas.Keys.Concat(groupedBufferPoints.Keys).Distinct(StringComparer.Ordinal).OrderBy(x => x, StringComparer.Ordinal).ToList();
        if (groupKeys.Count == 0)
            return null;

        var result = new List<QuerySeries>();
        foreach (var groupKey in groupKeys)
        {
            groupedMetas.TryGetValue(groupKey, out var groupMetas);
            groupedBufferPoints.TryGetValue(groupKey, out var groupBufferPoints);
            groupMetas ??= [];
            groupBufferPoints ??= [];

            var row = new List<object?> { MaxTime(groupMetas, groupBufferPoints) };
            foreach (var item in aggregateItems)
            {
                var relevantMetas = groupMetas.Where(m => m.Field == item.Field).ToList();
                if (relevantMetas.Count == 0 && !groupBufferPoints.Any(p => p.Fields.ContainsKey(item.Field)))
                    return null;
                row.Add(CalcPushdownValue(item.Func, item.Field, relevantMetas, groupBufferPoints));
            }

            result.Add(new QuerySeries
            {
                Name = resultMeasurement,
                Tags = BuildGroupByTags(groupKey, q.GroupByTags, q.GroupByAllTags),
                Columns = ["time", .. aggregateItems.Select(i => i.Alias)],
                Values = [row]
            });
        }

        if (e.Tombstones.HasTombstones(db)) return null;
        report.UsedAggregatePushdown = true;
        return ApplySeriesWindow(result, q.SeriesOffset, q.SeriesLimit);
    }

    static bool IsFullCoverage(SegmentColumnMeta meta, long? minTimeNs, long? maxTimeNs) =>
        (!minTimeNs.HasValue || minTimeNs.Value <= meta.MinTime) && (!maxTimeNs.HasValue || maxTimeNs.Value >= meta.MaxTime);

    static bool HasPotentialAggregateDuplicates(List<SegmentColumnMeta> metas, List<Point> bufferPoints, List<SelectItem> items)
    {
        var fields = items.Select(i => i.Field).Where(f => f != "*").ToHashSet(StringComparer.Ordinal);
        var byField = new Dictionary<(string Measurement, string Tags, string Field), List<SegmentColumnMeta>>();
        foreach (var meta in metas)
        {
            if (!fields.Contains(meta.Field)) continue;
            var key = (meta.Measurement, meta.TagsCanonical, meta.Field);
            if (!byField.TryGetValue(key, out var ranges)) byField[key] = ranges = [];
            ranges.Add(meta);
        }

        foreach (var ranges in byField.Values)
        {
            ranges.Sort(static (a, b) => a.MinTime.CompareTo(b.MinTime));
            for (var i = 1; i < ranges.Count; i++)
                if (ranges[i].MinTime <= ranges[i - 1].MaxTime)
                    return true;
        }

        // Buffered append-only writes usually don't overlap historical data.
        // Never compare each buffered row against every block in the database.
        // The ranges for a particular field/series are disjoint and sorted,
        // so one lookup and an upper-bound search prove possible overlap.
        foreach (var point in bufferPoints)
        {
            var tags = ToCanonicalTagKey(point.Tags);
            foreach (var field in point.Fields.Keys)
            {
                if (!fields.Contains(field) || !byField.TryGetValue((point.Measurement, tags, field), out var ranges))
                    continue;
                var lo = 0;
                var hi = ranges.Count;
                while (lo < hi)
                {
                    var mid = lo + ((hi - lo) >> 1);
                    if (ranges[mid].MinTime <= point.TimestampNs) lo = mid + 1;
                    else hi = mid;
                }
                if (lo > 0 && point.TimestampNs <= ranges[lo - 1].MaxTime)
                    return true;
            }
        }
        return false;
    }

    static List<Point> DeduplicateAggregatePoints(List<Point> points)
    {
        if (points.Count <= 1) return points;
        var map = new Dictionary<(string Measurement, string Tags, long Timestamp), Point>();
        foreach (var point in points)
        {
            var key = (point.Measurement, ToCanonicalTagKey(point.Tags), point.TimestampNs);
            if (map.TryGetValue(key, out var existing))
            {
                foreach (var field in point.Fields)
                    existing.Fields[field.Key] = field.Value;
            }
            else
            {
                map[key] = new Point
                {
                    Measurement = point.Measurement,
                    Tags = point.Tags,
                    Fields = new Dictionary<string, FieldValue>(point.Fields, StringComparer.Ordinal),
                    TimestampNs = point.TimestampNs
                };
            }
        }
        return map.Values.ToList();
    }

    static long MaxTime(List<SegmentColumnMeta> metas, List<Point> bufferPoints)
    {
        var metaMax = metas.Count == 0 ? 0 : metas.Max(m => m.MaxTime);
        var bufferMax = bufferPoints.Count == 0 ? 0 : bufferPoints.Max(p => p.TimestampNs);
        return Math.Max(metaMax, bufferMax);
    }

    static long MaxTime(List<SegmentColumnMeta> metas, BufferedStatsSnapshot bufferStats)
    {
        var metaMax = metas.Count == 0 ? 0 : metas.Max(m => m.MaxTime);
        return Math.Max(metaMax, bufferStats.MaxTime);
    }

    static object? CalcPushdownValue(string func, string field, List<SegmentColumnMeta> metas, BufferedStatsSnapshot bufferStats)
    {
        bufferStats.Fields.TryGetValue(field, out var bufferFieldStats);
        var metaStats = metas.Select(m => m.Stats!).ToList();
        return func switch
        {
            "count" => metas.Sum(m => (long)m.PointCount) + bufferFieldStats.Count,
            "sum" => metaStats.Sum(s => s.Sum) + bufferFieldStats.Sum,
            "min" => CombineMin(metaStats, bufferFieldStats),
            "max" => CombineMax(metaStats, bufferFieldStats),
            "mean" => CombineMean(metaStats, bufferFieldStats),
            _ => null
        };
    }

    static object? CalcPushdownValue(string func, string field, List<SegmentColumnMeta> metas, List<Point> bufferPoints)
    {
        var bufferValues = bufferPoints
            .Where(p => p.Fields.TryGetValue(field, out var v) && v.AsDouble().HasValue)
            .Select(p => p.Fields[field].AsDouble()!.Value)
            .ToList();
        var metaStats = metas.Select(m => m.Stats!).ToList();
        return func switch
        {
            "count" => metas.Sum(m => (long)m.PointCount) + bufferValues.Count,
            "sum" => metaStats.Sum(s => s.Sum) + bufferValues.Sum(),
            "min" => CombineMin(metaStats, bufferValues),
            "max" => CombineMax(metaStats, bufferValues),
            "mean" => CombineMean(metaStats, bufferValues),
            _ => null
        };
    }

    static bool IsCountStar(List<SelectItem> items) =>
        items.Count == 1 && items[0].Func == "count" && items[0].Field == "*";

    static string CountStarAlias(string field) => $"count_{field}";

    static string BuildGroupByTagKey(IReadOnlyDictionary<string, string> tags, List<string> groupByTags, bool groupByAllTags)
    {
        if (groupByAllTags)
            return ToCanonicalTagKey(tags);
        if (groupByTags.Count == 0)
            return string.Empty;
        // Use \0 as separator and percent-encode occurrences inside values to avoid collisions
        // e.g. ["a|","b"] vs ["a","|b"] previously collided with '|' join.
        // Built in a single StringBuilder pass: the common value needs no escaping, so the
        // per-point cost is one string instead of a LINQ chain plus two Replace allocations.
        var sb = new StringBuilder();
        for (int i = 0; i < groupByTags.Count; i++)
        {
            if (i > 0) sb.Append('\0');
            if (tags.TryGetValue(groupByTags[i], out var value))
                AppendEscapedGroupKeyPart(sb, value);
        }
        return sb.ToString();
    }

    static void AppendEscapedGroupKeyPart(StringBuilder sb, string v)
    {
        // Fast path: nothing to escape, append verbatim (no intermediate strings).
        if (v.IndexOf('%') < 0 && v.IndexOf('\0') < 0)
        {
            sb.Append(v);
            return;
        }
        foreach (var c in v)
        {
            if (c == '%') sb.Append("%25");
            else if (c == '\0') sb.Append("%00");
            else sb.Append(c);
        }
    }

    static Dictionary<string, string>? BuildGroupByTags(string groupKey, List<string> groupByTags, bool groupByAllTags)
    {
        if (groupByAllTags)
            return string.IsNullOrEmpty(groupKey) ? null : ParseTagsCanonical(groupKey);
        if (groupByTags.Count == 0)
            return null;

        var values = groupKey.Split('\0');
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        for (int i = 0; i < groupByTags.Count; i++)
        {
            var value = i < values.Length ? UnescapeGroupKeyPart(values[i]) : "";
            result[groupByTags[i]] = value;
        }
        return result;
    }

    static string UnescapeGroupKeyPart(string v) => v.Replace("%00", "\0").Replace("%25", "%");

    static string ToCanonicalTagKey(IReadOnlyDictionary<string, string> tags) => SeriesKey.EncodeTags(tags);

    static Dictionary<string, string> ParseTagsCanonical(string tagsCanonical) => SeriesKey.DecodeTags(tagsCanonical);

    static object? CombineMin(List<BlockStats> stats, List<double> bufferValues)
    {
        var mins = stats.Select(s => s.Min).Concat(bufferValues).ToList();
        return mins.Count == 0 ? null : mins.Min();
    }

    static object? CombineMax(List<BlockStats> stats, List<double> bufferValues)
    {
        var maxes = stats.Select(s => s.Max).Concat(bufferValues).ToList();
        return maxes.Count == 0 ? null : maxes.Max();
    }

    static object? CombineMean(List<BlockStats> stats, List<double> bufferValues)
    {
        var sum = stats.Sum(s => s.Sum) + bufferValues.Sum();
        var count = stats.Sum(s => (long)s.Count) + bufferValues.Count;
        return count == 0 ? null : sum / count;
    }

    static object? CombineMin(List<BlockStats> stats, BufferedFieldStats bufferStats)
    {
        if (stats.Count == 0 && bufferStats.Count == 0) return null;
        var min = stats.Count == 0 ? bufferStats.Min : stats.Min(s => s.Min);
        return bufferStats.Count == 0 ? min : Math.Min(min, bufferStats.Min);
    }

    static object? CombineMax(List<BlockStats> stats, BufferedFieldStats bufferStats)
    {
        if (stats.Count == 0 && bufferStats.Count == 0) return null;
        var max = stats.Count == 0 ? bufferStats.Max : stats.Max(s => s.Max);
        return bufferStats.Count == 0 ? max : Math.Max(max, bufferStats.Max);
    }

    static object? CombineMean(List<BlockStats> stats, BufferedFieldStats bufferStats)
    {
        var sum = stats.Sum(s => s.Sum) + bufferStats.Sum;
        var count = stats.Sum(s => (long)s.Count) + bufferStats.Count;
        return count == 0 ? null : sum / count;
    }

    static int CountRows(QueryResponse response) =>
        response.Results.SelectMany(r => r.Series ?? []).Sum(s => s.Values.Count);

    static bool CanStreamRawSelect(ParsedQuery q)
    {
        if (q.Kind != QueryKind.Select || q.Subquery != null || string.IsNullOrWhiteSpace(q.Measurement))
            return false;

        if (q.Select.Any(s => !string.IsNullOrEmpty(s.Func) || s.IsDistinct))
            return false;

        if (!string.IsNullOrWhiteSpace(q.IntoTarget))
            return false;

        if (q.Desc)
            return false;

        return q.GroupByNs == null && q.GroupByTags.Count == 0 && !q.GroupByAllTags;
    }

    static bool CanStreamRawSelectResponse(TsdbEngine e, string? db, ParsedQuery q)
    {
        if (!CanStreamRawSelect(q))
            return false;
        Req(q.SourceDatabase ?? db);
        var sourceDb = q.SourceDatabase ?? db!;
        var sourceRp = q.SourceRpName ?? e.GetDefaultRpName(sourceDb);
        return !e.HasSegments(sourceDb, sourceRp, q.MinTimeNs, q.MaxTimeNs);
    }

    static bool CanWriteBufferedRawDescendingJson(ParsedQuery q) =>
        q.Kind == QueryKind.Select
        && q.Subquery == null
        && q.GroupByNs == null
        && q.GroupByTags.Count == 0
        && !q.GroupByAllTags
        && q.Select.All(s => string.IsNullOrEmpty(s.Func))
        && q.Select.All(s => !s.IsDistinct)
        && string.IsNullOrWhiteSpace(q.IntoTarget)
        && q.Desc
        && q.FieldFilters.Count == 0
        && !string.IsNullOrWhiteSpace(q.Measurement);

    static QueryJsonExecutionOutcome ErrorJsonOutcome(QueryExecutionReport report)
    {
        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
        using (var writer = new System.Text.Json.Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            writer.WritePropertyName("results");
            writer.WriteStartArray();
            writer.WriteStartObject();
            writer.WriteNumber("statement_id", 0);
            writer.WriteString("error", report.Error);
            writer.WriteEndObject();
            writer.WriteEndArray();
            writer.WriteEndObject();
        }
        return new QueryJsonExecutionOutcome { Json = buffer.WrittenSpan.ToArray(), Report = report };
    }

    static void WriteRawJsonResponse(
        System.Text.Json.Utf8JsonWriter writer,
        string measurement,
        Dictionary<string, string> seriesTags,
        List<string> columns,
        List<string> fields,
        List<Point> points,
        int offset,
        int rowLimit,
        long epochDivisor,
        QueryExecutionReport report,
        ref long resultBytes)
    {
        writer.WriteStartObject();
        writer.WritePropertyName("results");
        writer.WriteStartArray();
        writer.WriteStartObject();
        writer.WriteNumber("statement_id", 0);
        writer.WritePropertyName("series");
        writer.WriteStartArray();
        writer.WriteStartObject();
        writer.WriteString("name", measurement);
        if (seriesTags.Count > 0)
        {
            writer.WritePropertyName("tags");
            writer.WriteStartObject();
            foreach (var (key, value) in seriesTags)
                writer.WriteString(key, value);
            writer.WriteEndObject();
        }
        writer.WritePropertyName("columns");
        writer.WriteStartArray();
        foreach (var column in columns)
            writer.WriteStringValue(column);
        writer.WriteEndArray();
        writer.WritePropertyName("values");
        writer.WriteStartArray();

        var emitted = 0;
        for (var i = offset; i < points.Count && emitted < rowLimit; i++)
        {
            var point = points[i];
            writer.WriteStartArray();
            long rowBytes = 32;
            if (epochDivisor > 0)
            {
                var timestamp = point.TimestampNs / epochDivisor;
                writer.WriteNumberValue(timestamp);
                rowBytes += EstimateObjectBytes(timestamp);
            }
            else
            {
                var timestamp = Time(point.TimestampNs);
                writer.WriteStringValue(timestamp);
                rowBytes += EstimateObjectBytes(timestamp);
            }
            foreach (var field in fields)
            {
                point.Fields.TryGetValue(field, out var fieldValue);
                var value = fieldValue.ToObject();
                WriteRawJsonValue(writer, value);
                rowBytes += EstimateObjectBytes(value);
            }
            writer.WriteEndArray();
            emitted++;
            resultBytes += rowBytes;
        }

        writer.WriteEndArray();
        writer.WriteEndObject();
        writer.WriteEndArray();
        writer.WriteEndObject();
        writer.WriteEndArray();
        writer.WriteEndObject();
        report.RowsReturned = emitted;
    }

    static void WriteFieldRowsRawJsonResponse(
        System.Text.Json.Utf8JsonWriter writer,
        string measurement,
        Dictionary<string, string> seriesTags,
        List<string> columns,
        TsdbEngine.DescendingFieldsReadResult read,
        int offset,
        int rowLimit,
        long epochDivisor,
        QueryExecutionReport report,
        ref long resultBytes)
    {
        writer.WriteStartObject();
        writer.WritePropertyName("results");
        writer.WriteStartArray();
        writer.WriteStartObject();
        writer.WriteNumber("statement_id", 0);
        writer.WritePropertyName("series");
        writer.WriteStartArray();
        writer.WriteStartObject();
        writer.WriteString("name", measurement);
        if (seriesTags.Count > 0)
        {
            writer.WritePropertyName("tags");
            writer.WriteStartObject();
            foreach (var (key, value) in seriesTags)
                writer.WriteString(key, value);
            writer.WriteEndObject();
        }

        writer.WritePropertyName("columns");
        writer.WriteStartArray();
        foreach (var column in columns)
            writer.WriteStringValue(column);
        writer.WriteEndArray();
        writer.WritePropertyName("values");
        writer.WriteStartArray();

        var emitted = 0;
        for (var i = offset; i < read.Timestamps.Count && emitted < rowLimit; i++)
        {
            writer.WriteStartArray();
            long rowBytes = 32;
            if (epochDivisor > 0)
            {
                var timestamp = read.Timestamps[i] / epochDivisor;
                writer.WriteNumberValue(timestamp);
                rowBytes += EstimateObjectBytes(timestamp);
            }
            else
            {
                var timestamp = Time(read.Timestamps[i]);
                writer.WriteStringValue(timestamp);
                rowBytes += EstimateObjectBytes(timestamp);
            }

            foreach (var fieldValue in read.Rows[i])
            {
                var value = fieldValue?.ToObject();
                WriteRawJsonValue(writer, value);
                rowBytes += EstimateObjectBytes(value);
            }
            writer.WriteEndArray();
            emitted++;
            resultBytes += rowBytes;
        }

        writer.WriteEndArray();
        writer.WriteEndObject();
        writer.WriteEndArray();
        writer.WriteEndObject();
        writer.WriteEndArray();
        writer.WriteEndObject();
        report.RowsReturned = emitted;
    }

    static long ParseEpochDivisor(string? epoch) => epoch switch
    {
        "ns" => 1,
        "u" or "µ" => 1_000,
        "ms" => 1_000_000,
        "s" => 1_000_000_000,
        "m" => 60L * 1_000_000_000,
        "h" => 3600L * 1_000_000_000,
        _ => 0
    };

    static void WriteRawJsonValue(System.Text.Json.Utf8JsonWriter writer, object? value)
    {
        switch (value)
        {
            case null:
                writer.WriteNullValue();
                break;
            case string text:
                writer.WriteStringValue(text);
                break;
            case bool boolean:
                writer.WriteBooleanValue(boolean);
                break;
            case int number:
                writer.WriteNumberValue(number);
                break;
            case long number:
                writer.WriteNumberValue(number);
                break;
            case double number:
                writer.WriteNumberValue(number);
                break;
            case float number:
                writer.WriteNumberValue(number);
                break;
            default:
                writer.WriteStringValue(Convert.ToString(value, System.Globalization.CultureInfo.InvariantCulture));
                break;
        }
    }

    static HashSet<string>? BuildRequestedFields(ParsedQuery q)
    {
        HashSet<string>? requestedFields = null;
        if (q.Select.Count > 0 && !(q.Select.Count == 1 && q.Select[0].Field == "*"))
        {
            requestedFields = new HashSet<string>(q.Select.Select(x => x.Field).Where(field => field != "*"), StringComparer.Ordinal);
            if (requestedFields.Count == 0) requestedFields = null;
        }
        if (requestedFields != null)
            foreach (var filter in q.FieldFilters)
                requestedFields.Add(filter.Field);
        return requestedFields;
    }

    static List<string> ResolveRawFields(TsdbEngine e, string db, ParsedQuery q, HashSet<string>? requestedFields)
    {
        if (requestedFields != null)
            return q.Select.Select(x => x.Field).Distinct(StringComparer.Ordinal).ToList();

        return e.Schema.GetFields(db, q.Measurement)
            .Select(x => x.FieldKey)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToList();
    }

    static List<string> ResolveRawTags(TsdbEngine e, string db, string? measurement) =>
        e.ListSeries(db, measurement)
            .SelectMany(ParseTagsCanonical)
            .Select(kv => kv.Key)
            .Distinct(StringComparer.Ordinal)
            .Order(StringComparer.Ordinal)
            .ToList();

    /// <summary>Maps raw field names to their output column names, honoring SELECT ... AS aliases.</summary>
    static List<string> MapRawColumnNames(ParsedQuery q, List<string> fields)
    {
        var aliasByField = q.Select
            .Where(item => item.Field != "*")
            .GroupBy(item => item.Field, StringComparer.Ordinal)
            .ToDictionary(group => group.Key, group => group.First().Alias, StringComparer.Ordinal);
        return fields.Select(field => aliasByField.TryGetValue(field, out var alias) ? alias : field).ToList();
    }

    int? EffectiveRowLimit(ParsedQuery q) => EffectiveRowLimit(_maxResponseRows, q.Limit);

    /// <summary>
    /// Effective per-query row cap. A configured cap of 0 (or less) means unlimited — the same
    /// convention as the other guardrail options — and an explicit LIMIT always wins when smaller.
    /// Null means no cap. Callers must treat null as "no truncation": a plain Math.Min here would
    /// collapse an unlimited configuration to Take(0) and silently return no rows at all.
    /// </summary>
    static int? EffectiveRowLimit(int maxResponseRows, int? queryLimit) =>
        maxResponseRows <= 0 ? queryLimit : Math.Min(queryLimit ?? maxResponseRows, maxResponseRows);

    // ponytail: compiled tag-filter regex cache. Regex.IsMatch re-compiles uncached patterns inside
    // the per-point loop on regex-heavy scans; the cache is bounded like the parse-template cache.
    static readonly System.Collections.Concurrent.ConcurrentDictionary<string, Regex> s_tagRegexCache = new(StringComparer.Ordinal);

    static Regex GetTagRegex(string pattern)
    {
        if (s_tagRegexCache.TryGetValue(pattern, out var cached)) return cached;
        if (s_tagRegexCache.Count >= 256 && !s_tagRegexCache.ContainsKey(pattern))
        {
            var first = s_tagRegexCache.Keys.FirstOrDefault();
            if (first != null) s_tagRegexCache.TryRemove(first, out _);
        }
        try
        {
            var regex = new Regex(pattern, RegexOptions.CultureInvariant, TimeSpan.FromMilliseconds(100));
            s_tagRegexCache[pattern] = regex;
            return regex;
        }
        catch (ArgumentException ex)
        {
            throw new FormatException($"invalid regex pattern: {pattern}", ex);
        }
        catch (RegexMatchTimeoutException ex)
        {
            throw new FormatException($"regex timeout for pattern: {pattern}", ex);
        }
    }

    static bool MatchesTagFilters(Point point, List<TagFilter> filters)
    {
        if (filters.Count == 0) return true;
        foreach (var f in filters)
        {
            var tagVal = point.Tags.TryGetValue(f.Key, out var v)
                ? v
                : point.Fields.TryGetValue(f.Key, out var field) && field.Kind == FieldKind.String
                    ? field.String
                    : null;
            switch (f.Op)
            {
                case TagOp.Eq: if (tagVal != f.Value) return false; break;
                case TagOp.Neq: if (tagVal == f.Value) return false; break;
                case TagOp.Regex: if (tagVal == null || !GetTagRegex(f.Value).IsMatch(tagVal)) return false; break;
                case TagOp.NotRegex: if (tagVal != null && GetTagRegex(f.Value).IsMatch(tagVal)) return false; break;
            }
        }
        return true;
    }

    static bool MatchesTagFilters(IReadOnlyDictionary<string, string> tags, List<TagFilter> filters)
    {
        foreach (var filter in filters)
        {
            tags.TryGetValue(filter.Key, out var value);
            var matches = filter.Op switch
            {
                TagOp.Eq => value == filter.Value,
                TagOp.Neq => value != filter.Value,
                TagOp.Regex => value != null && GetTagRegex(filter.Value).IsMatch(value),
                TagOp.NotRegex => value == null || !GetTagRegex(filter.Value).IsMatch(value),
                _ => false
            };
            if (!matches) return false;
        }
        return true;
    }

    /// <summary>
    /// Match point against OR filter groups.
    /// Returns true if the point matches ANY of the OR groups.
    /// </summary>
    static bool MatchesOrTagFilters(Point point, List<List<TagFilter>> orGroups)
    {
        if (orGroups.Count == 0) return true;
        foreach (var group in orGroups)
        {
            if (MatchesTagFilters(point, group))
                return true;
        }
        return false;
    }

    /// <summary>
    /// Check if a point passes the tag filters, handling both regular AND filters and OR filter groups.
    /// </summary>
    static bool PassesTagFilters(Point point, ParsedQuery q)
    {
        if (q.HasOrFilters)
        {
            // For OR filters: pass if no regular AND filters match OR any OR group matches
            if (q.TagFilters.Count > 0 && !MatchesTagFilters(point, q.TagFilters))
                return false;
            return MatchesOrTagFilters(point, q.OrTagFilterGroups);
        }
        return MatchesTagFilters(point, q.TagFilters);
    }

    static bool PassesTagFilters(IReadOnlyDictionary<string, string> tags, ParsedQuery q) =>
        MatchesTagFilters(tags, q.TagFilters)
        && (!q.HasOrFilters || q.OrTagFilterGroups.Any(group => MatchesTagFilters(tags, group)));

    /// <summary>
    /// Check if any tag filtering is needed (either regular or OR filters).
    /// </summary>
    static bool HasTagFilters(ParsedQuery q) => q.TagFilters.Count > 0 || q.OrTagFilterGroups.Count > 0;

    static bool MatchesFieldFilters(Point point, List<FieldFilter> filters)
    {
        if (filters.Count == 0) return true;
        foreach (var f in filters)
        {
            if (!point.Fields.TryGetValue(f.Field, out var fv)) return false;
            var numVal = fv.AsDouble();
            if (!numVal.HasValue) return false;
            var ok = f.Op switch
            {
                FieldOp.Eq => Math.Abs(numVal.Value - f.Value) < 1e-9,
                FieldOp.Neq => Math.Abs(numVal.Value - f.Value) >= 1e-9,
                FieldOp.Gt => numVal.Value > f.Value,
                FieldOp.Gte => numVal.Value >= f.Value,
                FieldOp.Lt => numVal.Value < f.Value,
                FieldOp.Lte => numVal.Value <= f.Value,
                _ => false
            };
            if (!ok) return false;
        }
        return true;
    }

    static List<object?> BuildRawRow(Point point, List<string> tags, List<string> fields)
    {
        var row = new List<object?>(1 + tags.Count + fields.Count) { point.TimestampNs };
        foreach (var tag in tags)
            row.Add(point.Tags.TryGetValue(tag, out var value)
                ? value
                : point.Fields.TryGetValue(tag, out var legacyTag) && legacyTag.Kind == FieldKind.String
                    ? legacyTag.String
                    : null);
        foreach (var field in fields)
            row.Add(point.Fields.TryGetValue(field, out var value) ? value.ToObject() : null);
        return row;
    }

    static QueryResponse RawChunk(string measurement, List<string> columns, List<List<object?>> rows) => new()
    {
        Results =
        [
            new QueryResult
            {
                StatementId = 0,
                Series = [new QuerySeries { Name = measurement, Columns = [.. columns], Values = rows }]
            }
        ]
    };

    static QueryResponse ErrorChunk(string error) => new()
    {
        Results = [new QueryResult { StatementId = 0, Error = error }]
    };

    static IEnumerable<QueryResponse> ChunkResponse(QueryResponse result, int chunkSize)
    {
        foreach (var queryResult in result.Results)
        {
            if (queryResult.Series == null || queryResult.Series.Count == 0)
            {
                yield return new QueryResponse { Results = [new QueryResult { StatementId = queryResult.StatementId, Error = queryResult.Error }] };
                continue;
            }

            foreach (var series in queryResult.Series)
            {
                if (series.Values.Count == 0)
                {
                    yield return new QueryResponse { Results = [new QueryResult { StatementId = queryResult.StatementId, Series = [CloneSeries(series, [])], Error = queryResult.Error }] };
                    continue;
                }

                for (int i = 0; i < series.Values.Count; i += chunkSize)
                {
                    yield return new QueryResponse
                    {
                        Results =
                        [
                            new QueryResult
                            {
                                StatementId = queryResult.StatementId,
                                Error = queryResult.Error,
                                Series = [CloneSeries(series, series.Values.Skip(i).Take(chunkSize).ToList())]
                            }
                        ]
                    };
                }
            }
        }
    }

    static QuerySeries CloneSeries(QuerySeries series, List<List<object?>> values) => new()
    {
        Name = series.Name,
        Tags = series.Tags == null ? null : new Dictionary<string, string>(series.Tags, StringComparer.Ordinal),
        Columns = [.. series.Columns],
        Values = values,
        TagColumns = series.TagColumns == null ? null : new HashSet<string>(series.TagColumns, StringComparer.Ordinal)
    };

    static long EstimateRawSeriesShellBytes(string measurement, List<string> columns) =>
        96 + EstimateStringBytes(measurement) + columns.Sum(col => 16 + EstimateStringBytes(col));

    static void CopyReport(QueryExecutionReport source, QueryExecutionReport target)
    {
        target.ScannedPoints = source.ScannedPoints;
        target.RowsReturned = source.RowsReturned;
        target.DurationMs = source.DurationMs;
        target.TimedOut = source.TimedOut;
        target.Canceled = source.Canceled;
        target.UsedAggregatePushdown = source.UsedAggregatePushdown;
        target.UsedRegexPushdown = source.UsedRegexPushdown;
        target.UsedSeriesIndexPushdown = source.UsedSeriesIndexPushdown;
        target.UsedStreamingRawSelect = source.UsedStreamingRawSelect;
        target.UsedStreamingAggregate = source.UsedStreamingAggregate;
        target.UsedProjectedColumnScan = source.UsedProjectedColumnScan;
        target.SegmentMetadataFooterHits = source.SegmentMetadataFooterHits;
        target.SegmentMetadataFullReads = source.SegmentMetadataFullReads;
        target.SegmentColumnsRead = source.SegmentColumnsRead;
        target.PointsMaterialized = source.PointsMaterialized;
        target.LimitPushdownStopReason = source.LimitPushdownStopReason;
        target.EstimatedInputBytes = source.EstimatedInputBytes;
        target.EstimatedResultBytes = source.EstimatedResultBytes;
        target.PeakEstimatedMemoryBytes = source.PeakEstimatedMemoryBytes;
        target.Error = source.Error;
    }

    static void ApplyRawReadReport(QueryExecutionReport report, TsdbEngine.DescendingSeriesReadResult read)
    {
        report.SegmentColumnsRead += read.SegmentColumnsRead;
        report.PointsMaterialized += read.PointsMaterialized;
        report.LimitPushdownStopReason = read.LimitPushdownStopReason;
    }

    static void Req(string? db)
    {
        if (string.IsNullOrWhiteSpace(db))
            throw new InvalidOperationException("missing required parameter db");
    }

    // Shared, thread-safe timestamp-format cache. The zone id is part of the key so queries with
    // different tz() never collide. ConcurrentDictionary avoids the per-thread [ThreadStatic] cache
    // that lost hits (and risked corruption) when async continuations moved across threads.
    private static readonly ConcurrentDictionary<(long Ns, string? Zone), string> _timeCache = new();

    /// <summary>Output time zone for the query currently executing on this async flow (GROUP BY ... tz()).
    /// AsyncLocal flows across await boundaries (unlike [ThreadStatic]) while staying isolated per query.</summary>
    private static readonly AsyncLocal<TimeZoneInfo?> t_timeZone = new();

    static TimeZoneInfo? ResolveTimeZone(string? id)
    {
        if (string.IsNullOrEmpty(id)) return null;
        try
        {
            return TimeZoneInfo.FindSystemTimeZoneById(id);
        }
        catch (TimeZoneNotFoundException)
        {
            throw new InvalidOperationException($"unknown time zone: {id}");
        }
        catch (InvalidTimeZoneException)
        {
            throw new InvalidOperationException($"invalid time zone: {id}");
        }
    }

    /// <summary>Floor division/remainder, so times before the Unix epoch bucket correctly.</summary>
    static (long Quotient, long Remainder) FloorDivRem(long value, long divisor)
    {
        var quotient = Math.DivRem(value, divisor, out var remainder);
        if (remainder < 0)
        {
            quotient--;
            remainder += divisor;
        }
        return (quotient, remainder);
    }

    static long BucketTime(long timestampNs, long step, long offset)
    {
        var (quotient, _) = FloorDivRem(timestampNs - offset, step);
        return quotient * step + offset;
    }

    /// <summary>
    /// Converts in-row time values from long nanoseconds to RFC3339 strings for the final
    /// response. Internal processing (sort, fill, merge) keeps timestamps as long ns to avoid
    /// the RFC3339 parse/format round-trip; this runs once after the series list is finalized.
    /// </summary>
    static List<QuerySeries>? FormatTimeColumns(List<QuerySeries>? series)
    {
        if (series == null) return null;
        foreach (var s in series)
        {
            if (s.Columns.Count == 0 || !string.Equals(s.Columns[0], "time", StringComparison.OrdinalIgnoreCase))
                continue;
            foreach (var row in s.Values)
            {
                if (row.Count > 0 && row[0] is long ns)
                    row[0] = Time(ns);
            }
        }
        return series;
    }

    static string Time(long ns)
    {
        var zone = t_timeZone.Value;
        // Cache formatted timestamps — effective for GROUP BY time where many rows share bucket boundaries.
        var key = (ns, zone?.Id);
        if (_timeCache.TryGetValue(key, out var cached))
            return cached;

        var (seconds, nanos) = FloorDivRem(ns, 1_000_000_000L);
        var instant = DateTimeOffset.FromUnixTimeSeconds(seconds);
        string result;
        if (zone is null)
        {
            result = $"{instant.UtcDateTime:yyyy-MM-ddTHH:mm:ss}.{nanos:D9}Z";
        }
        else
        {
            var local = TimeZoneInfo.ConvertTime(instant, zone);
            result = $"{local:yyyy-MM-ddTHH:mm:ss}.{nanos:D9}{local:zzz}";
        }

        // Bound cache size to prevent unbounded growth for unique-timestamp queries.
        if (_timeCache.Count < 4096)
            _timeCache.TryAdd(key, result);

        return result;
    }

    static long ParseTimeNs(object? value)
    {
        if (value is long l) return l;
        if (value is double d) return (long)d;
        if (value is not string s) return 0;
        if (long.TryParse(s, out var numeric)) return numeric;

        var trimmed = s.Trim();
        // Fast path for Z-suffixed times preserves nanosecond precision.
        if (trimmed.EndsWith("Z", StringComparison.OrdinalIgnoreCase))
        {
            var z = trimmed[..^1];
            var dot = z.IndexOf('.');
            var basePart = dot >= 0 ? z[..dot] : z;
            var fraction = dot >= 0 ? z[(dot + 1)..] : "";
            if (DateTime.TryParseExact(basePart, "yyyy-MM-ddTHH:mm:ss", null, System.Globalization.DateTimeStyles.AssumeUniversal | System.Globalization.DateTimeStyles.AdjustToUniversal, out var dt))
            {
                var seconds = new DateTimeOffset(dt, TimeSpan.Zero).ToUnixTimeSeconds();
                var normalizedFraction = fraction.Length == 0 ? "0" : (fraction.Length >= 9 ? fraction[..9] : fraction.PadRight(9, '0'));
                var nanos = long.Parse(normalizedFraction);
                return seconds * 1_000_000_000L + nanos;
            }
        }
        // Offset-bearing timestamps (GROUP BY ... tz()) must be converted through the offset.
        return DateTimeOffset.TryParse(s, CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var dto)
            ? checked((dto.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) * 100)
            : 0;
    }

    static object? LinearFill(List<(long T, double V)> valid, long time)
    {
        // last entry strictly before time
        int lo = 0, hi = valid.Count - 1, prevIdx = -1;
        while (lo <= hi)
        {
            var mid = (lo + hi) >> 1;
            if (valid[mid].T < time) { prevIdx = mid; lo = mid + 1; }
            else hi = mid - 1;
        }
        // first entry strictly after time
        lo = 0; hi = valid.Count - 1;
        var nextIdx = -1;
        while (lo <= hi)
        {
            var mid = (lo + hi) >> 1;
            if (valid[mid].T > time) { nextIdx = mid; hi = mid - 1; }
            else lo = mid + 1;
        }
        if (prevIdx < 0 || nextIdx < 0) return null;
        var (t0, v0) = valid[prevIdx];
        var (t1, v1) = valid[nextIdx];
        var ratio = (double)(time - t0) / (t1 - t0);
        return v0 + (v1 - v0) * ratio;
    }

    static bool TryDouble(object? value, out double result)
    {
        result = 0;
        return value switch
        {
            double d => (result = d) == d,
            int i => (result = i) == i,
            long l => (result = l) == l,
            _ => value != null && double.TryParse(value.ToString(), out result)
        };
    }

    static string FormatSeriesKey(string? measurement, string tagsCanonical)
    {
        tagsCanonical = SeriesKey.DisplayTags(tagsCanonical);
        if (measurement == null) return tagsCanonical;
        return string.IsNullOrWhiteSpace(tagsCanonical) ? measurement : $"{measurement},{tagsCanonical}";
    }

    static List<List<object?>> OrderRowsByTime(List<List<object?>> rows, bool desc)
        // ponytail: parse each row's time once (decorate-sort-undecorate) instead of re-parsing the
        // RFC3339 string on every comparison.
        => desc
            ? rows.Select(r => (Row: r, T: ParseTimeNs(r[0]))).OrderByDescending(x => x.T).Select(x => x.Row).ToList()
            : rows.Select(r => (Row: r, T: ParseTimeNs(r[0]))).OrderBy(x => x.T).Select(x => x.Row).ToList();

    static List<QuerySeries> ApplySeriesWindow(IEnumerable<QuerySeries> series, int? offset, int? limit)
    {
        var ordered = series
            .OrderBy(s => s.Name, StringComparer.Ordinal)
            .ThenBy(s => FormatTagSet(s.Tags), StringComparer.Ordinal)
            .ToList();

        if (offset.HasValue) ordered = ordered.Skip(offset.Value).ToList();
        if (limit.HasValue) ordered = ordered.Take(limit.Value).ToList();
        return ordered;
    }

    static string FormatTagSet(Dictionary<string, string>? tags) =>
        tags == null
            ? string.Empty
            : string.Join(",", tags.OrderBy(kv => kv.Key, StringComparer.Ordinal).Select(kv => $"{kv.Key}={kv.Value}"));

    static string FormatDuration(long ns)
    {
        if (ns <= 0) return "0s";
        var s = ns / 1_000_000_000;
        if (s % 86400 == 0 && s >= 86400) return $"{s / 86400}d";
        if (s % 3600 == 0 && s >= 3600) return $"{s / 3600}h";
        if (s % 60 == 0 && s >= 60) return $"{s / 60}m";
        return $"{s}s";
    }

    static string ResolveResultMeasurementName(ParsedQuery q) =>
        !string.IsNullOrWhiteSpace(q.Measurement)
            ? q.Measurement!
            : !string.IsNullOrWhiteSpace(q.Subquery?.Measurement)
                ? q.Subquery!.Measurement!
                : "subquery";

    private sealed record IntoTarget(string Database, string RetentionPolicy, string Measurement);
}
