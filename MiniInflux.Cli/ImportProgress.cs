using System.Diagnostics;

namespace MiniInflux.Cli;

// All progress goes to stderr; stdout remains the stable command result (including JSON).
// The timer also covers blocking extraction, TSM validation and final repacking.
internal sealed class ImportProgress : IDisposable
{
    private readonly TextWriter _writer;
    private readonly object _gate = new();
    private readonly Stopwatch _elapsed = Stopwatch.StartNew();
    private readonly Timer _timer;
    private TimeSpan _stageStarted;
    private string _stage = "planning";
    private string _detail = "";
    private int _completed, _total;
    private long _fields;
    private bool _disposed, _unavailable, _hasStage;

    internal ImportProgress(TextWriter writer, TimeSpan? interval = null)
    {
        _writer = writer;
        var period = interval ?? TimeSpan.FromSeconds(10);
        _timer = new Timer(_ => Heartbeat(), null, period, period);
    }

    internal void SetTotal(int total)
    {
        lock (_gate) _total = total;
    }

    internal void AddFields(int count) => Interlocked.Add(ref _fields, count);

    internal void Stage(string stage, string detail = "", int? completed = null)
    {
        lock (_gate)
        {
            if (_disposed) return;
            var now = _elapsed.Elapsed;
            string previous = _hasStage
                ? FormattableString.Invariant($" previous_phase={_stage} previous_phase_seconds={(now - _stageStarted).TotalSeconds:F2}")
                : "";
            _stage = stage;
            _detail = detail;
            _stageStarted = now;
            _hasStage = true;
            if (completed.HasValue) _completed = completed.Value;
            Write("stage", previous);
        }
    }

    internal void Failure()
    {
        lock (_gate)
        {
            if (!_disposed) Write("failed");
        }
    }

    private void Heartbeat()
    {
        lock (_gate)
        {
            if (!_disposed) Write("heartbeat");
        }
    }

    private void Write(string kind, string previous = "")
    {
        if (_unavailable) return;
        var elapsed = _elapsed.Elapsed;
        long fields = Interlocked.Read(ref _fields);
        double rate = elapsed.TotalSeconds > 0 ? fields / elapsed.TotalSeconds : 0;
        string shards = _total > 0
            ? FormattableString.Invariant($" source_shards={_completed}/{_total} ({100.0 * _completed / _total:F1}%)")
            : "";
        string detail = _detail.Replace("\r", "\\r", StringComparison.Ordinal)
            .Replace("\n", "\\n", StringComparison.Ordinal);
        string line = FormattableString.Invariant(
            $"[{DateTimeOffset.Now:yyyy-MM-dd HH:mm:ss zzz}] import {kind} phase={_stage}{shards} staged_field_values={fields} avg_fields_per_sec={rate:F0} elapsed={elapsed:c} phase_elapsed={elapsed - _stageStarted:c}{previous}");
        try
        {
            _writer.WriteLine(detail.Length == 0 ? line : line + " " + detail);
            _writer.Flush();
        }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException)
        {
            // A closed log pipe must not abort the staged database transaction.
            _unavailable = true;
        }
    }

    public void Dispose()
    {
        lock (_gate) _disposed = true;
        _timer.Dispose();
    }
}
