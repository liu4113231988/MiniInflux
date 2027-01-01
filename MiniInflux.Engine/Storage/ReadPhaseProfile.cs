using System.Diagnostics;

namespace MiniInflux.Net10.Storage;

/// <summary>Request-local diagnostics enabled only by EXPLAIN ANALYZE.
/// Nested phase totals overlap; parallel block timings sum worker elapsed time.
/// </summary>
internal sealed class ReadPhaseProfile : IDisposable
{
    internal enum Phase { Projection, Planning, OpenSegment, VerifyCrc, Payload, Decode, Aggregate, TimestampMemoHit, ValueMemoHit, OffsetIndexBuild, OffsetIndexBlock, Count }

    private static readonly AsyncLocal<ReadPhaseProfile?> Current = new();
    private readonly ReadPhaseProfile? _previous = Current.Value;
    private readonly long[] _ticks = new long[(int)Phase.Count];
    private readonly long[] _calls = new long[(int)Phase.Count];

    internal ReadPhaseProfile() => Current.Value = this;

    internal static Timer Measure(Phase phase) => new(Current.Value, phase);
    internal static void Record(Phase phase)
    {
        if (Current.Value is { } profile)
            Interlocked.Increment(ref profile._calls[(int)phase]);
    }

    internal readonly struct Timer(ReadPhaseProfile? profile, Phase phase) : IDisposable
    {
        private readonly long _start = profile == null ? 0 : Stopwatch.GetTimestamp();

        public void Dispose()
        {
            if (profile == null) return;
            Interlocked.Add(ref profile._ticks[(int)phase], Stopwatch.GetTimestamp() - _start);
            Interlocked.Increment(ref profile._calls[(int)phase]);
        }
    }

    internal double Milliseconds(Phase phase) =>
        Interlocked.Read(ref _ticks[(int)phase]) * 1000d / Stopwatch.Frequency;
    internal long Calls(Phase phase) => Interlocked.Read(ref _calls[(int)phase]);

    public void Dispose() => Current.Value = _previous;
}
