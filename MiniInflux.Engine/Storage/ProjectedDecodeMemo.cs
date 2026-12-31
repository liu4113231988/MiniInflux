using MiniInflux.Net10.Model;

namespace MiniInflux.Net10.Storage;

/// <summary>
/// Query-local memoization of identical encoded numerical payloads. In aligned
/// industrial series, timestamps and sometimes even values repeat byte for
/// byte. Never infer equivalence from timestamps, stats or a hash alone.
/// Each consumer receives an independent list, as it would from the decoder.
/// No on-disk or process-wide cache change; bounded by the reader scratch budget.
/// </summary>
internal sealed class ProjectedDecodeMemo(long budget)
{
    private readonly PayloadMemo<long> _timestamps = new(budget / 3, sizeof(long), 512);
    private readonly PayloadMemo<FieldValue> _values = new(budget - budget / 3, 40, 2048);

    internal List<long> Timestamps(TimestampCodecKind codec, BlockCompressionKind compression, byte[] payload, int count)
    {
        var key = _timestamps.CreateKey((byte)codec, compression, 0, payload, count);
        if (key is { } k && _timestamps.TryGet(k, out var hit))
        {
            ReadPhaseProfile.Record(ReadPhaseProfile.Phase.TimestampMemoHit);
            return hit;
        }
        var result = CompressionCodec.DecodeTimestamps(codec, compression, payload, count);
        if (key is { } store) _timestamps.Remember(store, result);
        return result;
    }

    internal List<FieldValue> Values(FieldKind kind, ValueCodecKind codec, BlockCompressionKind compression, byte[] payload, int count)
    {
        // String objects have variable decoded size; never retain them in
        // this fixed-width memo, even if an internal caller projects strings.
        if (kind == FieldKind.String)
            return CompressionCodec.DecodeValues(kind, codec, compression, payload, count);
        var key = _values.CreateKey((byte)codec, compression, (byte)kind, payload, count);
        if (key is { } k && _values.TryGet(k, out var hit))
        {
            ReadPhaseProfile.Record(ReadPhaseProfile.Phase.ValueMemoHit);
            return hit;
        }
        var result = CompressionCodec.DecodeValues(kind, codec, compression, payload, count);
        if (key is { } store) _values.Remember(store, result);
        return result;
    }

    private readonly struct PayloadKey : IEquatable<PayloadKey>
    {
        private readonly byte _codec, _kind;
        private readonly BlockCompressionKind _compression;
        private readonly int _count, _hash;
        internal readonly byte[] Bytes;

        internal PayloadKey(byte codec, BlockCompressionKind compression, byte kind, byte[] bytes, int count)
        {
            _codec = codec; _compression = compression; _kind = kind; _count = count; Bytes = bytes;
            var hash = new HashCode();
            hash.Add(codec); hash.Add(compression); hash.Add(kind); hash.Add(count);
            hash.AddBytes(bytes);
            _hash = hash.ToHashCode();
        }

        public bool Equals(PayloadKey other) => _hash == other._hash && _codec == other._codec &&
            _compression == other._compression && _kind == other._kind && _count == other._count &&
            Bytes.AsSpan().SequenceEqual(other.Bytes);
        public override bool Equals(object? obj) => obj is PayloadKey other && Equals(other);
        public override int GetHashCode() => _hash;
    }

    private sealed class PayloadMemo<T>(long budget, int elementBytes, int maxPayload)
    {
        private readonly object _gate = new();
        private Dictionary<PayloadKey, (List<T> Values, long Bytes)>? _entries;
        private Queue<PayloadKey>? _order;
        private long _bytes;
        private const int MaxEntries = 128;

        private long Estimate(int count, int length) => (long)count * elementBytes + length + 256;

        internal PayloadKey? CreateKey(byte codec, BlockCompressionKind compression, byte kind, byte[] payload, int count) =>
            count > 0 && payload.Length <= maxPayload && Estimate(count, payload.Length) <= budget
                ? new PayloadKey(codec, compression, kind, payload, count) : null;

        internal bool TryGet(PayloadKey key, out List<T> values)
        {
            List<T>? snapshot;
            lock (_gate)
                snapshot = _entries != null && _entries.TryGetValue(key, out var found) ? found.Values : null;
            if (snapshot == null) { values = null!; return false; }
            values = new List<T>(snapshot);
            return true;
        }

        internal void Remember(PayloadKey key, List<T> values)
        {
            var bytes = Estimate(values.Count, key.Bytes.Length);
            if (bytes > budget) return;
            lock (_gate)
            {
                _entries ??= new();
                _order ??= new();
                if (_entries.ContainsKey(key)) return;
                while (_entries.Count >= MaxEntries || _bytes + bytes > budget)
                {
                    var old = _order.Dequeue();
                    _bytes -= _entries[old].Bytes;
                    _entries.Remove(old);
                }
                // Neither a projected consumer nor the existing path-based
                // decoded cache can mutate the memo's private snapshot.
                _entries.Add(key, (new List<T>(values), bytes));
                _order.Enqueue(key);
                _bytes += bytes;
            }
        }
    }
}
