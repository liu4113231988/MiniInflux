using System.Buffers;
using System.Buffers.Binary;
using System.IO.Compression;
using System.Numerics;
using MiniInflux.Net10.Model;

namespace MiniInflux.Net10.Storage;

public enum TimestampCodecKind : byte
{
    DeltaOfDeltaVarint = 0,
    Gorilla = 1
}

public enum ValueCodecKind : byte
{
    Legacy = 0,
    Gorilla = 1
}

public enum BlockCompressionKind : byte
{
    None = 0,
    Brotli = 1
}

public readonly record struct TimestampEncodedBlock(
    TimestampCodecKind Codec,
    BlockCompressionKind Compression,
    byte[] Payload);

public readonly record struct ValueEncodedBlock(
    ValueCodecKind Codec,
    BlockCompressionKind Compression,
    byte[] Payload);

public static class CompressionCodec
{
    public static byte[] EncodeTimestamps(IReadOnlyList<long> timestamps) => EncodeTimestampsLegacy(timestamps);

    public static List<long> DecodeTimestamps(byte[] data) => DecodeTimestampsLegacy(data);

    public static byte[] EncodeTimestamps(TimestampCodecKind codec, IReadOnlyList<long> timestamps) => codec switch
    {
        TimestampCodecKind.DeltaOfDeltaVarint => EncodeTimestampsLegacy(timestamps),
        TimestampCodecKind.Gorilla => EncodeTimestampsGorilla(timestamps),
        _ => throw new InvalidDataException($"unsupported timestamp codec: {codec}")
    };

    public static List<long> DecodeTimestamps(TimestampCodecKind codec, byte[] data) => codec switch
    {
        TimestampCodecKind.DeltaOfDeltaVarint => DecodeTimestampsLegacy(data),
        TimestampCodecKind.Gorilla => DecodeTimestampsGorilla(data),
        _ => throw new InvalidDataException($"unsupported timestamp codec: {codec}")
    };

    public static byte[] EncodeValues(FieldKind kind, IReadOnlyList<FieldValue> values) => EncodeValuesLegacy(kind, values);

    public static List<FieldValue> DecodeValues(FieldKind kind, byte[] data) => DecodeValuesLegacy(kind, data);

    public static byte[] EncodeValues(FieldKind kind, ValueCodecKind codec, IReadOnlyList<FieldValue> values) => codec switch
    {
        ValueCodecKind.Legacy => EncodeValuesLegacy(kind, values),
        ValueCodecKind.Gorilla when kind == FieldKind.Float => EncodeFloatValuesGorilla(values),
        ValueCodecKind.Gorilla => throw new InvalidDataException($"gorilla value codec only supports float fields, got {kind}"),
        _ => throw new InvalidDataException($"unsupported value codec: {codec}")
    };

    public static List<FieldValue> DecodeValues(FieldKind kind, ValueCodecKind codec, byte[] data) => codec switch
    {
        ValueCodecKind.Legacy => DecodeValuesLegacy(kind, data),
        ValueCodecKind.Gorilla when kind == FieldKind.Float => DecodeFloatValuesGorilla(data),
        ValueCodecKind.Gorilla => throw new InvalidDataException($"gorilla value codec only supports float fields, got {kind}"),
        _ => throw new InvalidDataException($"unsupported value codec: {codec}")
    };

    public static TimestampEncodedBlock EncodeTimestampsAdaptive(IReadOnlyList<long> timestamps)
    {
        return ChooseBestTimestampBlock(
            (TimestampCodecKind.DeltaOfDeltaVarint, EncodeTimestampsLegacy(timestamps)),
            (TimestampCodecKind.Gorilla, EncodeTimestampsGorilla(timestamps)));
    }

    public static TimestampEncodedBlock EncodeTimestampsBlock(TimestampCodecKind codec, IReadOnlyList<long> timestamps)
    {
        var payload = EncodeTimestamps(codec, timestamps);
        var compressed = MaybeCompress(payload);
        return new TimestampEncodedBlock(codec, compressed.Compression, compressed.Payload);
    }

    public static List<long> DecodeTimestamps(TimestampCodecKind codec, BlockCompressionKind compression, byte[] payload)
    {
        var decoded = Decompress(compression, payload);
        return codec switch
        {
            TimestampCodecKind.DeltaOfDeltaVarint => DecodeTimestampsLegacy(decoded),
            TimestampCodecKind.Gorilla => DecodeTimestampsGorilla(decoded),
            _ => throw new InvalidDataException($"unsupported timestamp codec: {codec}")
        };
    }

    public static ValueEncodedBlock EncodeValuesAdaptive(FieldKind kind, IReadOnlyList<FieldValue> values)
    {
        if (kind != FieldKind.Float)
            return ChooseBestValueBlock((ValueCodecKind.Legacy, EncodeValuesLegacy(kind, values)));

        return ChooseAdaptiveFloatBlock(values);
    }

    // Cold output may spend additional CPU only when a cheap candidate indicates substantial
    // compressibility. Keep the hot flush codec policy and all v4 decoder IDs unchanged.
    internal static ValueEncodedBlock EncodeValuesCold(FieldKind kind, IReadOnlyList<FieldValue> values)
        => kind == FieldKind.Float ? ChooseAdaptiveFloatBlock(values, cold: true) : EncodeValuesAdaptive(kind, values);

    public static ValueEncodedBlock EncodeValuesBlock(FieldKind kind, ValueCodecKind codec, IReadOnlyList<FieldValue> values)
    {
        var payload = EncodeValues(kind, codec, values);
        var compressed = MaybeCompress(payload);
        return new ValueEncodedBlock(codec, compressed.Compression, compressed.Payload);
    }

    public static ValueEncodedBlock EncodeValuesBlock(FieldKind kind, ValueCodecKind codec, BlockCompressionKind compression, IReadOnlyList<FieldValue> values)
    {
        var payload = EncodeValues(kind, codec, values);
        var finalPayload = compression switch
        {
            BlockCompressionKind.None => payload,
            BlockCompressionKind.Brotli => CompressBrotli(payload),
            _ => throw new InvalidDataException($"unsupported block compression: {compression}")
        };

        return new ValueEncodedBlock(codec, compression, finalPayload);
    }

    public static List<FieldValue> DecodeValues(FieldKind kind, ValueCodecKind codec, BlockCompressionKind compression, byte[] payload)
    {
        var decoded = Decompress(compression, payload);
        return codec switch
        {
            ValueCodecKind.Legacy => DecodeValuesLegacy(kind, decoded),
            ValueCodecKind.Gorilla when kind == FieldKind.Float => DecodeFloatValuesGorilla(decoded),
            ValueCodecKind.Gorilla => throw new InvalidDataException($"gorilla value codec only supports float fields, got {kind}"),
            _ => throw new InvalidDataException($"unsupported value codec: {codec}")
        };
    }

    // V4 block headers already contain the exact point count. A numeric
    // payload needs at most ten encoded bytes per sample plus its count and
    // fixed initial bits. Decode Brotli straight into bounded pooled storage
    // instead of growing a MemoryStream and copying it again.
    private const int MaxPooledNumericPoints = 1_000_000;

    internal static List<long> DecodeTimestamps(TimestampCodecKind codec, BlockCompressionKind compression,
        byte[] payload, int expectedCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(expectedCount);
        List<long> Decode(ReadOnlySpan<byte> data) => codec switch
        {
            TimestampCodecKind.DeltaOfDeltaVarint => DecodeTimestampsLegacy(data, expectedCount),
            TimestampCodecKind.Gorilla => DecodeTimestampsGorilla(data, expectedCount),
            _ => throw new InvalidDataException($"unsupported timestamp codec: {codec}")
        };
        if (compression == BlockCompressionKind.None) return Decode(payload);
        if (compression != BlockCompressionKind.Brotli)
            throw new InvalidDataException($"unsupported block compression: {compression}");
        if (expectedCount > MaxPooledNumericPoints)
            return Decode(DecompressBrotli(payload));
        var buffer = ArrayPool<byte>.Shared.Rent(checked(expectedCount * 10 + 32));
        try
        {
            var decoded = DecompressNumeric(payload, buffer.AsSpan(0, expectedCount * 10 + 32));
            return Decode(buffer.AsSpan(0, decoded));
        }
        finally { ArrayPool<byte>.Shared.Return(buffer); }
    }

    internal static List<FieldValue> DecodeValues(FieldKind kind, ValueCodecKind codec, BlockCompressionKind compression,
        byte[] payload, int expectedCount)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(expectedCount);
        // Dictionary-encoded strings are not bounded by point count.
        if (kind == FieldKind.String)
        {
            var result = DecodeValues(kind, codec, compression, payload);
            if (result.Count != expectedCount) throw new InvalidDataException("value block point count mismatch");
            return result;
        }
        List<FieldValue> Decode(ReadOnlySpan<byte> data) => (kind, codec) switch
        {
            (FieldKind.Float, ValueCodecKind.Legacy) => DecodeFloatValuesLegacy(data, expectedCount),
            (FieldKind.Float, ValueCodecKind.Gorilla) => DecodeFloatValuesGorilla(data, expectedCount),
            (FieldKind.Integer, ValueCodecKind.Legacy) => DecodeIntValuesLegacy(data, expectedCount),
            (FieldKind.Boolean, ValueCodecKind.Legacy) => DecodeBoolValuesLegacy(data, expectedCount),
            _ => throw new InvalidDataException($"unsupported field/codec: {kind}, {codec}")
        };
        if (compression == BlockCompressionKind.None) return Decode(payload);
        if (compression != BlockCompressionKind.Brotli)
            throw new InvalidDataException($"unsupported block compression: {compression}");
        if (expectedCount > MaxPooledNumericPoints)
            return Decode(DecompressBrotli(payload));
        var buffer = ArrayPool<byte>.Shared.Rent(checked(expectedCount * 10 + 32));
        try
        {
            var decoded = DecompressNumeric(payload, buffer.AsSpan(0, expectedCount * 10 + 32));
            return Decode(buffer.AsSpan(0, decoded));
        }
        finally { ArrayPool<byte>.Shared.Return(buffer); }
    }

    private static int DecompressNumeric(ReadOnlySpan<byte> payload, Span<byte> output)
    {
        using var decoder = new BrotliDecoder();
        var status = decoder.Decompress(payload, output, out var consumed, out var written);
        if (status != OperationStatus.Done || consumed != payload.Length)
            throw new InvalidDataException("invalid or oversized Brotli numeric block");
        return written;
    }

    // Span-based varint avoids a MemoryStream.ReadByte call for every byte.
    // The tenth byte can carry only the highest bit of UInt64.
    private static ulong ReadVarUInt64(ReadOnlySpan<byte> data, ref int offset)
    {
        if ((uint)offset >= (uint)data.Length) throw new EndOfStreamException();
        var first = data[offset++];
        if (first < 128) return first;
        ulong value = (uint)(first & 127);
        for (int shift = 7; shift <= 63; shift += 7)
        {
            if ((uint)offset >= (uint)data.Length) throw new EndOfStreamException();
            var b = data[offset++];
            if (shift == 63 && b > 1) throw new InvalidDataException("invalid UInt64 varint");
            value |= (ulong)(b & 127) << shift;
            if (b < 128) return value;
        }
        throw new InvalidDataException("invalid UInt64 varint");
    }

    private static int ReadCount(ReadOnlySpan<byte> data, ref int offset, int expectedCount)
    {
        var count = ReadVarUInt64(data, ref offset);
        if (count > int.MaxValue || (expectedCount >= 0 && count != (ulong)expectedCount))
            throw new InvalidDataException("invalid compressed block point count");
        return (int)count;
    }

    private static TimestampEncodedBlock ChooseBestTimestampBlock(params (TimestampCodecKind Codec, byte[] Payload)[] candidates)
    {
        if (candidates.Length == 0)
            throw new InvalidOperationException("no timestamp codec candidates available");

        var bestBase = candidates
            .OrderBy(candidate => candidate.Payload.Length)
            .First();

        var compressed = MaybeCompress(bestBase.Payload);
        return new TimestampEncodedBlock(bestBase.Codec, compressed.Compression, compressed.Payload);
    }

    private static ValueEncodedBlock ChooseBestValueBlock(params (ValueCodecKind Codec, byte[] Payload)[] candidates)
    {
        if (candidates.Length == 0)
            throw new InvalidOperationException("no value codec candidates available");

        var bestBase = candidates
            .OrderBy(candidate => candidate.Payload.Length)
            .First();

        var compressed = MaybeCompress(bestBase.Payload);
        return new ValueEncodedBlock(bestBase.Codec, compressed.Compression, compressed.Payload);
    }

    private static ValueEncodedBlock ChooseAdaptiveFloatBlock(IReadOnlyList<FieldValue> values, bool cold = false)
    {
        // Both legacy candidates use identical encoded bytes; only their compression differs.
        var legacy = EncodeValuesLegacy(FieldKind.Float, values);
        var candidates = new[]
        {
            new ValueEncodedBlock(ValueCodecKind.Legacy, BlockCompressionKind.None, legacy),
            new ValueEncodedBlock(ValueCodecKind.Legacy, BlockCompressionKind.Brotli, CompressBrotli(legacy)),
            EncodeValuesBlock(FieldKind.Float, ValueCodecKind.Gorilla, BlockCompressionKind.None, values)
        };

        var minBytes = candidates.Min(candidate => candidate.Payload.Length);
        var baseline = candidates
            .OrderBy(candidate => ScoreFloatCandidate(candidate, minBytes))
            .ThenBy(candidate => candidate.Payload.Length)
            .First();
        if (!cold || values.Count < 128)
            return baseline;

        // Do not exchange a tiny space saving for expensive decompression. For already
        // strongly compressible blocks, try Gorilla+Brotli as the additional v4 candidate.
        var rawMin = Math.Min(candidates[0].Payload.Length, candidates[2].Payload.Length);
        if (candidates[1].Payload.Length * 2L > rawMin &&
            candidates[2].Payload.Length * 2L > values.Count)
            return baseline;

        var gorilla = new ValueEncodedBlock(ValueCodecKind.Gorilla, BlockCompressionKind.Brotli,
            CompressBrotli(candidates[2].Payload));
        var dense = candidates[1].Payload.Length <= gorilla.Payload.Length ? candidates[1] : gorilla;
        // A new compressed decode path needs at least a 50% space saving relative to RAW;
        // when already compressed require at least a 20% improvement over the existing output.
        var threshold = baseline.Compression == BlockCompressionKind.None ? 2L : 5L;
        var factor = baseline.Compression == BlockCompressionKind.None ? 1L : 4L;
        return dense.Payload.Length * threshold <= baseline.Payload.Length * factor ? dense : baseline;
    }

    private static (BlockCompressionKind Compression, byte[] Payload) MaybeCompress(byte[] payload)
    {
        var compressed = CompressBrotli(payload);
        return compressed.Length < payload.Length
            ? (BlockCompressionKind.Brotli, compressed)
            : (BlockCompressionKind.None, payload);
    }

    private static double ScoreFloatCandidate(ValueEncodedBlock candidate, int minBytes)
    {
        var normalizedBytes = candidate.Payload.Length / (double)Math.Max(1, minBytes);
        var speedCost = candidate switch
        {
            { Codec: ValueCodecKind.Legacy, Compression: BlockCompressionKind.None } => 1.00,
            { Codec: ValueCodecKind.Gorilla, Compression: BlockCompressionKind.None } => 1.15,
            { Codec: ValueCodecKind.Legacy, Compression: BlockCompressionKind.Brotli } => 5.00,
            { Codec: ValueCodecKind.Gorilla, Compression: BlockCompressionKind.Brotli } => 6.00,
            _ => 8.00
        };

        return normalizedBytes * 2.5 + speedCost;
    }

    private static byte[] Decompress(BlockCompressionKind compression, byte[] payload) => compression switch
    {
        BlockCompressionKind.None => payload,
        BlockCompressionKind.Brotli => DecompressBrotli(payload),
        _ => throw new InvalidDataException($"unsupported block compression: {compression}")
    };

    private static byte[] EncodeTimestampsLegacy(IReadOnlyList<long> timestamps)
    {
        using var ms = new MemoryStream();
        Varint.WriteUInt64(ms, (ulong)timestamps.Count);
        if (timestamps.Count == 0)
            return ms.ToArray();

        Varint.WriteUInt64(ms, Varint.ZigZag(timestamps[0]));
        long previous = timestamps[0];
        long previousDelta = 0;
        for (int i = 1; i < timestamps.Count; i++)
        {
            var delta = timestamps[i] - previous;
            Varint.WriteUInt64(ms, Varint.ZigZag(delta - previousDelta));
            previous = timestamps[i];
            previousDelta = delta;
        }

        return ms.ToArray();
    }

    private static List<long> DecodeTimestampsLegacy(ReadOnlySpan<byte> data, int expectedCount = -1)
    {
        var offset = 0;
        var count = ReadCount(data, ref offset, expectedCount);
        if (count > data.Length - offset) throw new InvalidDataException("truncated varint block");
        var result = new List<long>(count);
        if (count == 0)
            return result;

        var first = Varint.UnZigZag(ReadVarUInt64(data, ref offset));
        result.Add(first);
        long previous = first;
        long previousDelta = 0;
        for (int i = 1; i < count; i++)
        {
            var deltaOfDelta = Varint.UnZigZag(ReadVarUInt64(data, ref offset));
            var delta = previousDelta + deltaOfDelta;
            var timestamp = previous + delta;
            result.Add(timestamp);
            previous = timestamp;
            previousDelta = delta;
        }

        return result;
    }

    private static byte[] EncodeTimestampsGorilla(IReadOnlyList<long> timestamps)
    {
        using var ms = new MemoryStream();
        Varint.WriteUInt64(ms, (ulong)timestamps.Count);
        if (timestamps.Count == 0)
            return ms.ToArray();

        using var writer = new BitWriter(ms);
        writer.WriteBits(unchecked((ulong)timestamps[0]), 64);
        if (timestamps.Count == 1)
            return ms.ToArray();

        long previous = timestamps[0];
        long previousDelta = timestamps[1] - timestamps[0];
        writer.WriteBits(unchecked((ulong)previousDelta), 64);
        previous = timestamps[1];

        for (int i = 2; i < timestamps.Count; i++)
        {
            var delta = timestamps[i] - previous;
            var deltaOfDelta = delta - previousDelta;
            WriteTimestampDeltaOfDelta(writer, deltaOfDelta);
            previous = timestamps[i];
            previousDelta = delta;
        }

        writer.Flush();
        return ms.ToArray();
    }

    private static List<long> DecodeTimestampsGorilla(ReadOnlySpan<byte> data, int expectedCount = -1)
    {
        var offset = 0;
        var count = ReadCount(data, ref offset, expectedCount);
        var requiredBits = count == 0 ? 0L : count == 1 ? 64L : 128L + count - 2;
        if (requiredBits > (data.Length - offset) * 8L)
            throw new InvalidDataException("truncated Gorilla block");
        var result = new List<long>(count);
        if (count == 0)
            return result;

        var reader = new BitReader(data[offset..]);
        var first = unchecked((long)reader.ReadBits(64));
        result.Add(first);
        if (count == 1)
            return result;

        long previous = first;
        long previousDelta = unchecked((long)reader.ReadBits(64));
        var second = previous + previousDelta;
        result.Add(second);
        previous = second;

        for (int i = 2; i < count; i++)
        {
            var deltaOfDelta = ReadTimestampDeltaOfDelta(ref reader);
            var delta = previousDelta + deltaOfDelta;
            var timestamp = previous + delta;
            result.Add(timestamp);
            previous = timestamp;
            previousDelta = delta;
        }

        return result;
    }

    private static void WriteTimestampDeltaOfDelta(BitWriter writer, long deltaOfDelta)
    {
        if (deltaOfDelta == 0)
        {
            writer.WriteBit(false);
            return;
        }

        if (deltaOfDelta >= -63 && deltaOfDelta <= 64)
        {
            writer.WriteBits(0b10, 2);
            writer.WriteBits((ulong)(deltaOfDelta + 63), 7);
            return;
        }

        if (deltaOfDelta >= -255 && deltaOfDelta <= 256)
        {
            writer.WriteBits(0b110, 3);
            writer.WriteBits((ulong)(deltaOfDelta + 255), 9);
            return;
        }

        if (deltaOfDelta >= -2047 && deltaOfDelta <= 2048)
        {
            writer.WriteBits(0b1110, 4);
            writer.WriteBits((ulong)(deltaOfDelta + 2047), 12);
            return;
        }

        writer.WriteBits(0b1111, 4);
        writer.WriteBits(unchecked((ulong)deltaOfDelta), 64);
    }

    private static long ReadTimestampDeltaOfDelta(ref BitReader reader)
    {
        if (!reader.ReadBit())
            return 0;

        if (!reader.ReadBit())
            return (long)reader.ReadBits(7) - 63;

        if (!reader.ReadBit())
            return (long)reader.ReadBits(9) - 255;

        if (!reader.ReadBit())
            return (long)reader.ReadBits(12) - 2047;

        return unchecked((long)reader.ReadBits(64));
    }

    private static byte[] EncodeValuesLegacy(FieldKind kind, IReadOnlyList<FieldValue> values) => kind switch
    {
        FieldKind.Float => EncodeFloatValuesLegacy(values),
        FieldKind.Integer => EncodeIntValuesLegacy(values),
        FieldKind.Boolean => EncodeBoolValuesLegacy(values),
        FieldKind.String => EncodeStringValuesLegacy(values),
        _ => []
    };

    private static List<FieldValue> DecodeValuesLegacy(FieldKind kind, byte[] data) => kind switch
    {
        FieldKind.Float => DecodeFloatValuesLegacy(data),
        FieldKind.Integer => DecodeIntValuesLegacy(data),
        FieldKind.Boolean => DecodeBoolValuesLegacy(data),
        FieldKind.String => DecodeStringValuesLegacy(data),
        _ => []
    };

    private static byte[] EncodeFloatValuesLegacy(IReadOnlyList<FieldValue> values)
    {
        using var ms = new MemoryStream();
        Varint.WriteUInt64(ms, (ulong)values.Count);
        ulong previous = 0;
        foreach (var value in values)
        {
            var bits = unchecked((ulong)BitConverter.DoubleToInt64Bits(value.Float));
            Varint.WriteUInt64(ms, bits ^ previous);
            previous = bits;
        }
        return ms.ToArray();
    }

    private static List<FieldValue> DecodeFloatValuesLegacy(ReadOnlySpan<byte> data, int expectedCount = -1)
    {
        var offset = 0;
        var count = ReadCount(data, ref offset, expectedCount);
        if (count > data.Length - offset) throw new InvalidDataException("truncated varint block");
        var result = new List<FieldValue>(count);
        ulong previous = 0;
        for (int i = 0; i < count; i++)
        {
            var bits = ReadVarUInt64(data, ref offset) ^ previous;
            result.Add(FieldValue.FromDouble(BitConverter.Int64BitsToDouble(unchecked((long)bits))));
            previous = bits;
        }
        return result;
    }

    private static byte[] EncodeFloatValuesGorilla(IReadOnlyList<FieldValue> values)
    {
        using var ms = new MemoryStream();
        Varint.WriteUInt64(ms, (ulong)values.Count);
        if (values.Count == 0)
            return ms.ToArray();

        using var writer = new BitWriter(ms);
        var previousBits = unchecked((ulong)BitConverter.DoubleToInt64Bits(values[0].Float));
        writer.WriteBits(previousBits, 64);

        var previousLeading = 0;
        var previousTrailing = 0;
        var hasWindow = false;

        for (int i = 1; i < values.Count; i++)
        {
            var currentBits = unchecked((ulong)BitConverter.DoubleToInt64Bits(values[i].Float));
            var xor = previousBits ^ currentBits;
            if (xor == 0)
            {
                writer.WriteBit(false);
                previousBits = currentBits;
                continue;
            }

            writer.WriteBit(true);
            var leading = BitOperations.LeadingZeroCount(xor);
            var trailing = BitOperations.TrailingZeroCount(xor);
            var significantBits = 64 - leading - trailing;

            if (hasWindow && leading >= previousLeading && trailing >= previousTrailing)
            {
                writer.WriteBit(false);
                var reusableBits = 64 - previousLeading - previousTrailing;
                writer.WriteBits(xor >> previousTrailing, reusableBits);
            }
            else
            {
                writer.WriteBit(true);
                writer.WriteBits((ulong)leading, 6);
                writer.WriteBits((ulong)significantBits, 7);
                writer.WriteBits(xor >> trailing, significantBits);
                previousLeading = leading;
                previousTrailing = trailing;
                hasWindow = true;
            }

            previousBits = currentBits;
        }

        writer.Flush();
        return ms.ToArray();
    }

    private static List<FieldValue> DecodeFloatValuesGorilla(ReadOnlySpan<byte> data, int expectedCount = -1)
    {
        var offset = 0;
        var count = ReadCount(data, ref offset, expectedCount);
        var requiredBits = count == 0 ? 0L : 64L + count - 1;
        if (requiredBits > (data.Length - offset) * 8L)
            throw new InvalidDataException("truncated Gorilla block");
        var result = new List<FieldValue>(count);
        if (count == 0)
            return result;

        var reader = new BitReader(data[offset..]);
        var previousBits = reader.ReadBits(64);
        result.Add(FieldValue.FromDouble(BitConverter.Int64BitsToDouble(unchecked((long)previousBits))));

        var previousLeading = 0;
        var previousTrailing = 0;
        var hasWindow = false;

        for (int i = 1; i < count; i++)
        {
            ulong currentBits;
            if (!reader.ReadBit())
            {
                currentBits = previousBits;
            }
            else if (!reader.ReadBit())
            {
                if (!hasWindow)
                    throw new InvalidDataException("gorilla float stream reused a missing window");

                var reusableBits = 64 - previousLeading - previousTrailing;
                var significant = reader.ReadBits(reusableBits);
                currentBits = previousBits ^ (significant << previousTrailing);
            }
            else
            {
                var leading = checked((int)reader.ReadBits(6));
                var significantBits = checked((int)reader.ReadBits(7));
                if (significantBits <= 0 || significantBits > 64 || leading + significantBits > 64)
                    throw new InvalidDataException("gorilla float stream contains an invalid window");

                var trailing = 64 - leading - significantBits;
                var significant = reader.ReadBits(significantBits);
                currentBits = previousBits ^ (significant << trailing);
                previousLeading = leading;
                previousTrailing = trailing;
                hasWindow = true;
            }

            result.Add(FieldValue.FromDouble(BitConverter.Int64BitsToDouble(unchecked((long)currentBits))));
            previousBits = currentBits;
        }

        return result;
    }

    private static byte[] EncodeIntValuesLegacy(IReadOnlyList<FieldValue> values)
    {
        using var ms = new MemoryStream();
        Varint.WriteUInt64(ms, (ulong)values.Count);
        long previous = 0;
        foreach (var value in values)
        {
            Varint.WriteUInt64(ms, Varint.ZigZag(value.Integer - previous));
            previous = value.Integer;
        }
        return ms.ToArray();
    }

    private static List<FieldValue> DecodeIntValuesLegacy(ReadOnlySpan<byte> data, int expectedCount = -1)
    {
        var offset = 0;
        var count = ReadCount(data, ref offset, expectedCount);
        if (count > data.Length - offset) throw new InvalidDataException("truncated varint block");
        var result = new List<FieldValue>(count);
        long previous = 0;
        for (int i = 0; i < count; i++)
        {
            previous += Varint.UnZigZag(ReadVarUInt64(data, ref offset));
            result.Add(FieldValue.FromInteger(previous));
        }
        return result;
    }

    private static byte[] EncodeBoolValuesLegacy(IReadOnlyList<FieldValue> values)
    {
        using var ms = new MemoryStream();
        Varint.WriteUInt64(ms, (ulong)values.Count);
        byte current = 0;
        var bitIndex = 0;
        foreach (var value in values)
        {
            if (value.Boolean)
                current |= (byte)(1 << bitIndex);

            bitIndex++;
            if (bitIndex == 8)
            {
                ms.WriteByte(current);
                current = 0;
                bitIndex = 0;
            }
        }

        if (bitIndex > 0)
            ms.WriteByte(current);

        return ms.ToArray();
    }

    /// <summary>
    /// Read a varint count/length as an int. Corrupt payloads can encode values above int.MaxValue,
    /// which would otherwise surface as OverflowException — an exception type the segment readers
    /// do not treat as structural corruption. InvalidDataException routes those files to quarantine
    /// like every other malformed field.
    /// </summary>
    private static int ReadCount(MemoryStream ms)
    {
        var value = Varint.ReadUInt64(ms);
        if (value > int.MaxValue)
            throw new InvalidDataException($"invalid count in compressed block: {value}");
        return (int)value;
    }

    private static List<FieldValue> DecodeBoolValuesLegacy(ReadOnlySpan<byte> data, int expectedCount = -1)
    {
        var offset = 0;
        var count = ReadCount(data, ref offset, expectedCount);
        var payload = data[offset..];
        if ((count + 7L) / 8 > payload.Length)
            throw new InvalidDataException("truncated boolean block");
        var result = new List<FieldValue>(count);
        for (int i = 0; i < count; i++)
            result.Add(FieldValue.FromBoolean(((payload[i / 8] >> (i % 8)) & 1) == 1));
        return result;
    }

    private static byte[] EncodeStringValuesLegacy(IReadOnlyList<FieldValue> values)
    {
        using var ms = new MemoryStream();
        Varint.WriteUInt64(ms, (ulong)values.Count);

        var dictionary = new Dictionary<string, int>(StringComparer.Ordinal);
        var entries = new List<string>();
        foreach (var value in values)
        {
            var text = value.String ?? string.Empty;
            if (dictionary.ContainsKey(text))
                continue;

            dictionary[text] = entries.Count;
            entries.Add(text);
        }

        Varint.WriteUInt64(ms, (ulong)entries.Count);
        foreach (var entry in entries)
        {
            var bytes = System.Text.Encoding.UTF8.GetBytes(entry);
            Varint.WriteUInt64(ms, (ulong)bytes.Length);
            ms.Write(bytes);
        }

        foreach (var value in values)
            Varint.WriteUInt64(ms, (ulong)dictionary[value.String ?? string.Empty]);

        return ms.ToArray();
    }

    private static List<FieldValue> DecodeStringValuesLegacy(byte[] data)
    {
        using var ms = new MemoryStream(data);
        var count = ReadCount(ms);
        var dictionaryCount = ReadCount(ms);
        var dictionary = new string[dictionaryCount];
        for (int i = 0; i < dictionaryCount; i++)
        {
            var length = ReadCount(ms);
            var bytes = new byte[length];
            ms.ReadExactly(bytes);
            dictionary[i] = System.Text.Encoding.UTF8.GetString(bytes);
        }

        var result = new List<FieldValue>(count);
        for (int i = 0; i < count; i++)
            result.Add(FieldValue.FromString(dictionary[ReadCount(ms)]));
        return result;
    }

    private static byte[] CompressBrotli(byte[] input)
    {
        using var ms = new MemoryStream();
        using (var brotli = new BrotliStream(ms, CompressionLevel.Fastest, leaveOpen: true))
            brotli.Write(input);
        return ms.ToArray();
    }

    private static byte[] DecompressBrotli(byte[] input)
    {
        using var source = new MemoryStream(input);
        using var brotli = new BrotliStream(source, CompressionMode.Decompress);
        using var output = new MemoryStream();
        brotli.CopyTo(output);
        return output.ToArray();
    }

    private sealed class BitWriter : IDisposable
    {
        private readonly Stream _stream;
        private byte _currentByte;
        private int _bitIndex;

        public BitWriter(Stream stream) => _stream = stream;

        public void WriteBit(bool value)
        {
            if (value)
                _currentByte |= (byte)(1 << (7 - _bitIndex));

            _bitIndex++;
            if (_bitIndex == 8)
                FlushCurrentByte();
        }

        public void WriteBits(ulong value, int bitCount)
        {
            for (int i = bitCount - 1; i >= 0; i--)
                WriteBit(((value >> i) & 1UL) != 0);
        }

        public void Flush()
        {
            if (_bitIndex > 0)
                FlushCurrentByte();
        }

        private void FlushCurrentByte()
        {
            _stream.WriteByte(_currentByte);
            _currentByte = 0;
            _bitIndex = 0;
        }

        public void Dispose() => Flush();
    }

    private ref struct BitReader(ReadOnlySpan<byte> data)
    {
        private readonly ReadOnlySpan<byte> _data = data;
        private int _byteOffset;
        private int _bitOffset;

        public bool ReadBit()
        {
            if ((uint)_byteOffset >= (uint)_data.Length)
                throw new EndOfStreamException();
            var value = (_data[_byteOffset] & (128 >> _bitOffset)) != 0;
            if (++_bitOffset == 8)
            {
                _byteOffset++;
                _bitOffset = 0;
            }
            return value;
        }

        public ulong ReadBits(int bitCount)
        {
            if (bitCount == 0) return 0;
            if (bitCount is < 0 or > 64) throw new InvalidDataException("invalid bit count");
            var bytes = _data.Length - _byteOffset;
            if (bytes * 8L - _bitOffset < bitCount) throw new EndOfStreamException();

            // Most Gorilla windows fit in one unaligned 64-bit word. Read the
            // entire window at once, without iterating through individual bits.
            ulong value;
            if (bytes >= 8)
            {
                var word = BinaryPrimitives.ReadUInt64BigEndian(_data[_byteOffset..]);
                value = (word << _bitOffset) >> (64 - bitCount);
                var extra = _bitOffset + bitCount - 64;
                if (extra > 0)
                    value |= (uint)(_data[_byteOffset + 8] >> (8 - extra));
            }
            else
            {
                // At the payload tail there may be fewer than eight bytes.
                // Copy whole available bytes to the high end of the word.
                ulong word = 0;
                for (int i = 0; i < bytes; i++)
                    word |= (ulong)_data[_byteOffset + i] << (56 - i * 8);
                value = (word << _bitOffset) >> (64 - bitCount);
            }
            var advance = _bitOffset + bitCount;
            _byteOffset += advance >> 3;
            _bitOffset = advance & 7;
            return value;
        }
    }

}
