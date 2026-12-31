using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public class CompressionCodecTests
{
    [Fact]
    public void EncodeValuesAdaptive_RepresentativeFloatPatterns_MatchesOriginalCandidateSelection()
    {
        var random = new Random(17);
        var patterns = new[]
        {
            Array.Empty<double>(), new[] { -0.0, 0.0, double.PositiveInfinity, double.NegativeInfinity, double.NaN },
            Enumerable.Repeat(42.5, 4096).ToArray(),
            Enumerable.Range(0, 4096).Select(i => i * 0.1).ToArray(),
            Enumerable.Range(0, 4096).Select(_ => random.NextDouble() * 10000).ToArray()
        };
        foreach (var pattern in patterns)
        {
            var values = pattern.Select(FieldValue.FromDouble).ToArray();
            var candidates = new[]
            {
                CompressionCodec.EncodeValuesBlock(FieldKind.Float, ValueCodecKind.Legacy, BlockCompressionKind.None, values),
                CompressionCodec.EncodeValuesBlock(FieldKind.Float, ValueCodecKind.Legacy, BlockCompressionKind.Brotli, values),
                CompressionCodec.EncodeValuesBlock(FieldKind.Float, ValueCodecKind.Gorilla, BlockCompressionKind.None, values)
            };
            var min = Math.Max(1, candidates.Min(candidate => candidate.Payload.Length));
            var expected = candidates.OrderBy(candidate => candidate.Payload.Length / (double)min * 2.5
                + (candidate.Compression == BlockCompressionKind.Brotli ? 5 : candidate.Codec == ValueCodecKind.Gorilla ? 1.15 : 1))
                .ThenBy(candidate => candidate.Payload.Length).First();
            var actual = CompressionCodec.EncodeValuesAdaptive(FieldKind.Float, values);
            Assert.Equal(expected.Codec, actual.Codec);
            Assert.Equal(expected.Compression, actual.Compression);
            Assert.Equal(expected.Payload, actual.Payload);
        }
    }

    [Fact]
    public void Timestamps_Roundtrip_PreservesValues()
    {
        var timestamps = new List<long> { 1000, 2000, 3000, 4000, 5000 };
        var encoded = CompressionCodec.EncodeTimestamps(timestamps);
        var decoded = CompressionCodec.DecodeTimestamps(encoded);

        Assert.Equal(timestamps, decoded);
    }

    [Fact]
    public void Timestamps_IrregularIntervals_RoundtripPreservesValues()
    {
        var timestamps = new List<long> { 1000, 1500, 3000, 10000, 15000 };
        var encoded = CompressionCodec.EncodeTimestamps(timestamps);
        var decoded = CompressionCodec.DecodeTimestamps(encoded);

        Assert.Equal(timestamps, decoded);
    }

    [Fact]
    public void GorillaTimestamps_Roundtrip_PreservesValues()
    {
        var timestamps = new List<long> { 1_000, 2_000, 3_000, 4_000, 4_500, 5_000, 9_000, 9_500 };
        var encoded = CompressionCodec.EncodeTimestamps(TimestampCodecKind.Gorilla, timestamps);
        var decoded = CompressionCodec.DecodeTimestamps(TimestampCodecKind.Gorilla, encoded);

        Assert.Equal(timestamps, decoded);
    }

    [Fact]
    public void Doubles_Roundtrip_PreservesValues()
    {
        var values = new List<FieldValue>
        {
            FieldValue.FromDouble(1.5),
            FieldValue.FromDouble(2.5),
            FieldValue.FromDouble(3.5),
            FieldValue.FromDouble(1.5)
        };
        var encoded = CompressionCodec.EncodeValues(FieldKind.Float, values);
        var decoded = CompressionCodec.DecodeValues(FieldKind.Float, encoded);

        Assert.Equal(values.Count, decoded.Count);
        for (int i = 0; i < values.Count; i++)
            Assert.Equal(values[i].Float, decoded[i].Float, 10);
    }

    [Fact]
    public void GorillaDoubles_Roundtrip_PreservesValues()
    {
        var values = new List<FieldValue>
        {
            FieldValue.FromDouble(12.25),
            FieldValue.FromDouble(12.25),
            FieldValue.FromDouble(12.5),
            FieldValue.FromDouble(13.0),
            FieldValue.FromDouble(13.0),
            FieldValue.FromDouble(14.75)
        };

        var encoded = CompressionCodec.EncodeValues(FieldKind.Float, ValueCodecKind.Gorilla, values);
        var decoded = CompressionCodec.DecodeValues(FieldKind.Float, ValueCodecKind.Gorilla, encoded);

        Assert.Equal(values.Count, decoded.Count);
        for (int i = 0; i < values.Count; i++)
            Assert.Equal(values[i].Float, decoded[i].Float, 10);
    }

    [Fact]
    public void Integers_Roundtrip_PreservesValues()
    {
        var values = new List<FieldValue>
        {
            FieldValue.FromInteger(100),
            FieldValue.FromInteger(200),
            FieldValue.FromInteger(150),
            FieldValue.FromInteger(300)
        };
        var encoded = CompressionCodec.EncodeValues(FieldKind.Integer, values);
        var decoded = CompressionCodec.DecodeValues(FieldKind.Integer, encoded);

        Assert.Equal(values.Count, decoded.Count);
        for (int i = 0; i < values.Count; i++)
            Assert.Equal(values[i].Integer, decoded[i].Integer);
    }

    [Fact]
    public void Booleans_Roundtrip_PreservesValues()
    {
        var values = new List<FieldValue>
        {
            FieldValue.FromBoolean(true),
            FieldValue.FromBoolean(false),
            FieldValue.FromBoolean(true),
            FieldValue.FromBoolean(true),
            FieldValue.FromBoolean(false)
        };
        var encoded = CompressionCodec.EncodeValues(FieldKind.Boolean, values);
        var decoded = CompressionCodec.DecodeValues(FieldKind.Boolean, encoded);

        Assert.Equal(values.Count, decoded.Count);
        for (int i = 0; i < values.Count; i++)
            Assert.Equal(values[i].Boolean, decoded[i].Boolean);
    }

    [Fact]
    public void Strings_Roundtrip_PreservesValues()
    {
        var values = new List<FieldValue>
        {
            FieldValue.FromString("hello"),
            FieldValue.FromString("world"),
            FieldValue.FromString("hello"),
            FieldValue.FromString("test")
        };
        var encoded = CompressionCodec.EncodeValues(FieldKind.String, values);
        var decoded = CompressionCodec.DecodeValues(FieldKind.String, encoded);

        Assert.Equal(values.Count, decoded.Count);
        for (int i = 0; i < values.Count; i++)
            Assert.Equal(values[i].String, decoded[i].String);
    }

    [Fact]
    public void EmptyTimestamps_Roundtrip_ReturnsEmptyList()
    {
        var timestamps = new List<long>();
        var encoded = CompressionCodec.EncodeTimestamps(timestamps);
        var decoded = CompressionCodec.DecodeTimestamps(encoded);

        Assert.Empty(decoded);
    }

    [Fact]
    public void AdaptiveFloatEncoding_CanSelectGorilla()
    {
        var values = Enumerable.Range(0, 256)
            .Select(i => FieldValue.FromDouble(1000.0 + (i / 16) * 0.5))
            .ToList();

        var block = CompressionCodec.EncodeValuesAdaptive(FieldKind.Float, values);
        var decoded = CompressionCodec.DecodeValues(FieldKind.Float, block.Codec, block.Compression, block.Payload);

        Assert.Equal(values.Count, decoded.Count);
        Assert.Equal(ValueCodecKind.Gorilla, block.Codec);
        Assert.Equal(BlockCompressionKind.None, block.Compression);
    }

    [Fact]
    public void AdaptiveFloatEncoding_CanSelectLegacyRawForVolatileSeries()
    {
        var values = Enumerable.Range(0, 256)
            .Select(i => FieldValue.FromDouble(1000.0 + Math.Sin(i / 8.0) * 50.0 + ((i % 7) - 3) * 0.137))
            .ToList();

        var block = CompressionCodec.EncodeValuesAdaptive(FieldKind.Float, values);

        Assert.Equal(ValueCodecKind.Legacy, block.Codec);
        Assert.Equal(BlockCompressionKind.None, block.Compression);
    }

    [Fact]
    public void AdaptiveFloatEncoding_SelectsGorillaForSmoothLinearSeries()
    {
        var values = Enumerable.Range(0, 256)
            .Select(i => FieldValue.FromDouble(1000.0 + i * 0.25))
            .ToList();

        var block = CompressionCodec.EncodeValuesAdaptive(FieldKind.Float, values);

        Assert.Equal(ValueCodecKind.Gorilla, block.Codec);
        Assert.Equal(BlockCompressionKind.None, block.Compression);
    }
    [Theory]
    [InlineData(ValueCodecKind.Legacy)]
    [InlineData(ValueCodecKind.Gorilla)]
    public void NumericBlock_FloatBitPatternsRemainExact(ValueCodecKind codec)
    {
        var random = new Random(623);
        var data = new byte[8];
        var bits = new List<long> { 0, long.MinValue, 1, -1, 0x7ff8000000000001L,
            0x7ff0000000000000L, unchecked((long)0xfff0000000000000UL), 0x000fffffffffffffL };
        for (var i = 0; i < 4096; i++)
        {
            random.NextBytes(data);
            bits.Add(BitConverter.ToInt64(data));
            if (i % 3 == 0) bits.Add(bits[^1]);
        }
        var values = bits.Select(b => FieldValue.FromDouble(BitConverter.Int64BitsToDouble(b))).ToList();
        foreach (var compression in new[] { BlockCompressionKind.None, BlockCompressionKind.Brotli })
        {
            var encoded = CompressionCodec.EncodeValuesBlock(FieldKind.Float, codec, compression, values);
            var decoded = CompressionCodec.DecodeValues(FieldKind.Float, codec, compression, encoded.Payload, values.Count);
            Assert.Equal(bits, decoded.Select(v => BitConverter.DoubleToInt64Bits(v.Float)));
            Assert.Equal(bits, CompressionCodec.DecodeValues(FieldKind.Float, codec, compression, encoded.Payload)
                .Select(v => BitConverter.DoubleToInt64Bits(v.Float)));
            Assert.Throws<InvalidDataException>(() => CompressionCodec.DecodeValues(FieldKind.Float, codec,
                compression, encoded.Payload, values.Count + 1));
        }
    }

    [Theory]
    [InlineData(TimestampCodecKind.DeltaOfDeltaVarint)]
    [InlineData(TimestampCodecKind.Gorilla)]
    public void NumericBlock_TimestampDeltasAndInt64BoundariesRemainExact(TimestampCodecKind codec)
    {
        var random = new Random(123);
        var timestamps = new List<long> { long.MinValue, long.MaxValue, -1, 0, 1, long.MinValue + 2 };
        var changes = new long[] { 0, -63, 64, -255, 256, -2047, 2048, -2048, 2049, long.MinValue, long.MaxValue };
        long delta = 23;
        for (var i = 0; i < 4096; i++)
        {
            delta = unchecked(delta + changes[random.Next(changes.Length)]);
            timestamps.Add(unchecked(timestamps[^1] + delta));
        }
        var block = CompressionCodec.EncodeTimestampsBlock(codec, timestamps);
        Assert.Equal(timestamps, CompressionCodec.DecodeTimestamps(codec, block.Compression, block.Payload, timestamps.Count));
        Assert.Throws<InvalidDataException>(() => CompressionCodec.DecodeTimestamps(codec, block.Compression,
            block.Payload, timestamps.Count - 1));
        // Exercise every truncated uncompressed bit window. A prefix may include
        // padding after the last value, but a shorter payload cannot supply all data.
        var raw = CompressionCodec.EncodeTimestamps(codec, timestamps);
        Assert.ThrowsAny<Exception>(() => CompressionCodec.DecodeTimestamps(codec, BlockCompressionKind.None,
            raw[..^1], timestamps.Count));
    }

    [Fact]
    public void NumericBlock_RejectsOversizedVarintAndTruncatedBoolean()
    {
        // One float, invalid 10th varint byte (more than 64 bits).
        byte[] bad = [1, 128, 128, 128, 128, 128, 128, 128, 128, 128, 2];
        Assert.Throws<InvalidDataException>(() => CompressionCodec.DecodeValues(FieldKind.Float, ValueCodecKind.Legacy,
            BlockCompressionKind.None, bad, 1));
        Assert.Throws<InvalidDataException>(() => CompressionCodec.DecodeValues(FieldKind.Boolean, ValueCodecKind.Legacy,
            BlockCompressionKind.None, [9, 255], 9));
    }

    [Fact]
    public void NumericBlock_BrotliDoesNotDecodeBeyondExpectedCount()
    {
        // Encoded count may claim a smaller block, but a decompression bomb
        // cannot expand past the numeric point budget on V4 reads.
        var compressed = CompressionCodec.EncodeValuesBlock(FieldKind.Integer, ValueCodecKind.Legacy,
            BlockCompressionKind.Brotli, Enumerable.Range(0, 10000).Select(i => FieldValue.FromInteger(i)).ToArray());
        Assert.Throws<InvalidDataException>(() => CompressionCodec.DecodeValues(FieldKind.Integer, ValueCodecKind.Legacy,
            BlockCompressionKind.Brotli, compressed.Payload, 1));
        var integers = new[] { long.MinValue, long.MaxValue, 9007199254740993L, long.MinValue + 1, -1L, 0L };
        var block = CompressionCodec.EncodeValuesBlock(FieldKind.Integer, ValueCodecKind.Legacy, BlockCompressionKind.Brotli,
            integers.Select(FieldValue.FromInteger).ToArray());
        Assert.Equal(integers, CompressionCodec.DecodeValues(FieldKind.Integer, ValueCodecKind.Legacy,
            BlockCompressionKind.Brotli, block.Payload, integers.Length).Select(v => v.Integer));
    }

}
