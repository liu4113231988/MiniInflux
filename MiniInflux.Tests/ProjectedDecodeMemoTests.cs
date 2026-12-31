using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class ProjectedDecodeMemoTests
{
    [Fact]
    public void IdenticalPayloads_ReturnIndependentListsAndCountHits()
    {
        using var profile = new ReadPhaseProfile();
        var memo = new ProjectedDecodeMemo(1 << 20);
        var ts = Enumerable.Range(0, 1024).Select(i => 1000000000000L + 60 * i).ToList();
        var values = Enumerable.Repeat(FieldValue.FromDouble(-0d), 1024).ToList();
        var t = CompressionCodec.EncodeTimestampsAdaptive(ts);
        var v = CompressionCodec.EncodeValuesAdaptive(FieldKind.Float, values);
        var first = memo.Timestamps(t.Codec, t.Compression, t.Payload, ts.Count);
        var firstValues = memo.Values(FieldKind.Float, v.Codec, v.Compression, v.Payload, values.Count);
        first[0] = -1;
        firstValues[0] = FieldValue.FromDouble(99);
        var second = memo.Timestamps(t.Codec, t.Compression, t.Payload.ToArray(), ts.Count);
        var secondValues = memo.Values(FieldKind.Float, v.Codec, v.Compression, v.Payload.ToArray(), values.Count);
        Assert.Equal(ts, second);
        Assert.Equal(values.Select(x => BitConverter.DoubleToInt64Bits(x.Float)),
            secondValues.Select(x => BitConverter.DoubleToInt64Bits(x.Float)));
        Assert.Equal(1, profile.Calls(ReadPhaseProfile.Phase.TimestampMemoHit));
        Assert.Equal(1, profile.Calls(ReadPhaseProfile.Phase.ValueMemoHit));
        Assert.Throws<InvalidDataException>(() => memo.Timestamps(t.Codec, t.Compression, t.Payload, ts.Count - 1));
        Assert.Throws<InvalidDataException>(() => memo.Values(FieldKind.Float, v.Codec, v.Compression, v.Payload, values.Count - 1));
    }

    [Fact]
    public void BoundedMemo_DifferentPayloadsNeverAliasAndEvictionIsSafe()
    {
        var memo = new ProjectedDecodeMemo(8192);
        for (var pass = 0; pass < 2; pass++)
            for (var k = 0; k < 300; k++)
            {
                var ts = Enumerable.Range(0, 64).Select(i => k * 10000L + i * 3).ToList();
                var t = CompressionCodec.EncodeTimestampsAdaptive(ts);
                Assert.Equal(ts, memo.Timestamps(t.Codec, t.Compression, t.Payload, ts.Count));
                var values = Enumerable.Repeat(FieldValue.FromInteger(k), 64).ToList();
                var v = CompressionCodec.EncodeValuesAdaptive(FieldKind.Integer, values);
                Assert.Equal(values, memo.Values(FieldKind.Integer, v.Codec, v.Compression, v.Payload, values.Count));
            }
    }

    [Fact]
    public void StringPayloads_AreNeverRetainedByFixedWidthMemo()
    {
        using var profile = new ReadPhaseProfile();
        var memo = new ProjectedDecodeMemo(1 << 20);
        var values = Enumerable.Repeat(FieldValue.FromString(new string('x', 4096)), 1024).ToList();
        var encoded = CompressionCodec.EncodeValuesAdaptive(FieldKind.String, values);
        for (var i = 0; i < 2; i++)
            Assert.Equal(values, memo.Values(FieldKind.String, encoded.Codec, encoded.Compression, encoded.Payload, values.Count));
        Assert.Equal(0, profile.Calls(ReadPhaseProfile.Phase.ValueMemoHit));
    }

    [Fact]
    public void ConcurrentMemoHits_AreExactAndIndependent()
    {
        var memo = new ProjectedDecodeMemo(1 << 20);
        var ts = Enumerable.Range(0, 1024).Select(i => i * 10L).ToList();
        var encoded = CompressionCodec.EncodeTimestampsAdaptive(ts);
        Parallel.For(0, 100, i =>
        {
            var result = memo.Timestamps(encoded.Codec, encoded.Compression, encoded.Payload.ToArray(), ts.Count);
            Assert.Equal(ts, result);
            result[0] = -i;
        });
    }
}
