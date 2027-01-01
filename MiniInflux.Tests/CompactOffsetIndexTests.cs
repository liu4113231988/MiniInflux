using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class CompactOffsetIndexTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"mini-offset-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    [Fact]
    public void LargeV4Index_StaysWithinExistingBudgetAndProjectsExactBlocks()
    {
        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "l2-large.seg");
        // 28,000 blocks and long repeated canonical names would exceed the
        // previous 12 MiB per-file estimate (384 + 2*name lengths per block).
        const int series = 1000, blocksPerSeries = 28;
        var tags = Enumerable.Range(0, series)
            .Select(i => $"host=s{i:0000},site={new string('x', 100)}").ToArray();
        var columns = new List<SegmentColumn>(series * blocksPerSeries);
        for (var block = 0; block < blocksPerSeries; block++)
            for (var i = 0; i < series; i++)
            {
                var t = 1000L * block + i % 3;
                columns.Add(new("cpu", tags[i], "value", FieldKind.Float, t, t,
                    [t], [FieldValue.FromDouble(i + block / 100.0)]));
            }
        SegmentWriter.WriteColumns(path, columns);
        Assert.True(new FileInfo(path).Length >= 2L * 1024 * 1024);
        var fields = new HashSet<string>(StringComparer.Ordinal) { "value" };
        const long lo = 10000, hi = 10002;
        var expected = SegmentReader.EnumerateSegmentColumnsSequential(path, fields, "cpu", lo, hi, null).ToList();
        Assert.Equal(series, expected.Count);

        using (var profile = new ReadPhaseProfile())
        {
            var narrow = SegmentReader.ReadSegment(path, fields, "cpu", lo, hi, new HashSet<string> { tags[3], tags[900] });
            Assert.Equal(2, narrow.Count);
            Assert.Equal(2L, profile.Calls(ReadPhaseProfile.Phase.OffsetIndexBlock));
            Assert.Equal(1L, profile.Calls(ReadPhaseProfile.Phase.OffsetIndexBuild));
            Assert.Equal(new[] { tags[3], tags[900] }, narrow.Select(c => c.TagsCanonical));
        }

        using (var profile = new ReadPhaseProfile())
        {
            // Once the selective read has warmed the compact index, the broad
            // selective time window skips all unrelated physical headers.
            var broad = SegmentReader.EnumerateProjectedColumns(path, fields, "cpu", lo, hi, null, 1, 8L << 20,
                CancellationToken.None).ToList();
            Assert.Equal(series, broad.Count);
            Assert.Equal(series, profile.Calls(ReadPhaseProfile.Phase.OffsetIndexBlock));
            for (var i = 0; i < expected.Count; i++)
            {
                Assert.Equal(expected[i].TagsCanonical, broad[i].TagsCanonical);
                Assert.Equal(expected[i].Timestamps, broad[i].Timestamps);
                Assert.Equal(expected[i].Values, broad[i].Values);
            }
            var timestamps = SegmentReader.ReadSegmentTimestampsOnly(path, fields, "cpu", lo, hi,
                new HashSet<string> { tags[900] });
            Assert.Equal(expected[900].Timestamps, Assert.Single(timestamps).Timestamps);
        }

        using (var profile = new ReadPhaseProfile())
        {
            var dense = SegmentReader.EnumerateProjectedColumns(path, fields, "cpu", 0, 27002, null, 1,
                8L << 20, CancellationToken.None).ToList();
            Assert.Equal(columns.Count, dense.Count);
            Assert.Equal(0L, profile.Calls(ReadPhaseProfile.Phase.OffsetIndexBlock));
        }

        // A changed file identity cannot reuse a warmed index to bypass CRC.
        using (var file = File.Open(path, FileMode.Open, FileAccess.ReadWrite))
        {
            file.Position = file.Length - 1;
            var value = file.ReadByte();
            file.Position--;
            file.WriteByte((byte)(value ^ 1));
        }
        File.SetLastWriteTimeUtc(path, DateTime.UtcNow.AddSeconds(5));
        Assert.Throws<InvalidDataException>(() => SegmentReader.EnumerateProjectedColumns(path, fields,
            "cpu", lo, hi, null, 1, 8L << 20, CancellationToken.None).ToList());
        Assert.True(SegmentReader.IsQuarantined(path));
    }
}
