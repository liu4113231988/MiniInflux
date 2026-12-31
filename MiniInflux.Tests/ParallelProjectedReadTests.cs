using MiniInflux.Net10.Model;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class ParallelProjectedReadTests : IDisposable
{
    private readonly string _root = Path.Combine(Path.GetTempPath(), $"mini-parallel-read-{Guid.NewGuid():N}");

    public void Dispose()
    {
        if (Directory.Exists(_root)) Directory.Delete(_root, true);
    }

    private string Create()
    {
        Directory.CreateDirectory(_root);
        var path = Path.Combine(_root, "l2-original.seg");
        var random = new Random(192);
        var columns = new List<SegmentColumn>();
        for (var i = 0; i < 144; i++)
        {
            var ts = Enumerable.Range(0, 320).Select(n => n * 1000L + i % 7).ToList();
            var field = i % 5 == 0 ? "ignored" : "value";
            var measurement = i % 7 == 0 ? "other" : "cpu";
            var values = ts.Select((t, n) => FieldValue.FromDouble(i % 3 == 0 ? 23.0 : i % 3 == 1
                ? Math.Sin(n / 11.0) : random.NextDouble())).ToList();
            columns.Add(new(measurement, $"host=s{i:000}", field, FieldKind.Float, ts[0], ts[^1], ts, values));
        }
        SegmentWriter.WriteColumns(path, columns);
        return path;
    }

    private static List<SegmentColumn> Read(string path, int workers, CancellationToken token = default) =>
        SegmentReader.EnumerateProjectedColumns(path, new HashSet<string>(StringComparer.Ordinal) { "value" },
            "cpu", 100_000, 250_000, null, workers, 1024 * 1024, token).ToList();

    private static void Same(List<SegmentColumn> expected, List<SegmentColumn> actual)
    {
        Assert.NotEmpty(expected);
        Assert.Equal(expected.Count, actual.Count);
        for (var i = 0; i < expected.Count; i++)
        {
            var a = expected[i];
            var b = actual[i];
            Assert.Equal((a.Measurement, a.TagsCanonical, a.Field, a.MinTime, a.MaxTime),
                (b.Measurement, b.TagsCanonical, b.Field, b.MinTime, b.MaxTime));
            Assert.Equal(a.Timestamps, b.Timestamps);
            Assert.Equal(a.Values.Select(v => BitConverter.DoubleToInt64Bits(v.Float)),
                b.Values.Select(v => BitConverter.DoubleToInt64Bits(v.Float)));
        }
    }

    [Fact]
    public async Task ProjectedRead_ParallelMatchesSerialAndConcurrentQueries()
    {
        var source = Create();
        var expected = Read(source, 1);
        var paths = Enumerable.Range(0, 4).Select(i =>
        {
            var p = Path.Combine(_root, $"l2-copy{i}.seg");
            File.Copy(source, p);
            return p;
        }).ToArray();
        // Independent cold file identities prevent the serial pass from
        // warming the candidate block cache. One parallel lease at a time.
        var results = await Task.WhenAll(paths.Select(p => Task.Run(() => Read(p, 4))));
        foreach (var actual in results) Same(expected, actual);
        Same(expected, Read(paths[0], 4)); // warm cache, same order
    }

    [Fact]
    public async Task ProjectedRead_ConcurrentColdMissesAndTimestampOnlyShareExactBlocks()
    {
        var source = Create();
        var copy = Path.Combine(_root, "l2-shared.seg");
        File.Copy(source, copy);
        var expected = Read(source, 1);
        var sameBlockQueries = Enumerable.Range(0, 4).Select(_ => Task.Run(() => Read(copy, 4))).ToArray();
        var timestamps = Task.Run(() => SegmentReader.ReadSegmentTimestampsOnly(copy,
            new HashSet<string> { "value" }, "cpu", 100_000, 250_000, null));
        var results = await Task.WhenAll(sameBlockQueries);
        foreach (var actual in results) Same(expected, actual);
        var timestampColumns = await timestamps;
        Assert.Equal(expected.Count, timestampColumns.Count);
        for (var i = 0; i < expected.Count; i++)
            Assert.Equal(expected[i].Timestamps.Where(t => t >= 100_000 && t <= 250_000),
                timestampColumns[i].Timestamps);
    }

    [Fact]
    public void ProjectedRead_CancelAndDisposeAllowNextRead()
    {
        var source = Create();
        using var cts = new CancellationTokenSource();
        using (var iterator = SegmentReader.EnumerateProjectedColumns(source,
                   new HashSet<string> { "value" }, "cpu", 100_000, 250_000, null, 4,
                   1024 * 1024, cts.Token).GetEnumerator())
        {
            Assert.True(iterator.MoveNext());
            cts.Cancel();
            Assert.ThrowsAny<OperationCanceledException>(() => iterator.MoveNext());
        }
        Same(Read(source, 1), Read(source, 4));
    }

    [Fact]
    public void ProjectedRead_InvalidCrcNeverReturnsPartialData()
    {
        var source = Create();
        using (var file = File.Open(source, FileMode.Open, FileAccess.ReadWrite))
        {
            file.Position = file.Length - 1;
            var value = file.ReadByte();
            file.Position--;
            file.WriteByte((byte)(value ^ 1));
        }
        Assert.Throws<InvalidDataException>(() => Read(source, 4));
        Assert.True(SegmentReader.IsQuarantined(source));
    }
}
