using System.Diagnostics;
using System.Globalization;
using System.Text;
using MiniInflux.Net10.Model;
using MiniInflux.Net10.Protocol;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;

const long BaseTime = 1_760_000_000_000_000_000L;
const int GroupCount = 64;
const int SeriesCount = 32;
const int BatchSize = SeriesCount * GroupCount;
const int Batches = 40;
const int Rounds = 7;
const int ReadsPerRound = 20;

static double Percentile(IEnumerable<double> samples, double p)
{
    var sorted = samples.Order().ToArray();
    return sorted[(int)Math.Ceiling(sorted.Length * p) - 1];
}

static List<Point> MakeBatch(int batch)
{
    var line = new StringBuilder(BatchSize * 70);
    for (var group = 0; group < GroupCount; group++)
    {
        long ts = BaseTime + (batch * GroupCount + group) * 1_000_000L;
        for (var series = 0; series < SeriesCount; series++)
            line.Append("m,host=h").Append(series.ToString("D2")).Append(",site=a v=").Append(group)
                .Append("i,quality=1i ").Append(ts).Append('\n');
    }
    return LineProtocolParser.ParseMany(Encoding.UTF8.GetBytes(line.ToString()), new TimestampPrecision(1));
}

static int Read(TsdbEngine engine, QueryExecutor executor)
{
    var outcome = executor.ExecuteChunkedWithReport(engine, "db", "SELECT v FROM m LIMIT 4096", 2048);
    var rows = 0;
    foreach (var response in outcome.Responses)
        foreach (var result in response.Results)
        {
            if (result.Error != null) throw new Exception(result.Error);
            foreach (var series in result.Series ?? []) rows += series.Values.Count;
        }
    if (rows != 4096) throw new Exception($"Incorrect row count: {rows}");
    return rows;
}

CultureInfo.CurrentCulture = CultureInfo.InvariantCulture;
var input = Enumerable.Range(0, Batches + 8).Select(MakeBatch).ToArray();
Console.WriteLine("round points_per_sec write_p50_ms write_p95_ms write_bytes_per_point read_p50_ms read_p95_ms read_bytes_per_query");
for (int round = -1; round < Rounds; round++)
{
    string root = Path.Combine(Path.GetTempPath(), "mini-perf-" + Guid.NewGuid().ToString("N"));
    try
    {
        using var engine = new TsdbEngine(root, flushThreshold: 250000, walFsync: false, flushIntervalMs: 0,
            compactionIntervalMs: 0, rpCheckIntervalMs: 0);
        for (int j = 0; j < 8; j++)
            engine.WriteInternalAsync("db", "autogen", input[j]).GetAwaiter().GetResult();
        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        var timings = new double[Batches];
        long allocWrite = GC.GetAllocatedBytesForCurrentThread();
        for (int j = 0; j < Batches; j++)
        {
            var start = Stopwatch.GetTimestamp();
            engine.WriteInternalAsync("db", "autogen", input[j + 8]).GetAwaiter().GetResult();
            timings[j] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        }
        allocWrite = GC.GetAllocatedBytesForCurrentThread() - allocWrite;

        var query = new QueryExecutor();
        for (int j = 0; j < 4; j++) Read(engine, query);
        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        var reads = new double[ReadsPerRound];
        long allocRead = GC.GetAllocatedBytesForCurrentThread();
        for (int j = 0; j < reads.Length; j++)
        {
            var start = Stopwatch.GetTimestamp();
            Read(engine, query);
            reads[j] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        }
        allocRead = GC.GetAllocatedBytesForCurrentThread() - allocRead;
        if (round >= 0)
            Console.WriteLine($"{round} {Batches * BatchSize * 1000 / timings.Sum():F0} {Percentile(timings,.50):F3} {Percentile(timings,.95):F3} {(double)allocWrite / (Batches * BatchSize):F2} {Percentile(reads,.50):F3} {Percentile(reads,.95):F3} {allocRead / reads.Length}");
    }
    finally { Directory.Delete(root, recursive: true); }
}
