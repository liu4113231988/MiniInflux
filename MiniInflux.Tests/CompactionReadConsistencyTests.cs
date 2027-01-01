using MiniInflux.Net10.Model;
using MiniInflux.Net10.Query;
using MiniInflux.Net10.Storage;

namespace MiniInflux.Tests;

public sealed class CompactionReadConsistencyTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Compaction_ActiveStreamingReader_PreservesInputsAndCount(bool warmMetadata)
    {
        var root = Path.Combine(Path.GetTempPath(), "miniinflux-reader-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var engine = new TsdbEngine(root, flushThreshold: 10, walFsync: false,
                flushIntervalMs: 0, compactionIntervalMs: 0, rpCheckIntervalMs: 0);
            for (var batch = 0; batch < 6; batch++)
            {
                await engine.WriteAsync("db", "autogen", Enumerable.Range(batch * 10, 10).Select(i => new Point
                {
                    Measurement = "cpu", Tags = new() { ["host"] = "a" },
                    Fields = new() { ["value"] = FieldValue.FromInteger(i) }, TimestampNs = i + 1
                }).ToList());
            }
            var query = new QueryExecutor();
            if (warmMetadata) AssertCount(query, engine);
            var inputs = Directory.GetFiles(root, "*.seg", SearchOption.AllDirectories);
            Assert.Equal(6, inputs.Length);
            using var reader = engine.EnumeratePoints("db", "autogen", "cpu", null, null).GetEnumerator();
            Assert.True(reader.MoveNext());
            var compaction = Task.Run(engine.CompactNow);
            try
            {
                // Output exists before publication: encoding proceeds while the reader is paused.
                Assert.True(SpinWait.SpinUntil(() => Directory.GetFiles(root, "l1-*.seg", SearchOption.AllDirectories).Length > 0,
                    TimeSpan.FromSeconds(10)));
                await Task.WhenAny(compaction, Task.Delay(100));
                Assert.False(compaction.IsCompleted);
                Assert.All(inputs, path => Assert.True(File.Exists(path)));
                AssertCount(query, engine); // Nested reads must not deadlock a waiting publisher.
                var values = new List<long> { reader.Current.Fields["value"].Integer };
                while (reader.MoveNext()) values.Add(reader.Current.Fields["value"].Integer);
                Assert.Equal(Enumerable.Range(0, 60).Select(i => (long)i), values);
            }
            finally
            {
                reader.Dispose();
                await compaction.WaitAsync(TimeSpan.FromSeconds(10));
            }
            Assert.True(await compaction.WaitAsync(TimeSpan.FromSeconds(10)) > 0);
            AssertCount(query, engine);
            Assert.Equal(60, engine.ReadAllPoints("db", "autogen", "cpu", null, null).Count);
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    [Fact]
    public async Task SegmentRead_DisposedOnAnotherThread_IsIdempotentAndHonorsCancellation()
    {
        var root = Path.Combine(Path.GetTempPath(), "miniinflux-lease-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var engine = new TsdbEngine(root, flushIntervalMs: 0, compactionIntervalMs: 0, rpCheckIntervalMs: 0);
            var read = engine.AcquireSegmentRead();
            await Task.Run(read.Dispose);
            read.Dispose();
            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            Assert.Throws<OperationCanceledException>(() => engine.AcquireSegmentRead(canceled.Token));
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    [Fact]
    public async Task PublisherAdmission_QueuesNewIndependentReadsButAllowsNestedReads()
    {
        var gate = new SegmentPublicationGate();
        using var outer = gate.Read(fairAdmission: true);
        var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowRelease = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var publisher = Task.Run(async () =>
        {
            using var lease = gate.Publish(TimeSpan.FromSeconds(5));
            published.SetResult();
            await allowRelease.Task.WaitAsync(TimeSpan.FromSeconds(5));
        });
        Task? independent = null;
        try
        {
            Assert.True(SpinWait.SpinUntil(() => gate.WaitingPublishers == 1, TimeSpan.FromSeconds(2)));
            using (gate.Read()) { } // nested operation under the existing read lease
            using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            Assert.Throws<OperationCanceledException>(() => gate.Read(cts.Token, fairAdmission: true));
            independent = Task.Run(() => { using var lease = gate.Read(fairAdmission: true); });
            outer.Dispose();
            await published.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(independent.IsCompleted);
        }
        finally
        {
            outer.Dispose();
            allowRelease.TrySetResult();
            await publisher.WaitAsync(TimeSpan.FromSeconds(6));
        }
        await independent!.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task PublisherTimeout_ReopensIndependentReadAdmission()
    {
        var gate = new SegmentPublicationGate();
        using var outer = gate.Read(fairAdmission: true);
        var writer = Task.Run(() => Assert.Throws<TimeoutException>(() => gate.Publish(TimeSpan.FromMilliseconds(150))));
        await writer.WaitAsync(TimeSpan.FromSeconds(3));
        Assert.Equal(0, gate.WaitingPublishers);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(1));
        using var next = gate.Read(cts.Token, fairAdmission: true);
    }

    [Fact]
    public async Task ServerQueryExecutor_WaitingPublisherDrainsStreamingAndBufferedRequests()
    {
        var root = Path.Combine(Path.GetTempPath(), "miniinflux-fair-reader-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var engine = new TsdbEngine(root, flushThreshold: 10, walFsync: false,
                flushIntervalMs: 0, compactionIntervalMs: 0, rpCheckIntervalMs: 0);
            for (var batch = 0; batch < 6; batch++)
                await engine.WriteAsync("db", "autogen", Enumerable.Range(batch * 10, 10).Select(i => new Point
                {
                    Measurement = "cpu", Tags = new() { ["host"] = "a" },
                    Fields = new() { ["value"] = FieldValue.FromInteger(i) }, TimestampNs = i + 1
                }).ToList());
            var query = new QueryExecutor(maxQueryDurationMs: 10000, fairSegmentAdmission: true);
            var chunked = query.ExecuteChunkedWithReport(engine, "db", "SELECT value FROM cpu", 5);
            using var read = chunked.Responses.GetEnumerator();
            Assert.True(read.MoveNext());
            var compaction = Task.Run(engine.CompactNow);
            Task? next = null;
            try
            {
                Assert.True(SpinWait.SpinUntil(() => Directory.GetFiles(root, "l1-*.seg", SearchOption.AllDirectories).Length > 0,
                    TimeSpan.FromSeconds(5)));
                next = Task.Run(() => AssertCount(query, engine));
                // Complete the admitted reader; it may keep taking internal nested leases.
                while (read.MoveNext()) Assert.Null(read.Current.Results[0].Error);
                Assert.Null(chunked.Report.Error);
            }
            finally { read.Dispose(); }
            Assert.True(await compaction.WaitAsync(TimeSpan.FromSeconds(10)) > 0);
            await next!.WaitAsync(TimeSpan.FromSeconds(10));
            AssertCount(query, engine);
            // Buffered raw path can itself enter the stream helper: it must not
            // independently re-admit while retaining its outer query lease.
            await engine.WriteAsync("bufferdb", "autogen", Enumerable.Range(0, 3).Select(i => new Point
            {
                Measurement = "cpu", Tags = new() { ["host"] = "a" },
                Fields = new() { ["value"] = FieldValue.FromInteger(i) }, TimestampNs = i + 1
            }).ToList());
            var raw = query.ExecuteWithReport(engine, "bufferdb", "SELECT value FROM cpu");
            Assert.True(raw.Report.UsedStreamingRawSelect);
            Assert.Null(raw.Report.Error);
            Assert.Equal(3, raw.Report.RowsReturned);
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    [Fact]
    public async Task ConfiguredServerQueryLimit_QueuesFastReadsAndReleasesAfterCancellation()
    {
        var root = Path.Combine(Path.GetTempPath(), "miniinflux-request-gate-" + Guid.NewGuid().ToString("N"));
        try
        {
            using var engine = new TsdbEngine(root, flushThreshold: 100000,
                flushIntervalMs: 0, compactionIntervalMs: 0, rpCheckIntervalMs: 0);
            await engine.WriteAsync("db", "autogen", Enumerable.Range(1, 20).Select(i => new Point
            {
                Measurement = "cpu", Tags = new() { ["host"] = "a" },
                Fields = new() { ["value"] = FieldValue.FromInteger(i) }, TimestampNs = i
            }).ToList());
            var query = new QueryExecutor(maxQueryDurationMs: 10000, fairSegmentAdmission: true, maxConcurrentQueries: 1);
            var chunked = query.ExecuteChunkedWithReport(engine, "db", "SELECT value FROM cpu", 2);
            using var read = chunked.Responses.GetEnumerator();
            Assert.True(read.MoveNext());
            using var cancellation = new CancellationTokenSource(TimeSpan.FromMilliseconds(100));
            var queued = await Task.Run(() => query.ExecuteWithReport(engine, "db",
                "SELECT count(value) FROM cpu", cancellation.Token));
            Assert.True(queued.Report.Canceled);
            read.Dispose();
            var after = query.ExecuteWithReport(engine, "db", "SELECT count(value) FROM cpu");
            Assert.Null(after.Report.Error);
            Assert.Equal(20L, Convert.ToInt64(Assert.Single(Assert.Single(after.Response.Results[0].Series!).Values)[1]));
        }
        finally { if (Directory.Exists(root)) Directory.Delete(root, true); }
    }

    private static void AssertCount(QueryExecutor query, TsdbEngine engine)
    {
        var result = query.ExecuteWithReport(engine, "db", "SELECT count(value) FROM cpu");
        Assert.Null(result.Report.Error);
        Assert.Equal(60L, Convert.ToInt64(result.Response.Results[0].Series![0].Values[0][1]));
    }
}
