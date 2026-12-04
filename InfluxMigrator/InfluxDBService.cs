using Newtonsoft.Json.Linq;
using System;
using System.Collections.Generic;
using System.IO.Compression;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

namespace InfluxdbDataSync
{
    public class InfluxDBService : IDisposable
    {
        private readonly HttpClient _httpClient;
        readonly string _url, _db, _username, _password;
        private readonly int _writeBatchSize;


        public InfluxDBService(string host, int port, string db, string user, string password, int writeBatchSize = 10000)
            : this(host, port, db, user, password, writeBatchSize, new HttpClient { Timeout = TimeSpan.FromSeconds(60) })
        {
        }

        internal InfluxDBService(string host, int port, string db, string user, string password, int writeBatchSize, HttpClient client)
        {
            _httpClient = client;
            _db = db;
            _url = $"http://{host}:{port}";
            _username = user;
            _password = password;
            _writeBatchSize = Math.Max(1, writeBatchSize);
        }

        /// <summary>
        /// [导出] 从 InfluxDB 1.7 获取数据，转为 LineProtocol 格式并 GZip 压缩存储
        /// </summary>
        public async Task ExportToCompressedFileAsync(string measurement, string point, DateTime startTime, DateTime endTime, string outputFilePath, Action<string> logDelegate)
        {
            var fieldTypes = await ReadFieldTypesAsync(measurement).ConfigureAwait(false);
            var tempPath = outputFilePath + "." + Guid.NewGuid().ToString("N") + ".tmp";
            try
            {
                using (var fs = new FileStream(tempPath, FileMode.CreateNew))
                using (var gzip = new GZipStream(fs, CompressionLevel.SmallestSize))
                using (var writer = new StreamWriter(gzip, new UTF8Encoding(false)))
                {
                    await writer.WriteLineAsync(MigrationLineProtocol.NanosecondArchive).ConfigureAwait(false);
                    for (var current = startTime; current < endTime;)
                    {
                        var next = endTime - current > TimeSpan.FromHours(6) ? current.AddHours(6) : endTime;
                        logDelegate($"正在查询 {current:MM-dd HH:mm} -> {next:MM-dd HH:mm}...");
                        var filter = $"time >= '{ToInfluxTime(current)}' AND time < '{ToInfluxTime(next)}'";
                        var query = $"SELECT * FROM \"{EscapeInfluxIdentifier(measurement)}\" WHERE \"tag\"='{EscapeInfluxString(point)}' AND {filter} GROUP BY *";
                        var results = await ReadQueryAsync(query).ConfigureAwait(false);
                        await writer.WriteAsync(MigrationLineProtocol.ConvertPoints(measurement, results, fieldTypes)).ConfigureAwait(false);
                        current = next;
                    }
                }
                File.Move(tempPath, outputFilePath, overwrite: true);
            }
            finally
            {
                if (File.Exists(tempPath)) File.Delete(tempPath);
            }
            logDelegate("导出完成。");
        }

        /// <summary>
        /// [导入] 读取压缩文件并批量写入目标 InfluxDB 1.7
        /// </summary>
        public async Task ImportFromCompressedFileAsync(string inputFilePath, Action<string> logDelegate)
        {

            logDelegate("开始读取文件并写入...");
            using var fs = new FileStream(inputFilePath, FileMode.Open);
            using var gzip = new GZipStream(fs, CompressionMode.Decompress);
            using var reader = new StreamReader(gzip, Encoding.UTF8);

            string? line;
            var precision = "ms"; // Unmarked archives created by older versions used milliseconds.
            var firstLine = true;
            long count = 0;
            var pointData = new StringBuilder();
            while ((line = await reader.ReadLineAsync()) != null)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;
                if (firstLine && line.StartsWith(MigrationLineProtocol.ArchiveMarker, StringComparison.Ordinal))
                {
                    if (line != MigrationLineProtocol.NanosecondArchive)
                        throw new InvalidDataException("不支持的迁移文件时间精度");
                    precision = "n";
                    firstLine = false;
                    continue;
                }
                firstLine = false;
                if (line.StartsWith('#')) continue;
                pointData.Append(line + "\n");
                count++;
                if (count % _writeBatchSize == 0)
                {
                    logDelegate($"已读取并排队 {count} 条数据...");
                    await WritePointsAsync(pointData.ToString(), precision: precision);
                    pointData.Clear();
                }
            }
            if (pointData.Length > 0)
            {
                await WritePointsAsync(pointData.ToString(), precision: precision);
                pointData.Clear();
            }
            logDelegate($"导入成功！共处理 {count} 条数据。");
        }

        public async Task WritePointsAsync(string measurement, List<TagData> points)
        {
            var content = new StringBuilder();
            foreach (var point in points)
            {
                // 简单构建line protocol格式的数据
                content.Append($"{measurement},tag={point.TagId} value={point.Value} {point.Timestamp}\n");
            }

            await WritePointsAsync(content.ToString());
        }

        public async Task WritePointsAsync(string content, CancellationToken cancellationToken = default, bool nanoseconds = false) =>
            await WritePointsAsync(content, nanoseconds ? "n" : "ms", cancellationToken);

        private async Task WritePointsAsync(string content, string precision, CancellationToken cancellationToken = default)
        {
            using var reader = new StringReader(content);
            var batch = new StringBuilder();
            int count = 0;
            while (await reader.ReadLineAsync(cancellationToken) is { } line)
            {
                if (string.IsNullOrWhiteSpace(line)) continue;
                batch.AppendLine(line);
                if (++count < _writeBatchSize) continue;
                await PostLineProtocolAsync(batch.ToString(), precision, cancellationToken);
                batch.Clear();
                count = 0;
            }

            if (batch.Length > 0)
                await PostLineProtocolAsync(batch.ToString(), precision, cancellationToken);
        }

        private async Task PostLineProtocolAsync(string content, string precision, CancellationToken cancellationToken)
        {
            string? error = null;
            for (int attempt = 0; attempt < 3; attempt++)
            {
                try
                {
                    using var request = new HttpRequestMessage(HttpMethod.Post, $"{_url}/write?db={Uri.EscapeDataString(_db)}&precision={precision}")
                    {
                        Content = new StringContent(content, Encoding.UTF8)
                    };
                    AddAuthHeader(request, _username, _password);
                    using var response = await _httpClient.SendAsync(request, cancellationToken).ConfigureAwait(false);
                    if (response.IsSuccessStatusCode) return;
                    error = $"{response.StatusCode}: {await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false)}";
                    if ((int)response.StatusCode < 500) break;
                }
                catch (HttpRequestException ex)
                {
                    error = ex.Message;
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    error = $"写入请求超过 {_httpClient.Timeout.TotalSeconds:g} 秒；服务端可能已完成写入，将安全重试";
                }

                if (attempt < 2)
                    await Task.Delay(TimeSpan.FromSeconds(attempt + 1), cancellationToken).ConfigureAwait(false);
            }

            throw new InvalidOperationException($"写入 MiniInflux 失败（已重试 3 次）: {error}");
        }

        /// <summary>
        /// 测试InfluxDB连接（Ping）
        /// </summary>
        public async Task<bool> TestInfluxConnection(Action<string> log, CancellationToken cancellationToken = default)
        {
            try
            {
                string pingUrl = _url + "/ping";
                using var request = new HttpRequestMessage(HttpMethod.Get, pingUrl);
                AddAuthHeader(request, _username, _password);

                using var response = await _httpClient.SendAsync(request, cancellationToken).ConfigureAwait(false);
                if (response.IsSuccessStatusCode)
                {
                    return true;
                }
                else
                {
                    string error = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                    log($"连接失败: {response.StatusCode} - {error}");
                    return false;
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                log($"连接测试异常: {ex.Message}");
                return false;
            }
        }

        public async Task<List<string>> GetTagValuesAsync(string measurement, string tagKey = "tag", int pageSize = 1000, CancellationToken cancellationToken = default)
        {
            var tagValues = new HashSet<string>(StringComparer.Ordinal);
            for (var offset = 0; ; offset += pageSize)
            {
                var query = $"SHOW TAG VALUES FROM \"{EscapeInfluxIdentifier(measurement)}\" WITH KEY = \"{EscapeInfluxIdentifier(tagKey)}\" LIMIT {pageSize} OFFSET {offset}";
                var url = $"{_url.TrimEnd('/')}/query?db={Uri.EscapeDataString(_db)}&q={Uri.EscapeDataString(query)}";
                using var request = new HttpRequestMessage(HttpMethod.Get, url);
                AddAuthHeader(request, _username, _password);
                using var response = await _httpClient.SendAsync(request, cancellationToken).ConfigureAwait(false);
                var content = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                if (!response.IsSuccessStatusCode)
                    throw new HttpRequestException($"获取测点失败: {response.StatusCode} - {content}");

                var root = JObject.Parse(content);
                var firstResult = root["results"]?.FirstOrDefault();
                if (firstResult?["error"] != null)
                    throw new InvalidOperationException($"InfluxDB 查询错误: {firstResult["error"]}");

                var pageCount = 0;
                foreach (var series in firstResult?["series"] ?? new JArray())
                {
                    var columns = series["columns"]?.ToObject<List<string>>();
                    var values = series["values"];
                    if (columns == null || values == null) continue;
                    var valueIndex = columns.IndexOf("value");
                    if (valueIndex < 0) continue;
                    foreach (var row in values)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                        var value = row[valueIndex]?.ToString();
                        if (!string.IsNullOrWhiteSpace(value)) tagValues.Add(value);
                        pageCount++;
                    }
                }

                if (pageCount < pageSize) break;
            }

            return tagValues.Order(StringComparer.Ordinal).ToList();
        }

        /// <summary>
        /// 从远程InfluxDB查询数据（通过API）
        /// </summary>
        public async Task<string> QueryRemoteData(string sourceMeasurement, string targetMeasurement, string? tag, DateTime start, DateTime end, Action<string> logDelegate, int sampleIntervalSeconds, CancellationToken cancellationToken = default)
        {
            try
            {
                var fieldTypes = await ReadFieldTypesAsync(sourceMeasurement, sampleIntervalSeconds > 0 ? "value" : null, cancellationToken)
                    .ConfigureAwait(false);
                var timeFilter = $"time >= '{ToInfluxTime(start)}' AND time < '{ToInfluxTime(end)}'";
                var tagFilter = string.IsNullOrWhiteSpace(tag) ? "" : $" AND \"tag\"='{EscapeInfluxString(tag)}'";
                var measurement = EscapeInfluxIdentifier(sourceMeasurement);
                var query = sampleIntervalSeconds > 0
                    ? $"SELECT LAST(\"value\") AS \"value\" FROM \"{measurement}\" WHERE {timeFilter}{tagFilter} GROUP BY time({sampleIntervalSeconds}s), * fill(none)"
                    : $"SELECT * FROM \"{measurement}\" WHERE {timeFilter}{tagFilter} GROUP BY *";
                logDelegate($"查询: {query}");
                var result = await ReadQueryAsync(query, cancellationToken).ConfigureAwait(false);
                return MigrationLineProtocol.ConvertPoints(targetMeasurement, result, fieldTypes, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                logDelegate($"查询数据异常: {ex.Message}");
                throw;
            }
        }

        private async Task<Dictionary<string, string>> ReadFieldTypesAsync(string measurement, string? onlyField = null,
            CancellationToken cancellationToken = default)
        {
            var results = await ReadQueryAsync($"SHOW FIELD KEYS FROM \"{EscapeInfluxIdentifier(measurement)}\"", cancellationToken)
                .ConfigureAwait(false);
            return MigrationLineProtocol.ReadFieldTypes(results, onlyField);
        }

        private async Task<JArray> ReadQueryAsync(string query, CancellationToken cancellationToken = default)
        {
            var url = $"{_url}/query?db={Uri.EscapeDataString(_db)}&q={Uri.EscapeDataString(query)}&epoch=ns";
            using var request = new HttpRequestMessage(HttpMethod.Get, url);
            AddAuthHeader(request, _username, _password);
            using var response = await _httpClient.SendAsync(request, cancellationToken).ConfigureAwait(false);
            var content = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
            if (!response.IsSuccessStatusCode)
                throw new HttpRequestException($"查询失败: {response.StatusCode} - {content}");
            return MigrationLineProtocol.ReadResults(content);
        }

        private string EscapeInfluxIdentifier(string value) => value.Replace("\\", "\\\\").Replace("\"", "\\\"");

        private string EscapeInfluxString(string value) => value.Replace("\\", "\\\\").Replace("'", "\\'");

        private static string ToInfluxTime(DateTime value) => new DateTimeOffset(value).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffffff'Z'", System.Globalization.CultureInfo.InvariantCulture);

        /// <summary>
        /// 检查并创建本地数据库
        /// </summary>
        public async Task<bool> EnsureLocalDatabaseExists(Action<string> log, CancellationToken cancellationToken = default)
        {
            try
            {
                string url = $"{_url}/query";
                string query = $"CREATE DATABASE \"{EscapeInfluxIdentifier(_db)}\"";
                string requestUrl = $"{url}?q={Uri.EscapeDataString(query)}";

                using var request = new HttpRequestMessage(HttpMethod.Post, requestUrl);
                AddAuthHeader(request, _username, _password);

                using var response = await _httpClient.SendAsync(request, cancellationToken).ConfigureAwait(false);
                if (response.IsSuccessStatusCode)
                {
                    MigrationLineProtocol.ReadResults(await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false));
                    log($"本地数据库 {_db} 检查/创建成功");
                    return true;
                }
                else
                {
                    string error = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                    log($"创建本地数据库失败: {response.StatusCode} - {error}");
                    return false;
                }
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                log($"数据库创建异常: {ex.Message}");
                return false;
            }
        }

        /// <summary>
        /// 添加认证头（如果有用户名密码）
        /// </summary>
        private void AddAuthHeader(HttpRequestMessage request, string username, string password)
        {
            if (!string.IsNullOrWhiteSpace(username) && !string.IsNullOrWhiteSpace(password))
            {
                string auth = Convert.ToBase64String(Encoding.ASCII.GetBytes($"{username}:{password}"));
                request.Headers.Add("Authorization", $"Basic {auth}");
            }
        }

        public void Dispose() => _httpClient.Dispose();

    }
}
