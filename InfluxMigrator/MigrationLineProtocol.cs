using System.Globalization;
using System.Text;
using Newtonsoft.Json;
using Newtonsoft.Json.Linq;

namespace InfluxdbDataSync;

internal static class MigrationLineProtocol
{
    internal const string ArchiveMarker = "# miniinflux-migration ";
    internal const string NanosecondArchive = ArchiveMarker + "precision=ns";

    internal static JArray ReadResults(string json)
    {
        // Newtonsoft otherwise converts ISO-8601-looking string field values into DateTime.
        using var reader = new JsonTextReader(new StringReader(json)) { DateParseHandling = DateParseHandling.None };
        var root = JObject.Load(reader);
        RejectError(root);
        var results = root["results"] as JArray;
        if (results == null || results.Count == 0)
            throw new InvalidDataException("InfluxDB 响应没有查询结果");
        foreach (var result in results)
            RejectError(result);
        return results;
    }

    private static void RejectError(JToken node)
    {
        if (node["error"] is { Type: not JTokenType.Null } error)
            throw new InvalidDataException($"InfluxDB 查询错误: {error}");
        if (node["partial"]?.Value<bool>() == true)
            throw new InvalidDataException("InfluxDB 返回了不完整的查询结果");
    }

    private static IEnumerable<JToken> GetSeries(JArray results)
    {
        foreach (var result in results)
        foreach (var series in result["series"] as JArray ?? new JArray())
        {
            RejectError(series);
            yield return series;
        }
    }

    internal static Dictionary<string, string> ReadFieldTypes(JArray results, string? onlyField = null)
    {
        var types = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var series in GetSeries(results))
        {
            var columns = series["columns"]?.ToObject<List<string>>() ?? throw new InvalidDataException("字段类型响应缺少 columns");
            var keyIndex = columns.IndexOf("fieldKey");
            var typeIndex = columns.IndexOf("fieldType");
            if (keyIndex < 0 || typeIndex < 0)
                throw new InvalidDataException("字段类型响应缺少 fieldKey 或 fieldType");

            foreach (var row in series["values"] ?? new JArray())
            {
                var key = row[keyIndex]?.Value<string>() ?? throw new InvalidDataException("字段名为空");
                if (onlyField != null && key != onlyField) continue;
                var type = row[typeIndex]?.Value<string>();
                if (type is not ("integer" or "float" or "boolean" or "string"))
                    throw new InvalidDataException($"字段 {key} 的类型 {type} 不受目标 MiniInflux 支持");
                if (!types.TryAdd(key, type) && types[key] != type)
                    throw new InvalidDataException($"字段 {key} 在源库有多种类型，不能无损迁移");
            }
        }
        return types;
    }

    internal static string ConvertPoints(string measurement, JArray results, IReadOnlyDictionary<string, string> fieldTypes,
        CancellationToken cancellationToken = default)
    {
        var output = new StringBuilder();
        foreach (var series in GetSeries(results))
        {
            var tags = series["tags"] as JObject;
            var prefix = new StringBuilder(EscapeKey(measurement, measurement: true));
            if (tags != null)
            {
                foreach (var tag in tags.Properties().OrderBy(p => p.Name, StringComparer.Ordinal))
                {
                    if (tag.Value.Type != JTokenType.String)
                        throw new InvalidDataException($"标签 {tag.Name} 不是字符串");
                    prefix.Append(',').Append(EscapeKey(tag.Name)).Append('=').Append(EscapeKey(tag.Value.Value<string>()!));
                }
            }

            var columns = series["columns"]?.ToObject<List<string>>() ?? throw new InvalidDataException("查询响应缺少列名");
            int timeIndex = columns.IndexOf("time");
            if (timeIndex < 0) throw new InvalidDataException("查询响应缺少时间戳列");
            foreach (var row in series["values"] ?? new JArray())
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (row is not JArray cells || cells.Count != columns.Count || cells[timeIndex].Type != JTokenType.Integer)
                    throw new InvalidDataException("查询响应缺少完整行或纳秒时间戳");
                var fields = new StringBuilder();
                for (int i = 0; i < columns.Count; i++)
                {
                    var cell = cells[i];
                    if (i == timeIndex || cell.Type == JTokenType.Null) continue;
                    var key = columns[i];
                    if (!fieldTypes.TryGetValue(key, out var type))
                    {
                        // Some servers repeat grouped tags as columns. Check rather than duplicate them.
                        if (cell.Type == JTokenType.String && JToken.DeepEquals(tags?[key], cell)) continue;
                        throw new InvalidDataException($"无法确定查询列 {key} 的字段类型，已停止迁移以防数据失真");
                    }
                    if (fields.Length > 0) fields.Append(',');
                    fields.Append(EscapeKey(key)).Append('=').Append(FormatField(key, type, cell));
                }
                if (fields.Length > 0)
                    output.Append(prefix).Append(' ').Append(fields).Append(' ')
                        .Append(cells[timeIndex].Value<long>().ToString(CultureInfo.InvariantCulture)).Append('\n');
            }
        }
        return output.ToString();
    }

    private static string FormatField(string key, string type, JToken value) => type switch
    {
        "integer" when value.Type == JTokenType.Integer =>
            value.Value<long>().ToString(CultureInfo.InvariantCulture) + "i",
        "float" when value.Type is JTokenType.Float or JTokenType.Integer =>
            value.Value<double>().ToString("R", CultureInfo.InvariantCulture),
        "boolean" when value.Type == JTokenType.Boolean => value.Value<bool>() ? "true" : "false",
        "string" when value.Type == JTokenType.String => "\"" +
            EnsureSingleLine(value.Value<string>()!).Replace("\\", "\\\\").Replace("\"", "\\\"") + "\"",
        _ => throw new InvalidDataException($"字段 {key} 的返回值与源库声明类型 {type} 不一致")
    };

    private static string EscapeKey(string value, bool measurement = false)
    {
        var escaped = EnsureSingleLine(value).Replace("\\", "\\\\").Replace(",", "\\,").Replace(" ", "\\ ");
        return measurement ? escaped : escaped.Replace("=", "\\=");
    }

    private static string EnsureSingleLine(string value) =>
        value.Contains('\n') || value.Contains('\r')
            ? throw new InvalidDataException("字段或标签包含换行，无法安全编码为单行 Line Protocol")
            : value;
}
