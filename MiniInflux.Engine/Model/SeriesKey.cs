using System.Buffers.Text;
using System.Text;

namespace MiniInflux.Net10.Model;

public readonly record struct SeriesKey(string Measurement, string TagsCanonical)
{
    private const string EncodedPrefix = "!1:";

    public static SeriesKey From(Point p) => new(p.Measurement,
        p.Tags.Count == 0 ? "" : p.TagsCanonical ?? EncodeTags(p.Tags));

    public static string EncodeTags(IReadOnlyDictionary<string, string> tags)
    {
        if (tags.Count == 0) return "";
        var sb = new StringBuilder(tags.Count * 16);
        string? previous = null;
        var sorted = true;
        foreach (var (key, value) in tags)
        {
            if (key.AsSpan().IndexOfAny(',', '=') >= 0 || value.Contains(','))
                return EncodeDelimitedTags(tags);
            if (previous != null)
            {
                if (string.CompareOrdinal(previous, key) > 0) sorted = false;
                sb.Append(',');
            }
            sb.Append(key).Append('=').Append(value);
            previous = key;
        }

        // Preserve the legacy on-disk spelling for unambiguous tags.
        if (!sorted)
        {
            sb.Clear();
            foreach (var (key, value) in tags.OrderBy(x => x.Key, StringComparer.Ordinal))
            {
                if (sb.Length > 0) sb.Append(',');
                sb.Append(key).Append('=').Append(value);
            }
        }
        return sb.ToString();
    }

    private static string EncodeDelimitedTags(IReadOnlyDictionary<string, string> tags)
    {
        // Base64Url is unpadded and has neither '=' nor '.'. Every nonempty legacy key
        // contains '=', so even user tags starting with "!1:" cannot collide.
        var sb = new StringBuilder(EncodedPrefix);
        foreach (var (key, value) in tags.OrderBy(x => x.Key, StringComparer.Ordinal))
        {
            if (sb.Length > EncodedPrefix.Length) sb.Append('.');
            sb.Append(Base64Url.EncodeToString(Encoding.UTF8.GetBytes(key))).Append('.')
              .Append(Base64Url.EncodeToString(Encoding.UTF8.GetBytes(value)));
        }
        return sb.ToString();
    }

    private static bool IsEncoded(string s) =>
        s.StartsWith(EncodedPrefix, StringComparison.Ordinal) && !s.Contains('=');

    public static Dictionary<string, string> DecodeTags(string s)
    {
        var tags = new Dictionary<string, string>(StringComparer.Ordinal);
        if (IsEncoded(s))
        {
            var parts = s[EncodedPrefix.Length..].Split('.');
            if (parts.Length % 2 != 0) throw new FormatException("invalid encoded series tags");
            for (int i = 0; i < parts.Length; i += 2)
                tags.Add(Encoding.UTF8.GetString(Base64Url.DecodeFromChars(parts[i])),
                    Encoding.UTF8.GetString(Base64Url.DecodeFromChars(parts[i + 1])));
        }
        else if (s.Length > 0)
        {
            foreach (var part in s.Split(','))
            {
                var eq = part.IndexOf('=');
                if (eq > 0) tags[part[..eq]] = part[(eq + 1)..];
            }
        }
        return tags;
    }

    public static string DisplayTags(string s) => IsEncoded(s)
        ? string.Join(",", DecodeTags(s).Select(kv => $"{EscapeTag(kv.Key)}={EscapeTag(kv.Value)}"))
        : s;

    public string DisplayKey()
    {
        var tags = DisplayTags(TagsCanonical);
        return string.IsNullOrWhiteSpace(tags) ? Measurement : $"{Measurement},{tags}";
    }

    private static string EscapeTag(string tag) =>
        tag.Replace("\\", "\\\\").Replace(",", "\\,").Replace("=", "\\=").Replace(" ", "\\ ");
}
