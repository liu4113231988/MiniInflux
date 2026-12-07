using System.Net;
using System.Text;
using System.Text.Json;

namespace MiniInflux.Tests;

public sealed class HttpAdminJsonTests : IClassFixture<MiniInfluxAppFactory>
{
    private readonly MiniInfluxAppFactory _factory;

    public HttpAdminJsonTests(MiniInfluxAppFactory factory) => _factory = factory;

    [Theory]
    [InlineData("/admin/api/backup")]
    [InlineData("/admin/api/restore")]
    [InlineData("/admin/api/tokens")]
    public async Task AdminJsonEndpoint_MalformedBody_ReturnsBadRequest(string endpoint)
    {
        using var client = _factory.CreateClient();
        using var content = new StringContent("{", Encoding.UTF8, "application/json");

        using var response = await client.PostAsync(endpoint, content);

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        Assert.Contains("malformed JSON body", await response.Content.ReadAsStringAsync());
    }

    [Fact]
    public async Task AdminQuery_CatalogPages_AreScopedToTheSelectedDatabase()
    {
        using var client = _factory.CreateClient();
        using var first = new StringContent(
            "alpha,host=a value=1i 1\nalpha,host=b value=1i 1\nzeta,host=c value=1i 1", Encoding.UTF8, "text/plain");
        using var second = new StringContent("other,host=a value=1i 1", Encoding.UTF8, "text/plain");
        using var writeFirst = await client.PostAsync("/write?db=catalog_a&precision=ns", first);
        using var writeSecond = await client.PostAsync("/write?db=catalog_b&precision=ns", second);
        Assert.Equal(HttpStatusCode.NoContent, writeFirst.StatusCode);
        Assert.Equal(HttpStatusCode.NoContent, writeSecond.StatusCode);

        async Task<string[]> Query(string db, string statement)
        {
            using var form = new FormUrlEncodedContent(new Dictionary<string, string> { ["db"] = db, ["q"] = statement });
            using var response = await client.PostAsync("/admin/api/query", form);
            response.EnsureSuccessStatusCode();
            using var payload = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            var result = payload.RootElement.GetProperty("results")[0];
            Assert.False(result.TryGetProperty("error", out _), result.GetRawText());
            return result.GetProperty("series")[0].GetProperty("values").EnumerateArray()
                .Select(row => row[0].GetString() ?? throw new InvalidDataException("Missing catalog entry")).ToArray();
        }

        Assert.Equal(["alpha"], await Query("catalog_a", "SHOW MEASUREMENTS LIMIT 1 OFFSET 0"));
        Assert.Equal(["zeta"], await Query("catalog_a", "SHOW MEASUREMENTS LIMIT 1 OFFSET 1"));
        Assert.Equal(["alpha,host=a", "alpha,host=b"], await Query("catalog_a", "SHOW SERIES LIMIT 2 OFFSET 0"));
        Assert.Equal(["zeta,host=c"], await Query("catalog_a", "SHOW SERIES LIMIT 2 OFFSET 2"));
        Assert.Equal(["other,host=a"], await Query("catalog_b", "SHOW SERIES LIMIT 2 OFFSET 0"));

        async Task<(string[] Keys, bool HasNext)> SeriesPage(string parameters)
        {
            using var response = await client.GetAsync("/admin/api/series?" + parameters);
            response.EnsureSuccessStatusCode();
            using var payload = JsonDocument.Parse(await response.Content.ReadAsStringAsync());
            var root = payload.RootElement;
            return (root.GetProperty("keys").EnumerateArray().Select(key => key.GetString()!).ToArray(),
                root.GetProperty("hasNext").GetBoolean());
        }

        var page = await SeriesPage("db=catalog_a&measurement=alpha&limit=1");
        Assert.Equal(["alpha,host=a"], page.Keys);
        Assert.True(page.HasNext);
        var filtered = await SeriesPage("db=catalog_a&measurement=alpha&tagKey=host&tagValue=b");
        Assert.Equal(["alpha,host=b"], filtered.Keys);
        Assert.False(filtered.HasNext);
        Assert.Empty((await SeriesPage("db=catalog_b&measurement=alpha")).Keys);

        using var newSeries = new StringContent("alpha,host=0 value=1i 1", Encoding.UTF8, "text/plain");
        using var write = await client.PostAsync("/write?db=catalog_a&precision=ns", newSeries);
        Assert.Equal(HttpStatusCode.NoContent, write.StatusCode);
        Assert.Equal(["alpha,host=0"], (await SeriesPage("db=catalog_a&measurement=alpha&limit=1")).Keys);
    }
}
