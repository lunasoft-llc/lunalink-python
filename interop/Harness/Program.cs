// Minimal LunaLink master used by the interoperability tests of the Python and Go nodes.
//
// Usage: LunaLinkHarness --port 7788 --data-dir <dir> [--token secret] [--log <file>]
//
// Every data point received is printed to stdout (and appended to --log) as one line:
//   DP <tagId> <dataType> <quality> <timestampMs> <value>
// Lifecycle lines: HELLO <nodeId> <nodeName>, HEARTBEAT <nodeId>, GAP <nodeId> <expected> <received>.
using System.Globalization;
using LunaLink;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

string Arg(string name, string fallback)
{
    var i = Array.IndexOf(args, name);
    return i >= 0 && i + 1 < args.Length ? args[i + 1] : fallback;
}

var port = int.Parse(Arg("--port", "7788"), CultureInfo.InvariantCulture);
var dataDir = Arg("--data-dir", Path.Combine(Path.GetTempPath(), "lunalink-harness"));
var token = Arg("--token", "");
var logFile = Arg("--log", "");

Directory.CreateDirectory(dataDir);
Environment.SetEnvironmentVariable("SCADA_DATA_DIR", dataDir);

var builder = Host.CreateApplicationBuilder();
builder.Logging.ClearProviders();
builder.Logging.SetMinimumLevel(LogLevel.Warning);
builder.Services.Configure<LunaLinkOptions>(o =>
{
    o.Port = port;
    o.AuthToken = string.IsNullOrEmpty(token) ? null : token;
});
builder.Services.AddSingleton(new Sink(logFile));
builder.Services.AddSingleton<ILunaLinkServerCallback, Callback>();
builder.Services.AddSingleton<LunaLinkNodeTracker>();
builder.Services.AddHostedService<LunaLinkServer>();

var host = builder.Build();
Console.WriteLine($"READY {port}");
Console.Out.Flush();
await host.RunAsync();

sealed class Sink(string path)
{
    private readonly object _gate = new();
    public void Line(string s)
    {
        lock (_gate)
        {
            Console.WriteLine(s);
            Console.Out.Flush();
            if (path.Length > 0) File.AppendAllText(path, s + "\n");
        }
    }
}

sealed class Callback(Sink sink) : ILunaLinkServerCallback
{
    public Task OnNodeHelloAsync(string nodeId, string nodeName, string remoteEndpoint, CancellationToken ct)
    {
        sink.Line($"HELLO {nodeId} {nodeName}");
        return Task.CompletedTask;
    }

    public Task ProcessDataPointAsync(Guid tagId, string? tagName, object? value, LunaLinkQuality quality,
        DateTimeOffset timestamp, LunaLinkDataType dataType)
    {
        var v = value switch
        {
            null => "null",
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? "",
        };
        sink.Line($"DP {tagId} {dataType} {(int)quality} {timestamp.ToUnixTimeMilliseconds()} {v}");
        return Task.CompletedTask;
    }

    public Task<List<LunaLinkTagSnapshot>> GetSnapshotAsync(IEnumerable<Guid>? tagIds, CancellationToken ct) =>
        Task.FromResult(new List<LunaLinkTagSnapshot>());

    public Task OnNodeHeartbeatAsync(string nodeId, HeartbeatMessage heartbeat, CancellationToken ct)
    {
        sink.Line($"HEARTBEAT {nodeId}");
        return Task.CompletedTask;
    }

    public Task OnSequenceGapAsync(string nodeId, long expectedSequence, long receivedSequence, CancellationToken ct)
    {
        sink.Line($"GAP {nodeId} {expectedSequence} {receivedSequence}");
        return Task.CompletedTask;
    }
}
