using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Shiny.Actors.Remoting;
using Shiny.Net.HttpServer;
using Shiny.Net.HttpServer.Security;
using static Shiny.Actors.Tests.TestHelpers;

namespace Shiny.Actors.Tests;


public class RemotingHardeningTests
{
    sealed record Served(ActorSystem Local, HttpServer Server, Uri Root, PeerHolder Peers) : IAsyncDisposable
    {
        public RemoteActorSystem Remote(Action<HttpClient>? configure = null)
        {
            var http = new HttpClient { BaseAddress = this.Root };
            configure?.Invoke(http);
            return new RemoteActorSystem(http, null, ownsHttpClient: true);
        }

        public HttpClient Raw() => new() { BaseAddress = this.Root };

        public ValueTask DisposeAsync() => this.Server.DisposeAsync();
    }


    // with authentication: the "let-me-in" key signs in as "phone"; anonymous requests still reach the routes
    static async Task<Served> StartAsync(Action<ActorEndpointOptions> expose, bool authenticate = false)
    {
        var builder = HttpServer.CreateBuilder();
        builder.Configure((HttpServerOptions o) => o.Port = 0);
        var peers = new PeerHolder();
        builder.Services.AddSingleton(new Probe()).AddSingleton(peers).AddShinyActors();
        if (authenticate)
            builder.AddAuthentication().AddApiKey(o =>
            {
                o.HeaderName = "X-Api-Key";
                o.AddKey("let-me-in", "phone");
            });

        var server = builder.Build();
        if (authenticate)
            server.UseAuthentication();
        server.MapActors(expose);
        await server.StartAsync(Ct);

        var root = new Uri(server.ListenUrl!.TrimEnd('/') + "/actors/");
        return new Served(server.Services!.GetRequiredService<ActorSystem>(), server, root, peers);
    }


    static async Task<HttpResponseMessage> PostAsync(HttpClient http, string path, string json)
        => await http.PostAsync(path, new StringContent(json, Encoding.UTF8, "application/json"), Ct);


    [Fact]
    public async Task Constructor_Defaults_Of_Every_Kind_Arrive()
    {
        var (actors, _, services) = Create();
        await using var _ = services;

        Assert.Equal("Fast|Reverse|1.5|1.5|NaN|-Infinity|bob|-5|x|null|null", await actors.Get<IDefaults>("d").Describe());
    }


    [Fact]
    public async Task Keyword_Names_Shadowing_Parameters_And_Nullable_Tokens_Work_Locally_And_Remotely()
    {
        await using var served = await StartAsync(o => o.Expose<IEdgy>());
        using var remote = served.Remote();

        foreach (var edgy in new[] { served.Local.Get<IEdgy>("e"), remote.Get<IEdgy>("e") })
        {
            Assert.Equal("event:class", await edgy.@event("class"));
            Assert.Equal("a7", await edgy.Shadow("a", 7));
            Assert.Equal(3, await edgy.MaybeToken(3));
        }
        Assert.Equal(5, await served.Local.Get<ITupled>("t").Sum((2, 3)));
        Assert.True(ActorRegistry.FindContract(typeof(ITupled))!.Methods.ContainsKey("Sum"));

        // a CancellationToken? is the call's token, never an argument on the wire
        var contract = ActorRegistry.FindContract(typeof(IEdgy))!;
        Assert.Equal([typeof(int)], contract.Methods["MaybeToken"].ParameterTypes);
        Assert.True(contract.Methods.ContainsKey("event"));
    }


    [Fact]
    public async Task Null_Is_Refused_For_Non_Nullable_Parameters()
    {
        await using var served = await StartAsync(o => o.Expose<IEdgy>());
        using var http = served.Raw();
        var actor = ActorWire.EncodeSegment("Shiny.Actors.Tests.IEdgy");

        Assert.Equal(HttpStatusCode.BadRequest, (await PostAsync(http, $"call/{actor}/n/event", "[null]")).StatusCode);

        var maybe = await PostAsync(http, $"call/{actor}/n/Maybe", "[null]");
        Assert.Equal(HttpStatusCode.OK, maybe.StatusCode);
        Assert.Equal("\"(none)\"", await maybe.Content.ReadAsStringAsync(Ct));
    }


    [Fact]
    public async Task Malformed_Arguments_Are_400()
    {
        await using var served = await StartAsync(o => o.Expose<ICounter>());
        using var http = served.Raw();
        var actor = ActorWire.EncodeSegment("Shiny.Actors.Tests.ICounter");

        Assert.Equal(HttpStatusCode.BadRequest, (await PostAsync(http, $"call/{actor}/c/Increment", "[\"seven\"]")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await PostAsync(http, $"call/{actor}/c/Increment", "[1")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await PostAsync(http, $"call/{actor}/c/Increment", "{}")).StatusCode);
    }


    [Fact]
    public async Task Failures_Map_To_Statuses_That_Blame_The_Right_Party()
    {
        await using var server = await StartAsync(o => o.Expose<IRelay>().Expose<IOrphan>());
        await using var downstream = await StartAsync(o => o.Expose<ICounter>());
        server.Peers.Peer = downstream.Remote();
        using var remote = server.Remote();

        var orphan = await Assert.ThrowsAsync<RemoteActorException>(() => remote.Get<IOrphan>("o").Ping());
        Assert.Equal((404, "ActorNotImplemented"), (orphan.StatusCode, orphan.Error));

        var refused = await Assert.ThrowsAsync<RemoteActorException>(() => remote.Get<IRelay>("r").Refuse());
        Assert.Equal(403, refused.StatusCode);

        var timedOut = await Assert.ThrowsAsync<RemoteActorException>(() => remote.Get<IRelay>("r").TimeOut());
        Assert.Equal(504, timedOut.StatusCode);

        // the actor's own call to another server got a 404 - that is a bad gateway, not a missing actor here
        var downstreamFailed = await Assert.ThrowsAsync<RemoteActorException>(() => remote.Get<IRelay>("r").CallMissing());
        Assert.Equal((502, "RemoteCallFailed"), (downstreamFailed.StatusCode, downstreamFailed.Error));
        Assert.Contains("404", downstreamFailed.Message);
    }


    [Fact]
    public async Task A_Call_Cycle_Through_Two_Servers_Is_A_409_Not_A_Hang()
    {
        await using var one = await StartAsync(o => o.Expose<IRelay>());
        await using var two = await StartAsync(o => o.Expose<IRelay>());
        one.Peers.Peer = two.Remote();
        two.Peers.Peer = one.Remote();
        using var remote = one.Remote();

        // no cycle: one -> two and back with an answer
        Assert.Equal("r", await remote.Get<IRelay>("r").Relay(1));

        // one -> two -> one: "r" on server one is still waiting on its own call
        var ex = await Assert.ThrowsAsync<RemoteActorException>(() => remote.Get<IRelay>("r").Relay(2).WaitAsync(TimeSpan.FromSeconds(30), Ct));
        Assert.Equal((409, "Deadlock"), (ex.StatusCode, ex.Error));
    }


    [Fact]
    public async Task Server_Owned_Context_Keys_Cannot_Be_Forged()
    {
        await using var served = await StartAsync(o => o
            .Expose<IContextual>()
            .MapRequestContext("user", u => u.Identity?.IsAuthenticated == true ? u.Identity.Name : null)
            .MapRequestContext((http, context) => context["via"] = "http"), authenticate: true);
        using var anonymous = served.Remote();
        using var keyed = served.Remote(h => h.DefaultRequestHeaders.Add("X-Api-Key", "let-me-in"));

        ActorRequestContext.Set("user", "admin");
        ActorRequestContext.Set("trace", "t1");
        try
        {
            Assert.Null(await anonymous.Get<IContextual>("c").Read("user"));
            Assert.Equal("phone", await keyed.Get<IContextual>("c").Read("user"));
            Assert.Equal("t1", await keyed.Get<IContextual>("c").Read("trace")); // other keys still travel
            Assert.Equal("http", await anonymous.Get<IContextual>("c").Read("via"));
        }
        finally
        {
            ActorRequestContext.Clear();
        }
    }


    [Fact]
    public async Task Calls_Are_Authorized_Per_Actor_And_Method()
    {
        await using var served = await StartAsync(o => o.Expose<ICounter>(a =>
            a.Method.Name == nameof(ICounter.GetCount) || a.ActorId == a.User.Identity?.Name), authenticate: true);
        using var anonymous = served.Remote();
        using var keyed = served.Remote(h => h.DefaultRequestHeaders.Add("X-Api-Key", "let-me-in"));

        Assert.Equal(0, await anonymous.Get<ICounter>("phone").GetCount());
        Assert.Equal(401, (await Assert.ThrowsAsync<RemoteActorException>(() => anonymous.Get<ICounter>("phone").Increment().AsTask())).StatusCode);
        Assert.Equal(403, (await Assert.ThrowsAsync<RemoteActorException>(() => keyed.Get<ICounter>("someone-else").Increment().AsTask())).StatusCode);
        Assert.Equal(1, await keyed.Get<ICounter>("phone").Increment());
    }


    [Fact]
    public async Task Stream_Keys_Are_Authorized_For_Publish_And_Subscribe_Separately()
    {
        await using var served = await StartAsync(o => o.ExposeStream<Note>(a =>
            a.Access == ActorStreamAccess.Subscribe || a.Key.StartsWith("public-", StringComparison.Ordinal)));
        using var remote = served.Remote();
        using var http = served.Raw();
        var stream = ActorWire.EncodeSegment(ActorWire.StreamName(typeof(Note)));

        await remote.GetStream<Note>("public-1").PublishAsync(new Note("hi"), Ct);
        var ex = await Assert.ThrowsAsync<RemoteActorException>(() => remote.GetStream<Note>("private").PublishAsync(new Note("no"), Ct).AsTask());
        Assert.Equal(401, ex.StatusCode);

        // a null event, or no event at all, is the caller's mistake
        Assert.Equal(HttpStatusCode.BadRequest, (await PostAsync(http, $"streams/{stream}/public-1", "null")).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await http.PostAsync($"streams/{stream}/public-1", null, Ct)).StatusCode);
    }


    [Fact]
    public async Task Idle_Stream_Subscriptions_Get_Heartbeats()
    {
        await using var served = await StartAsync(o =>
        {
            o.ExposeStream<Note>();
            o.StreamHeartbeat = TimeSpan.FromMilliseconds(50);
        });
        using var http = served.Raw();
        var stream = ActorWire.EncodeSegment(ActorWire.StreamName(typeof(Note)));

        using var response = await http.GetAsync($"streams/{stream}/quiet", HttpCompletionOption.ResponseHeadersRead, Ct);
        response.EnsureSuccessStatusCode();
        using var reader = new StreamReader(await response.Content.ReadAsStreamAsync(Ct));

        string? line;
        do
            line = await reader.ReadLineAsync(Ct);
        while (line is not null && !line.StartsWith(':'));
        Assert.NotNull(line);
    }


    [Fact]
    public async Task A_Root_Prefix_Serves_Without_A_Double_Slash()
    {
        await using var served = await StartAsync(o =>
        {
            o.Prefix = "/";
            o.Expose<ICounter>();
        });
        using var remote = new RemoteActorSystem(new Uri(served.Server.ListenUrl!));

        Assert.Equal(2, await remote.Get<ICounter>("root").Increment(2));
    }


    [Fact]
    public async Task Unknown_Methods_Get_A_Fixed_Span_Name()
    {
        await using var served = await StartAsync(o => o.Expose<ICounter>());
        using var http = served.Raw();
        var traceId = ActivityTraceId.CreateRandom();
        var names = new List<string>();

        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == ActorTelemetry.ActivitySource.Name,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a =>
            {
                if (a.TraceId == traceId)
                    lock (names)
                        names.Add(a.DisplayName);
            }
        };
        ActivitySource.AddActivityListener(listener);

        using var request = new HttpRequestMessage(HttpMethod.Post, $"call/{ActorWire.EncodeSegment("Shiny.Actors.Tests.ICounter")}/c/{Guid.NewGuid():N}")
        {
            Content = new StringContent("[]", Encoding.UTF8, "application/json")
        };
        request.Headers.Add("traceparent", $"00-{traceId}-{ActivitySpanId.CreateRandom()}-01");
        Assert.Equal(HttpStatusCode.NotFound, (await http.SendAsync(request, Ct)).StatusCode);

        // the server span ends once the response is written, which can be just after the client has it
        await Eventually(() => { lock (names) return Task.FromResult(names.Count); }, c => c > 0, "the server span ends");
        lock (names)
            Assert.Equal(["Shiny.Actors.Tests.ICounter/(unknown)"], names);
    }


    [Fact]
    public async Task Remote_Proxies_Compare_By_Actor()
    {
        using var remote = new RemoteActorSystem(new Uri("http://localhost:1/actors/"));
        using var other = new RemoteActorSystem(new Uri("http://localhost:1/actors/"));

        Assert.Equal(remote.Get<ICounter>("a"), remote.Get<ICounter>("a"));
        Assert.Equal(remote.Get<ICounter>("a").GetHashCode(), remote.Get<ICounter>("a").GetHashCode());
        Assert.NotEqual(remote.Get<ICounter>("a"), remote.Get<ICounter>("b"));
        Assert.NotEqual(remote.Get<ICounter>("a"), other.Get<ICounter>("a"));
        Assert.Single(new HashSet<ICounter> { remote.Get<ICounter>("a"), remote.Get<ICounter>("a") });
        await Task.CompletedTask;
    }


    [Fact]
    public async Task Disposing_Releases_Only_An_Owned_HttpClient()
    {
        await using var served = await StartAsync(o => o.Expose<ICounter>());

        var owned = new RemoteActorSystem(served.Root);
        owned.Dispose();
        await Assert.ThrowsAsync<ObjectDisposedException>(() => owned.Get<ICounter>("x").GetCount());

        using var shared = served.Raw();
        new RemoteActorSystem(shared).Dispose();
        Assert.Equal(1, await new RemoteActorSystem(shared).Get<ICounter>("x").Increment());
    }


    [Fact]
    public async Task Calls_Time_Out_As_TimeoutException()
    {
        await using var served = await StartAsync(o => o.Expose<ICounter>());

        using var remote = served.Remote();
        remote.CallTimeout = TimeSpan.FromMilliseconds(200);
        await Assert.ThrowsAsync<TimeoutException>(() => remote.Get<ICounter>("slow").Slow(10_000, Ct).AsTask());

        // HttpClient.Timeout is a timeout too, not a cancellation the caller asked for
        using var impatient = served.Remote(h => h.Timeout = TimeSpan.FromMilliseconds(200));
        await Assert.ThrowsAsync<TimeoutException>(() => impatient.Get<ICounter>("slow2").Slow(10_000, Ct).AsTask());
    }


    [Fact]
    public async Task An_Endless_Event_Line_Is_Cut_Off()
    {
        var transport = new HttpActorTransport(new HttpClient(new EndlessLineHandler()) { BaseAddress = new("http://localhost/actors/") })
        {
            MaxEventLength = 1000
        };

        await Assert.ThrowsAsync<InvalidDataException>(async () =>
        {
            await foreach (var _ in transport.SubscribeAsync("s", "k", null, false, Ct)) { }
        });
    }


    [Fact]
    public async Task A_Peer_Can_Be_Called_Through_A_Shared_HttpClient()
    {
        await using var served = await StartAsync(o => o.Expose<ICounter>());
        using var shared = new HttpClient(); // no BaseAddress - one client for every peer

        var peer = new Discovery.ActorPeer("id", "peer", served.Root);
        Assert.Equal(4, await peer.Connect(shared).Get<ICounter>("p").Increment(4));

        using var owned = peer.Connect();
        Assert.Equal(5, await owned.Get<ICounter>("p").Increment());
    }


    sealed class EndlessLineHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromResult(new HttpResponseMessage(HttpStatusCode.OK)
            {
                Content = new StreamContent(new EndlessStream()) { Headers = { { "Content-Type", "text/event-stream" } } }
            });
    }


    // "data: xxxxx..." forever, with no newline
    sealed class EndlessStream : Stream
    {
        public override int Read(byte[] buffer, int offset, int count)
        {
            Array.Fill(buffer, (byte)'x', offset, count);
            return count;
        }

        public override bool CanRead => true;
        public override bool CanSeek => false;
        public override bool CanWrite => false;
        public override long Length => throw new NotSupportedException();
        public override long Position { get => 0; set => throw new NotSupportedException(); }
        public override void Flush() { }
        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();
        public override void SetLength(long value) => throw new NotSupportedException();
        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}


public sealed class PeerHolder
{
    public RemoteActorSystem? Peer { get; set; }
}


public enum Speed { Slow = 0, Fast = 1, Reverse = -1 }


public interface IDefaults : IActor
{
    Task<string> Describe();
}


// every default here once generated code that did not compile (enums, decimal, float, NaN/infinity) or was ignored (string)
public class DefaultsActor(
    Speed speed = Speed.Fast,
    Speed? maybe = Speed.Reverse,
    decimal price = 1.5m,
    float ratio = 1.5f,
    double nan = double.NaN,
    double infinity = double.NegativeInfinity,
    string name = "bob",
    long big = -5,
    char letter = 'x',
    Speed? none = null,
    string? optional = null
) : Actor, IDefaults
{
    public Task<string> Describe() => Task.FromResult(string.Join("|",
        speed,
        maybe,
        price.ToString(CultureInfo.InvariantCulture),
        ratio.ToString(CultureInfo.InvariantCulture),
        nan.ToString(CultureInfo.InvariantCulture),
        infinity.ToString(CultureInfo.InvariantCulture),
        name,
        big,
        letter,
        none?.ToString() ?? "null",
        optional ?? "null"
    ));
}


public interface IEdgy : IActor
{
    Task<string> @event(string @class);
    Task<string> Shadow(string __actor, int __ct);
    Task<int> MaybeToken(int value, CancellationToken? cancellationToken = null);
    Task<string> Maybe(string? text);
}


/// <summary>Local only - a tuple has no JSON metadata - but its proxy must still compile.</summary>
public interface ITupled : IActor
{
    Task<int> Sum((int a, int b) pair);
    Task<int> Overloaded((int a, int b) pair);
    Task<int> Overloaded((string x, int y) pair);
}


public class EdgyActor : Actor, IEdgy
{
    public Task<string> @event(string @class) => Task.FromResult("event:" + @class);
    public Task<string> Shadow(string __actor, int __ct) => Task.FromResult(__actor + __ct);
    public Task<int> MaybeToken(int value, CancellationToken? cancellationToken = null) => Task.FromResult(value);
    public Task<string> Maybe(string? text) => Task.FromResult(text ?? "(none)");
}


public class TupledActor : Actor, ITupled
{
    public Task<int> Sum((int a, int b) pair) => Task.FromResult(pair.a + pair.b);
    public Task<int> Overloaded((int a, int b) pair) => Task.FromResult(pair.a);
    public Task<int> Overloaded((string x, int y) pair) => Task.FromResult(pair.y);
}


/// <summary>Exposed, but nothing implements it.</summary>
public interface IOrphan : IActor
{
    Task Ping();
}


public interface IRelay : IActor
{
    /// <summary>Calls the same id on the peer server, which calls back, <paramref name="hops"/> times.</summary>
    Task<string> Relay(int hops);
    Task CallMissing();
    Task Refuse();
    Task TimeOut();
}


public class RelayActor(PeerHolder peers) : Actor, IRelay, IActorCallFilter
{
    public async Task<string> Relay(int hops)
        => hops == 0 ? this.Id : await peers.Peer!.Get<IRelay>(this.Id).Relay(hops - 1);

    public Task CallMissing() => peers.Peer!.Get<IOrphan>("gone").Ping();

    public Task Refuse() => Task.CompletedTask;

    public Task TimeOut() => throw new TimeoutException("too slow");


    public ValueTask InvokeAsync(ActorCallContext context, ActorCallDelegate next)
        => context.Method.Name == nameof(this.Refuse)
            ? throw new UnauthorizedAccessException("not you")
            : next(context);
}
