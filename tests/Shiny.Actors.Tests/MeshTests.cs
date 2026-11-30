using System.Security.Claims;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Shiny.Actors.Mesh;
using Shiny.Actors.Remoting;
using Shiny.Net.HttpServer;
using Shiny.Net.HttpServer.Testing;
using Shiny.UniversalHubs;
using static Shiny.Actors.Tests.TestHelpers;

namespace Shiny.Actors.Tests;


/// <summary>
/// The actor mesh over the real UniversalHubs host and client - generated proxy and dispatcher, the HTTP WebSocket
/// transport - on an in-memory HTTP connection. Every other transport carries the same hub session.
/// </summary>
public sealed class MeshTests : IAsyncDisposable
{
    const string ServiceType = "_meshtest._tcp";
    static readonly byte[] Key = SharedKeyAuthenticator.GenerateKey();

    readonly List<IAsyncDisposable> disposables = [];
    TestHttpServer? host;


    public async ValueTask DisposeAsync()
    {
        foreach (var d in Enumerable.Reverse(this.disposables))
            await d.DisposeAsync();
        if (this.host is not null)
            await this.host.DisposeAsync();
    }


    [Fact]
    public async Task Calls_Run_Once_The_Connection_Proves_The_Key()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().RequireSharedKey(Key));
        var (client, actors) = await this.Join(new SharedKeyCredentials(Key, "phone-1"));

        var counter = actors.Get<ICounter>("mesh");
        Assert.Equal(3, await counter.Increment(3));
        Assert.Equal(3, await counter.GetCount());
        Assert.Equal(HubClientStatus.Connected, client.Status);
    }


    [Fact]
    public async Task A_Wrong_Key_Is_Refused_And_The_Connection_Closed()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().RequireSharedKey(Key));
        var (client, actors) = await this.Join(new SharedKeyCredentials(SharedKeyAuthenticator.GenerateKey()));

        await Assert.ThrowsAsync<ActorMeshAuthenticationException>(() => actors.Get<ICounter>("mesh").GetCount());
        await Eventually(() => Task.FromResult(client.Status), s => s == HubClientStatus.Disconnected, "the host closes the connection");
    }


    [Fact]
    public async Task No_Credentials_On_A_Shared_Key_Mesh_Fail_Before_Anything_Is_Sent()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().RequireSharedKey(Key));
        var (_, actors) = await this.Join(credentials: null);

        var ex = await Assert.ThrowsAsync<ActorMeshAuthenticationException>(() => actors.Get<ICounter>("mesh").GetCount());
        Assert.Contains("shared-key", ex.Message);
    }


    [Fact]
    public async Task Nothing_Reaches_An_Actor_Before_Authenticating()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().ExposeStream<Note>().RequireSharedKey(Key));
        var client = await this.Connect();

        // straight at the hub, skipping the transport's challenge
        var reply = await client.Hub.Invoke(new MeshCall("Shiny.Actors.Tests.ICounter", "x", "GetCount", Args(), null, null), Ct);
        Assert.Equal(401, reply.Status);

        Assert.Equal(401, (await client.Hub.Publish(ActorWire.StreamName(typeof(Note)), "k", JsonSerializer.SerializeToElement(new Note("hi"), TestJson.Default.Note), Ct)).Status);

        var refused = await Assert.ThrowsAsync<HubRemoteException>(async () =>
        {
            await foreach (var _ in client.Hub.Subscribe(ActorWire.StreamName(typeof(Note)), "k", null, false, Ct)) { }
        });
        Assert.Equal("actors.401.AuthenticationRequired", refused.RemoteErrorType);
    }


    [Fact]
    public async Task An_Answer_Works_Once()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().RequireSharedKey(Key));
        var client = await this.Connect();
        var credentials = new SharedKeyCredentials(Key);

        var challenge = await client.Hub.Challenge();
        var answer = await credentials.CreateAsync(challenge, Ct);
        Assert.True((await client.Hub.Authenticate(answer, Ct)).Accepted);

        // the nonce is spent: the same answer again is refused, and the connection with it
        var replayed = await client.Hub.Authenticate(answer, Ct);
        Assert.False(replayed.Accepted);
        await Eventually(() => Task.FromResult(client.Status), s => s == HubClientStatus.Disconnected, "a bad answer closes the connection");
    }


    [Fact]
    public async Task An_Answer_Is_Bound_To_Its_Connection()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().RequireSharedKey(Key));
        var first = await this.Connect("first");
        var second = await this.Connect("second");
        var credentials = new SharedKeyCredentials(Key);

        // an eavesdropper replays the first connection's answer on its own connection's challenge
        var answer = await credentials.CreateAsync(await first.Hub.Challenge(), Ct);
        await second.Hub.Challenge();
        Assert.False((await second.Hub.Authenticate(answer, Ct)).Accepted);
    }


    [Fact]
    public async Task A_Host_That_Cannot_Prove_The_Key_Is_Not_Trusted()
    {
        // a rogue host that accepts any answer - it never had the key
        await this.StartHost(mesh => mesh.Expose<ICounter>().Authenticate(new AcceptAnything()));
        var (client, actors) = await this.Join(new SharedKeyCredentials(Key));

        var ex = await Assert.ThrowsAsync<ActorMeshAuthenticationException>(() => actors.Get<ICounter>("mesh").GetCount());
        Assert.Contains("prove", ex.Message);
        await Eventually(() => Task.FromResult(client.Status), s => s == HubClientStatus.Disconnected, "the client leaves");
    }


    [Fact]
    public async Task Calls_Are_Authorized_By_The_Authenticated_Identity()
    {
        await this.StartHost(mesh => mesh
            .Expose<ICounter>(call => call.User.Identity?.Name == "trusted" || call.Method.Name == nameof(ICounter.GetCount))
            .RequireSharedKey(Key));

        var (_, stranger) = await this.Join(new SharedKeyCredentials(Key, "stranger"));
        Assert.Equal(0, await stranger.Get<ICounter>("authz").GetCount());
        var refused = await Assert.ThrowsAsync<RemoteActorException>(() => stranger.Get<ICounter>("authz").Increment(1).AsTask());
        Assert.Equal(403, refused.StatusCode);

        var (_, trusted) = await this.Join(new SharedKeyCredentials(Key, "trusted"));
        Assert.Equal(1, await trusted.Get<ICounter>("authz").Increment(1));
    }


    [Fact]
    public async Task Server_Owned_Request_Context_Comes_From_The_Identity()
    {
        await this.StartHost(mesh => mesh
            .Expose<IContextual>()
            .RequireSharedKey(Key)
            .MapRequestContext("device", user => user.Identity?.Name));

        var (_, actors) = await this.Join(new SharedKeyCredentials(Key, "tablet"));
        ActorRequestContext.Set("device", "forged");   // the caller's own value is dropped
        ActorRequestContext.Set("trace", "abc");       // anything else crosses
        Assert.Equal("tablet", await actors.Get<IContextual>("ctx").Read("device"));
        Assert.Equal("abc", await actors.Get<IContextual>("ctx").Read("trace"));
    }


    [Fact]
    public async Task Unexposed_Actors_Are_Not_Found()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().RequireSharedKey(Key));
        var (_, actors) = await this.Join(new SharedKeyCredentials(Key));

        var ex = await Assert.ThrowsAsync<RemoteActorException>(() => actors.Get<IContextual>("hidden").Read("x"));
        Assert.Equal(404, ex.StatusCode);
    }


    [Fact]
    public async Task Actor_Failures_Cross_The_Mesh()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().RequireSharedKey(Key));
        var (_, actors) = await this.Join(new SharedKeyCredentials(Key));

        var ex = await Assert.ThrowsAsync<RemoteActorException>(() => actors.Get<ICounter>("boom").Fail("nope"));
        Assert.Equal(500, ex.StatusCode);
    }


    [Fact]
    public async Task A_Durable_Stream_Replays_And_Goes_Live_Over_The_Mesh()
    {
        await this.StartHost(mesh => mesh.ExposeStream<Note>().RequireSharedKey(Key), durable: true);
        var (_, actors) = await this.Join(new SharedKeyCredentials(Key));
        var stream = actors.GetStream<Note>("room");

        await stream.PublishAsync(new Note("one"), Ct);
        await stream.PublishAsync(new Note("two"), Ct);

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(Ct);
        cts.CancelAfter(TimeSpan.FromSeconds(10));
        var seen = new List<ActorStreamEvent<Note>>();
        await foreach (var e in stream.ReadFromAsync(1, cts.Token))
        {
            seen.Add(e);
            if (seen.Count == 1)
                await stream.PublishAsync(new Note("three"), Ct);   // live, after the replay
            if (seen.Count == 2)
                break;
        }

        Assert.Equal([(2L, "two"), (3L, "three")], seen.Select(x => (x.Sequence, x.Item.Text)));
    }


    [Fact]
    public async Task Stream_Access_Is_Authorized_By_Key()
    {
        await this.StartHost(mesh => mesh
            .ExposeStream<Note>(s => s.Access == ActorStreamAccess.Subscribe || s.Key == s.User.Identity?.Name)
            .RequireSharedKey(Key));
        var (_, actors) = await this.Join(new SharedKeyCredentials(Key, "alice"));

        await actors.GetStream<Note>("alice").PublishAsync(new Note("mine"), Ct);
        var ex = await Assert.ThrowsAsync<RemoteActorException>(() => actors.GetStream<Note>("bob").PublishAsync(new Note("theirs"), Ct).AsTask());
        Assert.Equal(403, ex.StatusCode);
    }


    [Fact]
    public async Task A_Connection_That_Never_Authenticates_Is_Closed()
    {
        await this.StartHost(mesh =>
        {
            mesh.Expose<ICounter>().RequireSharedKey(Key);
            mesh.AuthenticationTimeout = TimeSpan.FromMilliseconds(200);
        });
        var client = await this.Connect();

        await Eventually(() => Task.FromResult(client.Status), s => s == HubClientStatus.Disconnected, "the host closes an idle, unauthenticated connection");
    }


    [Fact]
    public async Task An_Anonymous_Mesh_Needs_No_Credentials()
    {
        await this.StartHost(mesh => mesh.Expose<ICounter>().AllowAnonymous());
        var (_, actors) = await this.Join(credentials: null);

        Assert.Equal(2, await actors.Get<ICounter>("anon").Increment(2));
    }


    [Fact]
    public void A_Mesh_Must_Choose_How_Connections_Authenticate()
    {
        var ex = Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddShinyActors(x => x.UseMesh(mesh => mesh.Expose<ICounter>())));
        Assert.Contains("authenticate", ex.Message);

        Assert.Throws<InvalidOperationException>(() => new ServiceCollection().AddShinyActors(x => x.UseMesh(mesh => mesh.RequireSharedKey(Key))));
        Assert.Throws<ArgumentException>(() => new SharedKeyAuthenticator(new byte[8]));
        Assert.Throws<InvalidOperationException>(() => new ActorMeshOptions().AllowAnonymous().RequireSharedKey(Key));
    }


    async Task StartHost(Action<ActorMeshOptions> configure, bool durable = false)
    {
        var builder = HttpServer.CreateBuilder();
        builder.Options.Port = 0;
        builder.Services.AddSingleton(new Probe());
        builder.Services.AddShinyActors(x =>
        {
            x.UseMesh(configure);
            if (durable)
                x.AddDurableStream<Note>();
        });
        builder.Services.AddUniversalServer(server => server
            .Configure(o =>
            {
                o.LocalName = "MeshHost";
                o.HostId = "mesh-host";
            })
            .Http(o =>
            {
                o.Advertise = false;
                o.ManageHttpServer = false;
            })
            .AddActorMesh(hub => hub.UseHttp(ServiceType)));

        this.host = TestHttpServer.For(builder.Build());
        await this.host.Services.GetRequiredService<IUniversalHubHost>().Start();
    }


    async Task<IUniversalHubClient<IActorMeshHub>> Connect(string name = "phone")
    {
        var server = this.host!;
        var services = new ServiceCollection()
            .AddLogging()
            .AddUniversalHubClient<IActorMeshHub>(ActorMesh.HubName, o => o.UseHttp(ServiceType, h =>
            {
                h.MessageHandlerFactory = () => server.Server.CreateInMemoryHandler();
                h.ConnectTimeout = TimeSpan.FromSeconds(5);
            }))
            .BuildServiceProvider();
        this.disposables.Add(services);

        var client = services.GetRequiredService<IUniversalHubClient<IActorMeshHub>>();
        await client.Connect(HttpHubHost.FromUrl(new Uri("http://localhost")), new HubConnectOptions(name), Ct);
        return client;
    }


    async Task<(IUniversalHubClient<IActorMeshHub> Client, RemoteActorSystem Actors)> Join(IActorMeshCredentials? credentials)
    {
        var client = await this.Connect();
        return (client, client.CreateActorSystem(credentials));
    }


    static JsonElement Args() => JsonSerializer.SerializeToElement(Array.Empty<string>(), TestJson.Default.StringArray);


    /// <summary>Says yes to everything and proves nothing - what a host without the key would have to do.</summary>
    sealed class AcceptAnything : IActorMeshAuthenticator
    {
        public string Scheme => SharedKeyAuthenticator.SchemeName;

        public ValueTask<ActorMeshAuthentication?> AuthenticateAsync(ActorMeshAuthenticationContext context, CancellationToken cancellationToken)
            => ValueTask.FromResult<ActorMeshAuthentication?>(new(new ClaimsPrincipal(new ClaimsIdentity("shared-key"))));
    }
}
