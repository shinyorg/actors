using System.Runtime.CompilerServices;
using System.Security.Claims;
using System.Security.Cryptography;
using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Shiny.Actors.Remoting;
using Shiny.UniversalHubs;

namespace Shiny.Actors.Mesh;


/// <summary>
/// The host side of <see cref="IActorMeshHub"/>. A new instance runs every call, so everything that lasts lives in
/// <see cref="ActorMeshServer"/> and in each connection's <see cref="MeshSession"/>.
/// </summary>
sealed class ActorMeshHub(IServiceProvider services) : UniversalHub<IActorMeshHub>
{
    readonly ActorMeshServer server = services.GetService<ActorMeshServer>() ?? throw new InvalidOperationException(
        "The actor mesh hub has nothing to serve - add AddShinyActors(x => x.UseMesh(mesh => ...)) beside AddActorMesh."
    );


    public override Task OnConnectedAsync(HubConnection connection)
    {
        server.Connected(connection);
        return Task.CompletedTask;
    }


    public Task<MeshChallenge> Challenge() => Task.FromResult(server.Challenge(this.Connection));


    public async Task<MeshAuthResult> Authenticate(MeshCredentials credentials, CancellationToken cancellationToken)
    {
        var result = await server.AuthenticateAsync(this.Connection, credentials, cancellationToken).ConfigureAwait(false);
        if (!result.Accepted)
            this.Context.Abort(result.Error); // after this reply - the client hears why
        return result;
    }


    public async Task<MeshReply> Invoke(MeshCall call, CancellationToken cancellationToken)
    {
        if (server.Caller(this.Connection) is not { } caller)
            return ActorMeshServer.NotAuthenticated();

        if (!server.Options.Contracts.TryGetValue(call.Contract, out var exposed))
            return ActorMeshServer.Reply(ActorInvocationResult.Failure(404, "ActorNotFound", $"No actor '{call.Contract}' is exposed here."));

        var contract = exposed.Contract;
        if (contract.Methods.TryGetValue(call.Method, out var method) && exposed.Authorize is { } authorize && !authorize(new ActorMeshCallAuthorization(caller, contract, call.ActorId, method)))
            return ActorMeshServer.Reply(ActorInvocationResult.Failure(403, "Forbidden", $"Calling '{contract.Name}/{method.Key}' is not allowed."));

        var result = await server.Dispatcher.InvokeAsync(
            contract,
            call.ActorId,
            call.Method,
            ActorMesh.ToBytes(call.Arguments),
            cancellationToken,
            server.BuildRequestContext(caller, call.Context),
            call.CallChain
        ).ConfigureAwait(false);

        return ActorMeshServer.Reply(result);
    }


    public async Task<MeshReply> Publish(string stream, string key, JsonElement item, CancellationToken cancellationToken)
    {
        if (server.Caller(this.Connection) is not { } caller)
            return ActorMeshServer.NotAuthenticated();

        if (server.FindStream(caller, stream, key, ActorStreamAccess.Publish) is { } refused)
            return ActorMeshServer.Reply(refused);

        try
        {
            await server.Options.Streams[stream].Endpoint.PublishAsync(server.Dispatcher.System, key, ActorMesh.ToBytes(item), cancellationToken).ConfigureAwait(false);
            return new MeshReply(202, null);
        }
        catch (RemoteActorException ex)
        {
            return ActorMeshServer.Reply(ActorInvocationResult.Failure(ex.StatusCode, ex.Error, ex.Message));
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return ActorMeshServer.Reply(server.Options.IncludeExceptionDetails
                ? ActorInvocationResult.Failure(500, ex.GetType().FullName ?? ex.GetType().Name, ex.Message)
                : ActorInvocationResult.Failure(500, "PublishFailed", "The event could not be published."));
        }
    }


    public async IAsyncEnumerable<MeshStreamItem> Subscribe(string stream, string key, long? afterSequence, bool requireDurable, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // a stream has no reply to put a status in - refusals are typed remote errors the client maps back
        if (server.Caller(this.Connection) is not { } caller)
            throw ActorMeshServer.Refusal(401, "AuthenticationRequired", "Authenticate this connection first.");

        if (server.FindStream(caller, stream, key, ActorStreamAccess.Subscribe) is { } refused)
        {
            var error = JsonSerializer.Deserialize(refused.Body ?? [], ActorMeshJsonContext.Default.RemoteError)!;
            throw ActorMeshServer.Refusal(refused.StatusCode, error.Error, error.Message);
        }

        var endpoint = server.Options.Streams[stream].Endpoint;
        var system = server.Dispatcher.System;
        if (requireDurable && !endpoint.IsDurable(system))
            throw ActorMeshServer.Refusal(409, "StreamNotDurable", $"Streams of '{endpoint.Name}' are not durable here - there is nothing to replay.");

        await foreach (var e in endpoint.SubscribeAsync(system, key, afterSequence, cancellationToken).ConfigureAwait(false))
            yield return new MeshStreamItem(e.Sequence, ActorMesh.ToElement(e.Json));
    }
}


/// <summary>What one connection has proved - kept in its hub connection's properties, so it survives a resumed link.</summary>
sealed class MeshSession
{
    public byte[]? Nonce;
    public ClaimsPrincipal? User;
    public int Challenges;
}


/// <summary>The mesh's lasting state on the host: its options, the dispatcher, and connection sessions.</summary>
sealed class ActorMeshServer(ActorMeshOptions options, IServiceProvider services)
{
    const string SessionKey = "shiny.actors.mesh.session";
    const int MaxChallenges = 8; // a client needs one per connection; more means it is fishing

    static readonly ClaimsPrincipal AnonymousUser = new(new ClaimsIdentity());

    readonly Lazy<ActorDispatcher> dispatcher = new(() => new ActorDispatcher(services.GetRequiredService<ActorSystem>(), options.IncludeExceptionDetails));
    readonly Lazy<ILogger> logger = new(() => services.GetService<ILoggerFactory>()?.CreateLogger("Shiny.Actors.Mesh") ?? NullLogger.Instance);


    public ActorMeshOptions Options => options;
    public ActorDispatcher Dispatcher => this.dispatcher.Value;
    string HostId => services.GetRequiredService<UniversalServerOptions>().HostId;


    public void Connected(HubConnection connection)
    {
        var session = Session(connection);
        if (options.Anonymous)
        {
            lock (session)
                session.User = AnonymousUser;
            return;
        }

        var timeout = options.AuthenticationTimeout;
        if (timeout == Timeout.InfiniteTimeSpan)
            return;

        // a connection that never authenticates would hold a slot MaxClients counts
        using (ExecutionContext.SuppressFlow())
        {
            _ = Task.Run(async () =>
            {
                await Task.Delay(timeout).ConfigureAwait(false);
                bool authenticated;
                lock (session)
                    authenticated = session.User is not null;

                if (!authenticated)
                {
                    this.logger.Value.LogInformation("Closing mesh connection {Connection} - it did not authenticate within {Timeout}", connection, timeout);
                    await services.GetRequiredService<IHubContext<ActorMeshHub>>().Disconnect(connection.Id, "Not authenticated in time").ConfigureAwait(false);
                }
            });
        }
    }


    public MeshChallenge Challenge(HubConnection connection)
    {
        if (options.Anonymous)
            return new MeshChallenge("", this.HostId, connection.Id, ActorMesh.AnonymousScheme);

        var session = Session(connection);
        var nonce = RandomNumberGenerator.GetBytes(32);
        lock (session)
        {
            session.Challenges++;
            session.Nonce = session.Challenges > MaxChallenges ? null : nonce;
        }
        return new MeshChallenge(Convert.ToBase64String(nonce), this.HostId, connection.Id, options.Authenticator!.Scheme);
    }


    public async Task<MeshAuthResult> AuthenticateAsync(HubConnection connection, MeshCredentials credentials, CancellationToken cancellationToken)
    {
        if (options.Anonymous)
            return new MeshAuthResult(true, null, null);

        var session = Session(connection);
        byte[]? nonce;
        lock (session)
        {
            // one answer per nonce, right or wrong
            nonce = session.Nonce;
            session.Nonce = null;
        }

        var authenticator = options.Authenticator!;
        if (nonce is null)
            return Refused("Ask for a challenge first");
        if (credentials.Scheme != authenticator.Scheme)
            return Refused($"This mesh authenticates with '{authenticator.Scheme}', not '{credentials.Scheme}'");

        ActorMeshAuthentication? outcome;
        try
        {
            outcome = await authenticator.AuthenticateAsync(new ActorMeshAuthenticationContext(connection, this.HostId, nonce, credentials), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            this.logger.Value.LogError(ex, "Mesh authenticator {Scheme} failed for {Connection}", authenticator.Scheme, connection);
            outcome = null;
        }

        if (outcome is null)
        {
            this.logger.Value.LogWarning("Mesh connection {Connection} failed to authenticate", connection);
            return Refused("Authentication failed");
        }

        lock (session)
            session.User = outcome.User;

        return new MeshAuthResult(true, outcome.User.Identity?.Name, null, outcome.HostProof);
    }


    /// <summary>The authenticated caller, or null while the connection hasn't authenticated.</summary>
    public ActorMeshCaller? Caller(HubConnection connection)
    {
        var session = Session(connection);
        ClaimsPrincipal? user;
        lock (session)
            user = session.User;

        return user is null ? null : new ActorMeshCaller(connection, user);
    }


    /// <summary>Null when the stream is exposed and the caller may use it; otherwise the refusal.</summary>
    public ActorInvocationResult? FindStream(ActorMeshCaller caller, string stream, string key, ActorStreamAccess access)
    {
        if (!options.Streams.TryGetValue(stream, out var exposed))
            return ActorInvocationResult.Failure(404, "StreamNotFound", $"No stream of '{stream}' is exposed here.");

        if (exposed.Authorize is { } authorize && !authorize(new ActorMeshStreamAuthorization(caller, exposed.Endpoint.EventType, key, access)))
        {
            var verb = access == ActorStreamAccess.Publish ? "Publishing to" : "Subscribing to";
            return ActorInvocationResult.Failure(403, "Forbidden", $"{verb} '{stream}/{key}' is not allowed.");
        }
        return null;
    }


    public Dictionary<string, string>? BuildRequestContext(ActorMeshCaller caller, Dictionary<string, string>? incoming)
    {
        if (options.RequestContextMaps.Count == 0)
            return incoming is null ? null : new(incoming, StringComparer.Ordinal);

        var context = incoming is null ? new Dictionary<string, string>(StringComparer.Ordinal) : new(incoming, StringComparer.Ordinal);
        foreach (var key in options.ServerOwnedKeys)
            context.Remove(key);
        foreach (var map in options.RequestContextMaps)
            map(caller, context);
        return context;
    }


    public static MeshReply Reply(ActorInvocationResult result)
        => new(result.StatusCode, result.Body is null ? null : ActorMesh.ToElement(result.Body));

    public static MeshReply NotAuthenticated()
        => Reply(ActorInvocationResult.Failure(401, "AuthenticationRequired", "Authenticate this connection first."));

    public static HubRemoteException Refusal(int status, string error, string message)
        => new(ActorMeshErrors.Encode(status, error), message);


    static MeshAuthResult Refused(string error) => new(false, null, error);


    static MeshSession Session(HubConnection connection)
    {
        // the client object is the connection's own, and lives as long as it (resumes included)
        lock (connection.Client)
        {
            if (connection.Properties.TryGetValue(SessionKey, out var existing) && existing is MeshSession session)
                return session;

            var created = new MeshSession();
            connection.Properties[SessionKey] = created;
            return created;
        }
    }
}


/// <summary>How a status travels in a <see cref="HubRemoteException"/>'s type: <c>actors.{status}.{error}</c>.</summary>
static class ActorMeshErrors
{
    const string Prefix = "actors.";

    public static string Encode(int status, string error) => $"{Prefix}{status}.{error}";

    public static bool TryDecode(string type, out int status, out string error)
    {
        status = 0;
        error = "";
        if (!type.StartsWith(Prefix, StringComparison.Ordinal))
            return false;

        var rest = type.AsSpan(Prefix.Length);
        var dot = rest.IndexOf('.');
        if (dot <= 0 || !int.TryParse(rest[..dot], System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out status))
            return false;

        error = rest[(dot + 1)..].ToString();
        return true;
    }
}
