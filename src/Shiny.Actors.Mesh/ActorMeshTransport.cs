using System.Runtime.CompilerServices;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Shiny.Actors.Remoting;
using Shiny.UniversalHubs;

namespace Shiny.Actors.Mesh;


/// <summary>
/// Carries <see cref="RemoteActorSystem"/> calls and streams over an <see cref="IActorMeshHub"/> connection, whichever
/// transport it is on. It authenticates before the first call, and again whenever the host has forgotten the connection
/// (a new connection after the link dropped for good).
/// </summary>
/// <remarks>
/// Connect the hub client first - this never connects or reconnects it. A dropped link the hub client resumes stays
/// authenticated; a remote stream reads through a drop that doesn't resume, picking up from its last sequence.
/// </remarks>
public sealed class ActorMeshTransport : IActorTransport
{
    readonly IUniversalHubClient<IActorMeshHub> client;
    readonly IActorMeshCredentials? credentials;
    readonly SemaphoreSlim gate = new(1, 1);
    int generation; // bumped each time the connection authenticates, so callers racing a re-authentication do it once


    /// <param name="credentials">How to answer the host's challenge; null only for a host that allows anonymous callers.</param>
    public ActorMeshTransport(IUniversalHubClient<IActorMeshHub> client, IActorMeshCredentials? credentials)
    {
        ArgumentNullException.ThrowIfNull(client);
        ActorMesh.EnsureJsonRegistered();
        this.client = client;
        this.credentials = credentials;
    }


    /// <summary>Who the host authenticated this device as - null before the first call, or on an anonymous mesh.</summary>
    public string? Identity { get; private set; }

    bool IsAuthenticated => Volatile.Read(ref this.generation) > 0;


    /// <summary>
    /// Answers the host's challenge now rather than on the first call - to find out early that the key is wrong, or that
    /// the host isn't who it claims to be.
    /// </summary>
    /// <exception cref="ActorMeshAuthenticationException">The host refused the credentials, or failed to prove itself.</exception>
    public Task AuthenticateAsync(CancellationToken cancellationToken = default) => this.AuthenticateAsync(Volatile.Read(ref this.generation), cancellationToken);


    public async ValueTask<byte[]?> InvokeAsync(ActorContract contract, string actorId, ActorMethod method, byte[] arguments, IReadOnlyDictionary<string, string> requestContext, CancellationToken cancellationToken)
    {
        var call = new MeshCall(
            contract.Name,
            actorId,
            method.Key,
            ActorMesh.ToElement(arguments),
            requestContext.Count == 0 ? null : new Dictionary<string, string>(requestContext, StringComparer.Ordinal),
            ActorWire.EncodeCallChain()
        );

        var reply = await this.SendAsync(hub => hub.Invoke(call, cancellationToken), cancellationToken).ConfigureAwait(false);
        return reply.Body is { } body && reply.Status != 204 ? ActorMesh.ToBytes(body) : null;
    }


    public async ValueTask PublishAsync(string streamName, string key, byte[] item, CancellationToken cancellationToken)
        => await this.SendAsync(hub => hub.Publish(streamName, key, ActorMesh.ToElement(item), cancellationToken), cancellationToken).ConfigureAwait(false);


    public async IAsyncEnumerable<RemoteStreamEvent> SubscribeAsync(string streamName, string key, long? afterSequence, bool requireDurable, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        await this.EnsureAuthenticatedAsync(cancellationToken).ConfigureAwait(false);
        var seen = Volatile.Read(ref this.generation);

        var items = this.client.Hub.Subscribe(streamName, key, afterSequence, requireDurable, cancellationToken).GetAsyncEnumerator(cancellationToken);
        try
        {
            while (true)
            {
                MeshStreamItem item;
                try
                {
                    if (!await items.MoveNextAsync().ConfigureAwait(false))
                        yield break;
                    item = items.Current;
                }
                catch (HubRemoteException ex) when (IsNotAuthenticated(ex))
                {
                    // the host forgot this connection - authenticate again, and let RemoteActorSystem resubscribe (503 is retried)
                    await this.AuthenticateAsync(seen, cancellationToken).ConfigureAwait(false);
                    throw new RemoteActorException(503, "Reauthenticated", "The connection authenticated again - subscribe again.");
                }
                catch (Exception ex) when (Translate(ex) is { } translated)
                {
                    throw translated;
                }
                yield return new RemoteStreamEvent(item.Sequence, ActorMesh.ToBytes(item.Item));
            }
        }
        finally
        {
            await items.DisposeAsync().ConfigureAwait(false);
        }
    }


    async ValueTask<MeshReply> SendAsync(Func<IActorMeshHub, Task<MeshReply>> send, CancellationToken cancellationToken)
    {
        await this.EnsureAuthenticatedAsync(cancellationToken).ConfigureAwait(false);
        var seen = Volatile.Read(ref this.generation);

        var reply = await Call(send(this.client.Hub)).ConfigureAwait(false);
        if (reply.Status == 401 && ErrorOf(reply)?.Error == "AuthenticationRequired")
        {
            // a new connection the host hasn't seen authenticate - once more, then the answer stands
            await this.AuthenticateAsync(seen, cancellationToken).ConfigureAwait(false);
            reply = await Call(send(this.client.Hub)).ConfigureAwait(false);
        }

        if (reply.Status >= 400)
        {
            var error = ErrorOf(reply);
            var remote = new RemoteActorException(reply.Status, error?.Error ?? "RemoteError", error?.Message ?? $"The mesh host answered {reply.Status}.");
            throw remote;
        }
        return reply;
    }


    Task EnsureAuthenticatedAsync(CancellationToken cancellationToken)
        => this.IsAuthenticated ? Task.CompletedTask : this.AuthenticateAsync(0, cancellationToken);


    // seen: the generation the caller found wanting. Whoever gets the gate first authenticates; the rest find it done.
    async Task AuthenticateAsync(int seen, CancellationToken cancellationToken)
    {
        await this.gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (Volatile.Read(ref this.generation) != seen)
                return;

            var challenge = await Call(this.client.Hub.Challenge()).ConfigureAwait(false);
            if (challenge.Scheme == ActorMesh.AnonymousScheme)
            {
                this.Identity = null;
                Interlocked.Increment(ref this.generation);
                return;
            }

            if (this.credentials is null)
                throw new ActorMeshAuthenticationException($"The mesh host requires '{challenge.Scheme}' authentication, and no credentials were given.");
            if (this.credentials.Scheme != challenge.Scheme)
                throw new ActorMeshAuthenticationException($"The mesh host authenticates with '{challenge.Scheme}'; these credentials are '{this.credentials.Scheme}'.");

            var sent = await this.credentials.CreateAsync(challenge, cancellationToken).ConfigureAwait(false);
            var result = await Call(this.client.Hub.Authenticate(sent, cancellationToken)).ConfigureAwait(false);
            if (!result.Accepted)
                throw new ActorMeshAuthenticationException($"The mesh host refused the credentials: {result.Error ?? "no reason given"}.");

            if (!this.credentials.VerifyHost(challenge, sent, result))
            {
                // it accepted a proof it could have accepted blindly - it never showed it holds the secret
                await this.client.Disconnect().ConfigureAwait(false);
                throw new ActorMeshAuthenticationException("The mesh host could not prove it holds the key - disconnected.");
            }

            this.Identity = result.Identity;
            Interlocked.Increment(ref this.generation);
        }
        finally
        {
            this.gate.Release();
        }
    }


    static async Task<T> Call<T>(Task<T> call)
    {
        try
        {
            return await call.ConfigureAwait(false);
        }
        catch (Exception ex) when (Translate(ex) is { } translated)
        {
            throw translated;
        }
    }


    // hub failures in the shapes RemoteActorSystem understands: typed refusals as RemoteActorException, a dropped link as
    // IOException (which streams retry)
    static Exception? Translate(Exception ex) => ex switch
    {
        HubRemoteException remote when ActorMeshErrors.TryDecode(remote.RemoteErrorType, out var status, out var error)
            => new RemoteActorException(status, error, remote.Message),
        HubRemoteException remote => new RemoteActorException(500, remote.RemoteErrorType, remote.Message),
        HubException hub => new IOException(hub.Message, hub),
        _ => null
    };


    static bool IsNotAuthenticated(HubRemoteException ex)
        => ActorMeshErrors.TryDecode(ex.RemoteErrorType, out var status, out var error) && status == 401 && error == "AuthenticationRequired";


    static RemoteError? ErrorOf(MeshReply reply)
    {
        if (reply.Body is not { ValueKind: JsonValueKind.Object } body)
            return null;
        try
        {
            return body.Deserialize(ActorMeshJsonContext.Default.RemoteError);
        }
        catch (JsonException)
        {
            return null;
        }
    }
}


/// <summary>The mesh host refused this device's credentials, or couldn't prove itself to it.</summary>
public sealed class ActorMeshAuthenticationException(string message) : Exception(message);


public static class ActorMeshClientExtensions
{
    /// <summary>
    /// Actors on the host this hub client is connected to (or will connect to), through an <see cref="ActorMeshTransport"/>.
    /// Connect the client yourself; calls fail while it isn't connected.
    /// </summary>
    /// <param name="credentials">How to answer the host's challenge - <see cref="SharedKeyCredentials"/> for a shared-key mesh; null only for an anonymous one.</param>
    public static RemoteActorSystem CreateActorSystem(this IUniversalHubClient<IActorMeshHub> client, IActorMeshCredentials? credentials, ILoggerFactory? loggerFactory = null)
        => new(new ActorMeshTransport(client, credentials), loggerFactory);
}
