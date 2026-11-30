using System.Security.Claims;
using Shiny.Actors.Remoting;
using Shiny.UniversalHubs;

namespace Shiny.Actors.Mesh;


/// <summary>
/// What <c>AddActorMesh</c> serves, and who may use it. Nothing is exposed until you say so, and every host chooses how
/// its connections authenticate: <see cref="RequireSharedKey(ReadOnlySpan{byte})"/>, <see cref="Authenticate"/> with a
/// scheme of your own, or - knowingly - <see cref="AllowAnonymous"/>. Anyone in radio range can connect over Bluetooth,
/// Multipeer or Nearby, so there is no default.
/// </summary>
public sealed class ActorMeshOptions
{
    internal Dictionary<string, ExposedContract> Contracts { get; } = new(StringComparer.Ordinal);
    internal Dictionary<string, ExposedStream> Streams { get; } = new(StringComparer.Ordinal);
    internal List<Action<ActorMeshCaller, IDictionary<string, string>>> RequestContextMaps { get; } = [];
    internal HashSet<string> ServerOwnedKeys { get; } = new(StringComparer.Ordinal);
    internal IActorMeshAuthenticator? Authenticator { get; private set; }
    internal bool Anonymous { get; private set; }


    /// <summary>Send the exception type and message to remote callers when an actor throws. Off by default; development only.</summary>
    public bool IncludeExceptionDetails { get; set; }

    /// <summary>
    /// How long a new connection has to authenticate before the host closes it - so a stranger can't sit on a slot the
    /// hub's MaxClients counts. Default: 15 seconds.
    /// </summary>
    public TimeSpan AuthenticationTimeout { get; set; } = TimeSpan.FromSeconds(15);


    /// <param name="authorize">
    /// Decides each call - by caller, actor id or method - once the connection has authenticated. A refusal answers 403.
    /// Null lets every authenticated caller call any method.
    /// </param>
    public ActorMeshOptions Expose<TActor>(Func<ActorMeshCallAuthorization, bool>? authorize = null) where TActor : IActor
    {
        ActorRegistry.EnsureInitialized(typeof(TActor).Assembly);
        var contract = ActorRegistry.FindContract(typeof(TActor)) ?? throw new InvalidOperationException(
            $"No contract was generated for '{typeof(TActor).FullName}'. Is it an actor interface in a project that references Shiny.Actors?"
        );
        this.Contracts[contract.Name] = new(contract, authorize);
        return this;
    }


    /// <summary>
    /// Every actor interface in the assemblies loaded so far. An assembly nothing has loaded yet is not seen;
    /// <see cref="Expose{TActor}"/> its interfaces instead.
    /// </summary>
    public ActorMeshOptions ExposeAll(Func<ActorMeshCallAuthorization, bool>? authorize = null)
    {
        // module initializers register contracts, and under JIT they only run once an assembly is used
        foreach (var assembly in AppDomain.CurrentDomain.GetAssemblies().Where(x => !x.IsDynamic))
            ActorRegistry.EnsureInitialized(assembly);

        foreach (var contract in ActorRegistry.Contracts)
            this.Contracts[contract.Name] = new(contract, authorize);
        return this;
    }


    /// <summary>Lets remote callers publish to and subscribe to streams of <typeparamref name="T"/>.</summary>
    /// <param name="authorize">Decides each publish and subscribe, by caller and stream key. Null opens every key to both.</param>
    public ActorMeshOptions ExposeStream<T>(Func<ActorMeshStreamAuthorization, bool>? authorize = null)
    {
        var endpoint = ActorStreamEndpoint.Create<T>();
        this.Streams[endpoint.Name] = new(endpoint, authorize);
        return this;
    }


    /// <summary>Every device proves it holds <paramref name="key"/> (at least 16 bytes) - see <see cref="SharedKeyAuthenticator"/>.</summary>
    public ActorMeshOptions RequireSharedKey(ReadOnlySpan<byte> key) => this.Authenticate(new SharedKeyAuthenticator(key));


    /// <summary>Connections authenticate with a scheme of your own - a token from your server, a pairing record.</summary>
    public ActorMeshOptions Authenticate(IActorMeshAuthenticator authenticator)
    {
        ArgumentNullException.ThrowIfNull(authenticator);
        if (this.Anonymous)
            throw new InvalidOperationException("AllowAnonymous was already chosen - a mesh either authenticates or it doesn't.");

        this.Authenticator = authenticator;
        return this;
    }


    /// <summary>
    /// Anyone who can reach the hub may call what is exposed - every device in Bluetooth, Multipeer or Nearby range. For
    /// trusted networks, demos and tests.
    /// </summary>
    public ActorMeshOptions AllowAnonymous()
    {
        if (this.Authenticator is not null)
            throw new InvalidOperationException("An authenticator was already set - a mesh either authenticates or it doesn't.");

        this.Anonymous = true;
        return this;
    }


    /// <summary>
    /// Adjusts the <see cref="ActorRequestContext"/> a remote call runs with - after the caller's values are read and
    /// before the call starts, so what it sets wins. The caller's values are its own to set: trust them for correlation,
    /// never for identity - set anything a call filter authorizes on here, from the authenticated caller.
    /// </summary>
    public ActorMeshOptions MapRequestContext(Action<ActorMeshCaller, IDictionary<string, string>> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        this.RequestContextMaps.Add(map);
        return this;
    }


    /// <summary>
    /// Makes <paramref name="key"/> server-owned: whatever the caller sent for it is dropped, and it is set from the
    /// authenticated caller instead - or left out when <paramref name="value"/> returns null.
    /// </summary>
    /// <example><code>mesh.MapRequestContext("device", user => user.Identity?.Name);</code></example>
    public ActorMeshOptions MapRequestContext(string key, Func<ClaimsPrincipal, string?> value)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(value);
        this.ServerOwnedKeys.Add(key);
        return this.MapRequestContext((caller, context) =>
        {
            if (value(caller.User) is { } v)
                context[key] = v;
        });
    }


    internal void Validate()
    {
        if (this.Contracts.Count == 0 && this.Streams.Count == 0)
            throw new InvalidOperationException("AddActorMesh exposes nothing - call Expose<TActor>(), ExposeStream<T>() or ExposeAll().");

        if (this.Authenticator is null && !this.Anonymous)
            throw new InvalidOperationException(
                "AddActorMesh needs to know how connections authenticate - anyone in radio range can connect. Call RequireSharedKey(key), " +
                "Authenticate(authenticator), or AllowAnonymous() for a trusted network."
            );

        if (this.AuthenticationTimeout <= TimeSpan.Zero && this.AuthenticationTimeout != Timeout.InfiniteTimeSpan)
            throw new InvalidOperationException("AuthenticationTimeout must be positive, or Timeout.InfiniteTimeSpan.");

        var missing = this.Contracts.Values.SelectMany(x => x.Contract.GetTypesMissingJsonMetadata())
            .Concat(this.Streams.Values.Select(x => x.Endpoint.EventType).Where(t => !ActorJson.CanSerialize(t)))
            .Distinct()
            .Select(t => t.FullName)
            .ToList();

        if (missing.Count > 0)
            throw new InvalidOperationException(
                $"These types cross the wire but have no JSON metadata: {string.Join(", ", missing)}. " +
                "Add [JsonSerializable(typeof(...))] for each to a JsonSerializerContext in the project that declares them."
            );
    }


    internal sealed record ExposedContract(ActorContract Contract, Func<ActorMeshCallAuthorization, bool>? Authorize);
    internal sealed record ExposedStream(ActorStreamEndpoint Endpoint, Func<ActorMeshStreamAuthorization, bool>? Authorize);
}


/// <summary>Who is calling: the hub connection, and who it authenticated as.</summary>
public sealed class ActorMeshCaller
{
    internal ActorMeshCaller(HubConnection connection, ClaimsPrincipal user)
    {
        this.Connection = connection;
        this.User = user;
    }

    /// <summary>The hub connection - its transport (<c>Connection.Transport</c>), client name and properties.</summary>
    public HubConnection Connection { get; }

    /// <summary>Who the connection authenticated as - anonymous (never null) on a mesh that allows anonymous callers.</summary>
    public ClaimsPrincipal User { get; }
}


/// <summary>A remote call about to run, for <see cref="ActorMeshOptions.Expose{TActor}"/>'s authorize callback.</summary>
public sealed class ActorMeshCallAuthorization
{
    internal ActorMeshCallAuthorization(ActorMeshCaller caller, ActorContract contract, string actorId, ActorMethod method)
    {
        this.Caller = caller;
        this.Contract = contract;
        this.ActorId = actorId;
        this.Method = method;
    }

    public ActorMeshCaller Caller { get; }
    public ClaimsPrincipal User => this.Caller.User;
    public ActorContract Contract { get; }
    public string ActorId { get; }
    public ActorMethod Method { get; }
}


/// <summary>A remote publish or subscribe about to happen, for <see cref="ActorMeshOptions.ExposeStream{T}"/>'s authorize callback.</summary>
public sealed class ActorMeshStreamAuthorization
{
    internal ActorMeshStreamAuthorization(ActorMeshCaller caller, Type eventType, string key, ActorStreamAccess access)
    {
        this.Caller = caller;
        this.EventType = eventType;
        this.Key = key;
        this.Access = access;
    }

    public ActorMeshCaller Caller { get; }
    public ClaimsPrincipal User => this.Caller.User;
    public Type EventType { get; }

    /// <summary>The stream key - a room, a device, a user.</summary>
    public string Key { get; }

    public ActorStreamAccess Access { get; }
}
