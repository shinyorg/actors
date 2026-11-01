using System.Security.Claims;
using Shiny.Actors;
using Shiny.Actors.Remoting;

namespace Shiny.Net.HttpServer;


/// <summary>
/// What <c>MapActors</c> serves. Nothing is exposed until you say so: an actor reachable over the network is an
/// API, and should be chosen like one.
/// </summary>
public sealed class ActorEndpointOptions
{
    internal Dictionary<string, ExposedContract> Contracts { get; } = new(StringComparer.Ordinal);
    internal Dictionary<string, ExposedStream> Streams { get; } = new(StringComparer.Ordinal);
    internal List<Action<HttpContext, IDictionary<string, string>>> RequestContextMaps { get; } = [];
    internal HashSet<string> ServerOwnedKeys { get; } = new(StringComparer.Ordinal);


    /// <summary>Routes live under this prefix. Default: <c>/actors</c>. <c>/</c> or empty serves them from the root.</summary>
    public string Prefix { get; set; } = "/actors";

    /// <summary>Send the exception type and message to remote callers when an actor throws. Off by default; development only.</summary>
    public bool IncludeExceptionDetails { get; set; }

    /// <summary>
    /// How often an idle stream subscription gets an SSE comment line, so proxies and load balancers do not drop it.
    /// Default: 15 seconds. Null turns heartbeats off.
    /// </summary>
    public TimeSpan? StreamHeartbeat { get; set; } = TimeSpan.FromSeconds(15);


    /// <param name="authorize">
    /// Decides each call - by user, actor id or method - after route-level authorization. A refusal answers 401 to an
    /// anonymous caller and 403 to an authenticated one. Null lets every caller that reaches the route call any method.
    /// </param>
    public ActorEndpointOptions Expose<TActor>(Func<ActorCallAuthorization, bool>? authorize = null) where TActor : IActor
    {
        ActorRegistry.EnsureInitialized(typeof(TActor).Assembly);
        var contract = ActorRegistry.FindContract(typeof(TActor)) ?? throw new InvalidOperationException(
            $"No contract was generated for '{typeof(TActor).FullName}'. Is it an actor interface in a project that references Shiny.Actors?"
        );
        this.Contracts[contract.Name] = new(contract, authorize);
        return this;
    }


    /// <summary>
    /// Every actor interface in the assemblies loaded so far - convenient on a trusted network, risky anywhere else. An
    /// assembly nothing has loaded yet is not seen; <see cref="Expose{TActor}"/> its interfaces instead.
    /// </summary>
    /// <param name="authorize">Applied to every call, as with <see cref="Expose{TActor}"/>.</param>
    public ActorEndpointOptions ExposeAll(Func<ActorCallAuthorization, bool>? authorize = null)
    {
        // module initializers register contracts, and under JIT they only run once an assembly is used. RunModuleConstructor is
        // a no-op under NativeAOT, where every initializer already ran at startup.
        foreach (var assembly in AppDomain.CurrentDomain.GetAssemblies())
            if (!assembly.IsDynamic)
                ActorRegistry.EnsureInitialized(assembly);

        foreach (var contract in ActorRegistry.Contracts)
            this.Contracts[contract.Name] = new(contract, authorize);
        return this;
    }


    /// <summary>Lets remote callers publish to and subscribe to streams of <typeparamref name="T"/>.</summary>
    /// <param name="authorize">Decides each publish and subscribe, by user and stream key. Null opens every key to both.</param>
    public ActorEndpointOptions ExposeStream<T>(Func<ActorStreamAuthorization, bool>? authorize = null)
    {
        var endpoint = ActorStreamEndpoint.Create<T>();
        this.Streams[endpoint.Name] = new(endpoint, authorize);
        return this;
    }


    /// <summary>
    /// Adjusts the <see cref="ActorRequestContext"/> a remote call runs with - after the caller's values are read and
    /// before the call starts, so what it sets wins. Several run in order.
    /// </summary>
    /// <remarks>
    /// The caller's values arrive in a header it fully controls: trust them for correlation, never for identity. Anything a
    /// call filter authorizes on must be set here (or by <see cref="MapRequestContext(string, Func{ClaimsPrincipal, string?})"/>)
    /// from the authenticated <see cref="HttpContext.User"/>.
    /// </remarks>
    public ActorEndpointOptions MapRequestContext(Action<HttpContext, IDictionary<string, string>> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        this.RequestContextMaps.Add(map);
        return this;
    }


    /// <summary>
    /// Makes <paramref name="key"/> server-owned: whatever the caller sent for it is dropped, and it is set from the
    /// authenticated user instead - or left out when <paramref name="value"/> returns null.
    /// </summary>
    /// <example><code>expose.MapRequestContext("user", user => user.Identity?.IsAuthenticated == true ? user.Identity.Name : null);</code></example>
    public ActorEndpointOptions MapRequestContext(string key, Func<ClaimsPrincipal, string?> value)
    {
        ArgumentException.ThrowIfNullOrEmpty(key);
        ArgumentNullException.ThrowIfNull(value);
        this.ServerOwnedKeys.Add(key);
        return this.MapRequestContext((http, context) =>
        {
            if (value(http.User) is { } v)
                context[key] = v;
        });
    }


    internal sealed record ExposedContract(ActorContract Contract, Func<ActorCallAuthorization, bool>? Authorize);
    internal sealed record ExposedStream(ActorStreamEndpoint Endpoint, Func<ActorStreamAuthorization, bool>? Authorize);
}


/// <summary>A remote call about to run, for <see cref="ActorEndpointOptions.Expose{TActor}"/>'s authorize callback.</summary>
public sealed class ActorCallAuthorization
{
    internal ActorCallAuthorization(HttpContext httpContext, ActorContract contract, string actorId, ActorMethod method)
    {
        this.HttpContext = httpContext;
        this.Contract = contract;
        this.ActorId = actorId;
        this.Method = method;
    }

    public HttpContext HttpContext { get; }

    /// <summary>The authenticated caller - anonymous (never null) without authentication.</summary>
    public ClaimsPrincipal User => this.HttpContext.User;

    public ActorContract Contract { get; }
    public string ActorId { get; }
    public ActorMethod Method { get; }
}


public enum ActorStreamAccess
{
    Publish,
    Subscribe
}


/// <summary>A remote publish or subscribe about to happen, for <see cref="ActorEndpointOptions.ExposeStream{T}"/>'s authorize callback.</summary>
public sealed class ActorStreamAuthorization
{
    internal ActorStreamAuthorization(HttpContext httpContext, Type eventType, string key, ActorStreamAccess access)
    {
        this.HttpContext = httpContext;
        this.EventType = eventType;
        this.Key = key;
        this.Access = access;
    }

    public HttpContext HttpContext { get; }

    /// <summary>The authenticated caller - anonymous (never null) without authentication.</summary>
    public ClaimsPrincipal User => this.HttpContext.User;

    public Type EventType { get; }

    /// <summary>The stream key - a room, a device, a user.</summary>
    public string Key { get; }

    public ActorStreamAccess Access { get; }
}


/// <summary>The routes <c>MapActors</c> added - security applies to all of them at once.</summary>
public sealed class ActorEndpoints(IReadOnlyList<RouteEndpointBuilder> routes)
{
    public IReadOnlyList<RouteEndpointBuilder> Routes => routes;

    public ActorEndpoints RequireAuthorization(params string[] policies) => this.Each(x => x.RequireAuthorization(policies));
    public ActorEndpoints AllowAnonymous() => this.Each(x => x.AllowAnonymous());
    public ActorEndpoints RequireCors(string policyName) => this.Each(x => x.RequireCors(policyName));
    public ActorEndpoints RequireRateLimiting(string policyName) => this.Each(x => x.RequireRateLimiting(policyName));
    public ActorEndpoints RequireIpFilter(string policyName) => this.Each(x => x.RequireIpFilter(policyName));

    ActorEndpoints Each(Action<RouteEndpointBuilder> apply)
    {
        foreach (var route in routes)
            apply(route);
        return this;
    }
}
