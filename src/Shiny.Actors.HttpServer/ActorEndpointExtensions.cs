using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Shiny.Actors;
using Shiny.Actors.Remoting;
using Shiny.Net.HttpServer.Sse;

namespace Shiny.Net.HttpServer;


public static class ActorEndpointExtensions
{
    /// <summary>
    /// Serves actors to <c>RemoteActorSystem</c> callers:
    /// <list type="bullet">
    /// <item><c>POST {prefix}/call/{actor}/{id}/{method}</c> - body is a JSON array of arguments</item>
    /// <item><c>POST {prefix}/streams/{type}/{key}</c> - publish one JSON event</item>
    /// <item><c>GET {prefix}/streams/{type}/{key}</c> - server-sent events</item>
    /// </list>
    /// The <see cref="ActorSystem"/> comes from the server's container (<c>services.AddActors()</c>).
    /// </summary>
    /// <exception cref="InvalidOperationException">Nothing was exposed, or an exposed type has no JSON metadata - found now rather than on the first call.</exception>
    public static ActorEndpoints MapActors(this HttpServer server, Action<ActorEndpointOptions> configure)
        => server.MapActors(null, configure);


    /// <summary>For a server built without a container - hand it the <see cref="ActorSystem"/> directly.</summary>
    public static ActorEndpoints MapActors(this HttpServer server, ActorSystem? actors, Action<ActorEndpointOptions> configure)
    {
        var options = new ActorEndpointOptions();
        configure(options);

        if (options.Contracts.Count == 0 && options.Streams.Count == 0)
            throw new InvalidOperationException("MapActors exposes nothing - call Expose<TActor>(), ExposeStream<T>() or ExposeAll().");

        var missing = options.Contracts.Values.SelectMany(x => x.Contract.GetTypesMissingJsonMetadata())
            .Concat(options.Streams.Values.Select(x => x.Endpoint.EventType).Where(t => !ActorJson.CanSerialize(t)))
            .Distinct()
            .Select(t => t.FullName)
            .ToList();

        if (missing.Count > 0)
            throw new InvalidOperationException(
                $"These types cross the wire but have no JSON metadata: {string.Join(", ", missing)}. " +
                "Add [JsonSerializable(typeof(...))] for each to a JsonSerializerContext in the project that declares them."
            );

        // "/actors", "actors/", "/" and "" all work: no route may start with "//"
        var prefix = options.Prefix.Trim('/') is { Length: > 0 } trimmed ? "/" + trimmed : "";
        ActorDispatcher? dispatcher = null;
        ActorDispatcher Dispatcher() => dispatcher ??= new ActorDispatcher(
            actors
                ?? server.Services?.GetService<ActorSystem>()
                ?? throw new InvalidOperationException("No ActorSystem - call services.AddActors() on the server's container, or pass one to MapActors."),
            options.IncludeExceptionDetails
        );

        var routes = new List<RouteEndpointBuilder>
        {
            Route(server, "POST", $"{prefix}/call/{{actor}}/{{id}}/{{method}}", async ctx =>
            {
                if (!TryGetSegments(ctx, out var segments, "actor", "id", "method"))
                    return;

                if (!options.Contracts.TryGetValue(segments[0], out var exposed))
                {
                    await WriteAsync(ctx, ActorInvocationResult.Failure(404, "ActorNotFound", $"No actor '{segments[0]}' is exposed here."));
                    return;
                }

                var contract = exposed.Contract;
                contract.Methods.TryGetValue(segments[2], out var method);

                // continue the caller's trace: a server span parented to its traceparent. Named from the contract, never from the
                // raw segment, so a caller can't mint span names.
                ActivityContext.TryParse(Header(ctx, "traceparent"), Header(ctx, "tracestate"), out var parent);
                using var activity = ActorTelemetry.ActivitySource.StartActivity($"{contract.Name}/{method?.Name ?? "(unknown)"}", ActivityKind.Server, parent);

                if (method is not null && exposed.Authorize is { } authorize && !authorize(new ActorCallAuthorization(ctx, contract, segments[1], method)))
                {
                    await WriteAsync(ctx, Refused(ctx, $"Calling '{contract.Name}/{method.Key}' is not allowed."));
                    return;
                }

                var body = await ReadBodyAsync(ctx);
                var requestContext = BuildRequestContext(ctx, options);
                var result = await Dispatcher().InvokeAsync(contract, segments[1], segments[2], body, ctx.RequestAborted, requestContext, Header(ctx, ActorWire.CallChainHeader));
                if (result.StatusCode >= 500)
                    activity?.SetStatus(ActivityStatusCode.Error);

                await WriteAsync(ctx, result);
            })
        };

        if (options.Streams.Count > 0)
        {
            routes.Add(Route(server, "POST", $"{prefix}/streams/{{stream}}/{{key}}", async ctx =>
            {
                if (await FindStreamAsync(ctx, options, ActorStreamAccess.Publish) is not var (stream, key))
                    return;

                try
                {
                    await stream.PublishAsync(Dispatcher().System, key, await ReadBodyAsync(ctx), ctx.RequestAborted);
                    ctx.Response.StatusCode = 202;
                }
                catch (RemoteActorException ex)
                {
                    await WriteAsync(ctx, ActorInvocationResult.Failure(ex.StatusCode, ex.Error, ex.Message));
                }
                catch (OperationCanceledException) when (ctx.RequestAborted.IsCancellationRequested)
                {
                    ctx.Response.StatusCode = 499; // nobody is listening - but say so for the logs
                }
                catch (Exception ex)
                {
                    await WriteAsync(ctx, options.IncludeExceptionDetails
                        ? ActorInvocationResult.Failure(500, ex.GetType().FullName ?? ex.GetType().Name, ex.Message)
                        : ActorInvocationResult.Failure(500, "PublishFailed", "The event could not be published."));
                }
            }));

            routes.Add(Route(server, "GET", $"{prefix}/streams/{{stream}}/{{key}}", async ctx =>
            {
                if (await FindStreamAsync(ctx, options, ActorStreamAccess.Subscribe) is not var (stream, key))
                    return;

                var system = Dispatcher().System;
                if (ctx.Request.Query.TryGetValue("durable", out _) && !stream.IsDurable(system))
                {
                    await WriteAsync(ctx, ActorInvocationResult.Failure(409, "StreamNotDurable", $"Streams of '{stream.Name}' are not durable here - there is nothing to replay."));
                    return;
                }

                // Last-Event-ID: a reconnecting client resumes after the last sequence it saw
                long? after = long.TryParse(Header(ctx, "Last-Event-ID"), System.Globalization.NumberStyles.None, System.Globalization.CultureInfo.InvariantCulture, out var id) ? id : null;
                await ctx.SendEventsAsync(async events =>
                {
                    // events and heartbeats share one response - never write both at once
                    using var gate = new SemaphoreSlim(1, 1);
                    using var stop = CancellationTokenSource.CreateLinkedTokenSource(events.Aborted);
                    var heartbeat = options.StreamHeartbeat is { } interval && interval > TimeSpan.Zero
                        ? HeartbeatAsync(events, gate, interval, stop.Token)
                        : Task.CompletedTask;

                    try
                    {
                        await foreach (var e in stream.SubscribeAsync(system, key, after, events.Aborted))
                        {
                            var message = new ServerSentEvent
                            {
                                Data = Encoding.UTF8.GetString(e.Json),
                                Id = e.Sequence > 0 ? e.Sequence.ToString(System.Globalization.CultureInfo.InvariantCulture) : null
                            };
                            await gate.WaitAsync(events.Aborted);
                            try
                            {
                                await events.SendAsync(message, events.Aborted);
                            }
                            finally
                            {
                                gate.Release();
                            }
                        }
                    }
                    catch (OperationCanceledException) when (events.Aborted.IsCancellationRequested) { }
                    finally
                    {
                        stop.Cancel();
                        await heartbeat;
                    }
                });
            }));
        }

        return new ActorEndpoints(routes);
    }


    // comment lines on an interval: the client skips them, and proxies see traffic on an otherwise idle connection
    static async Task HeartbeatAsync(ServerSentEventStream events, SemaphoreSlim gate, TimeSpan interval, CancellationToken cancellationToken)
    {
        try
        {
            using var timer = new PeriodicTimer(interval);
            while (await timer.WaitForNextTickAsync(cancellationToken))
            {
                await gate.WaitAsync(cancellationToken);
                try
                {
                    await events.SendHeartbeatAsync(cancellationToken);
                }
                finally
                {
                    gate.Release();
                }
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested) { }
        catch (Exception ex) when (ex is IOException or ObjectDisposedException) { } // the client went away mid-write
    }


    // the caller's context, minus the keys the server owns, then the server's own mappings - which win
    static Dictionary<string, string>? BuildRequestContext(HttpContext ctx, ActorEndpointOptions options)
    {
        var incoming = ActorWire.DecodeRequestContext(Header(ctx, ActorWire.RequestContextHeader));
        if (options.RequestContextMaps.Count == 0)
            return incoming is null ? null : new(incoming, StringComparer.Ordinal);

        var context = incoming is null ? new Dictionary<string, string>(StringComparer.Ordinal) : new(incoming, StringComparer.Ordinal);
        foreach (var key in options.ServerOwnedKeys)
            context.Remove(key);
        foreach (var map in options.RequestContextMaps)
            map(ctx, context);
        return context;
    }


    // anonymous: authenticate and try again (401). Authenticated: who you are is the problem (403).
    static ActorInvocationResult Refused(HttpContext ctx, string message)
        => ctx.User.Identity?.IsAuthenticated == true
            ? ActorInvocationResult.Failure(403, "Forbidden", message)
            : ActorInvocationResult.Failure(401, "Unauthorized", message);


    static string? Header(HttpContext ctx, string name)
        => ctx.Request.Headers.TryGetValue(name, out var values) ? values.ToString() : null;


    static RouteEndpointBuilder Route(HttpServer server, string method, string pattern, RequestDelegate handler)
        => new RouteEndpointBuilder(server.MapRoute(method, pattern, handler)).ExcludeFromDescription();


    static async ValueTask<(ActorStreamEndpoint Stream, string Key)?> FindStreamAsync(HttpContext ctx, ActorEndpointOptions options, ActorStreamAccess access)
    {
        if (!TryGetSegments(ctx, out var segments, "stream", "key"))
            return null;

        if (!options.Streams.TryGetValue(segments[0], out var exposed))
        {
            await WriteAsync(ctx, ActorInvocationResult.Failure(404, "StreamNotFound", $"No stream of '{segments[0]}' is exposed here."));
            return null;
        }

        var stream = exposed.Endpoint;
        if (exposed.Authorize is { } authorize && !authorize(new ActorStreamAuthorization(ctx, stream.EventType, segments[1], access)))
        {
            var verb = access == ActorStreamAccess.Publish ? "Publishing to" : "Subscribing to";
            await WriteAsync(ctx, Refused(ctx, $"{verb} '{stream.Name}/{segments[1]}' is not allowed."));
            return null;
        }
        return (stream, segments[1]);
    }


    static bool TryGetSegments(HttpContext ctx, out string[] values, params string[] names)
    {
        values = new string[names.Length];
        try
        {
            for (var i = 0; i < names.Length; i++)
                values[i] = ActorWire.DecodeSegment(ctx.Request.RouteValues[names[i]]!);
            return true;
        }
        catch (RemoteActorException ex)
        {
            // a malformed segment never reaches an actor - answer 400 with no body
            ctx.Response.StatusCode = ex.StatusCode;
            return false;
        }
    }


    static async ValueTask<ReadOnlyMemory<byte>> ReadBodyAsync(HttpContext ctx)
    {
        if (!ctx.Request.HasBody)
            return ReadOnlyMemory<byte>.Empty;

        using var buffer = new MemoryStream();
        await ctx.Request.Body.CopyToAsync(buffer, ctx.RequestAborted);
        return buffer.ToArray();
    }


    static async ValueTask WriteAsync(HttpContext ctx, ActorInvocationResult result)
    {
        ctx.Response.StatusCode = result.StatusCode;
        if (result.Body is { } body)
            await ctx.Response.WriteBytesAsync(body, "application/json", ctx.RequestAborted);
    }
}
