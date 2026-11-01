using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Shiny;
using Shiny.Actors;
using Shiny.Actors.Discovery;
using Shiny.Net.Discovery;
using Shiny.Net.HttpServer;

namespace Microsoft.Extensions.DependencyInjection;


public static class DiscoveryShinyActorBuilderExtensions
{
    /// <summary>
    /// mDNS for finding actor servers on the network (and advertising this one) - inject <see cref="IMdnsManager"/> and use
    /// <c>PublishActorsAsync</c> / <c>BrowseActorPeersAsync</c>. Apple platforms need <c>_shinyactors._tcp</c> in
    /// <c>NSBonjourServices</c>.
    /// </summary>
    public static ShinyActorBuilder UseDiscovery(this ShinyActorBuilder builder)
    {
        if (!builder.Services.Any(x => x.ServiceType == typeof(IMdnsManager)))
            builder.Services.AddMdns();

        return builder;
    }


    /// <summary>
    /// Advertises the actor server (<c>ServeOverHttp</c>) over mDNS whenever it is listening: published when it starts,
    /// withdrawn when it stops - so a "share" toggle that starts and stops the server needs nothing else. Inject
    /// <see cref="ActorAdvertisement"/> to see the name it is advertised as.
    /// </summary>
    /// <remarks>
    /// The server must listen on the LAN (<c>HttpServerOptions.Address = IPAddress.Any</c>) and should require
    /// authentication: anyone on the network can find it.
    /// </remarks>
    /// <param name="instanceName">What other devices see. Default: the machine name.</param>
    /// <param name="prefix">The prefix the actor routes are served under - <see cref="ActorEndpointOptions.Prefix"/>.</param>
    public static ShinyActorBuilder AdvertiseOverMdns(this ShinyActorBuilder builder, string? instanceName = null, string prefix = "/actors")
    {
        builder.UseDiscovery();
        if (builder.Services.Any(x => x.ServiceType == typeof(ActorAdvertisement)))
            return builder;

        builder.Services.AddSingleton(sp => new ActorAdvertisement(
            sp.GetRequiredService<IMdnsManager>(),
            instanceName ?? Environment.MachineName,
            prefix,
            sp.GetService<ILoggerFactory>()?.CreateLogger<ActorAdvertisement>() ?? (ILogger)NullLogger.Instance
        ));

        // joins whatever ServeOverHttp registered - AddShinyHttpServer accumulates - without changing whether it auto-starts
        builder.Services.AddShinyHttpServer(
            http => http.Configure((HttpServer server) => server.Services?.GetRequiredService<ActorAdvertisement>().Attach(server)),
            autoStart: false
        );
        return builder;
    }
}
