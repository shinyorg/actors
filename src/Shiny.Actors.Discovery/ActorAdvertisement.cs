using System.Net;
using Microsoft.Extensions.Logging;
using Shiny.Net.Discovery;
using Shiny.Net.HttpServer;

namespace Shiny.Actors.Discovery;


/// <summary>
/// The mDNS advertisement <c>AdvertiseOverMdns</c> keeps in step with the actor server: published when it starts
/// listening, withdrawn when it stops. Inject it to show what the device is advertised as.
/// </summary>
public sealed class ActorAdvertisement
{
    readonly IMdnsManager mdns;
    readonly string instanceName;
    readonly string prefix;
    readonly ILogger logger;
    readonly SemaphoreSlim gate = new(1, 1);
    HttpServer? server;
    IMdnsPublication? publication;


    internal ActorAdvertisement(IMdnsManager mdns, string instanceName, string prefix, ILogger logger)
    {
        this.mdns = mdns;
        this.instanceName = instanceName;
        this.prefix = prefix;
        this.logger = logger;
    }


    /// <summary>What other devices see - the OS may have renamed it to avoid a clash. Null while not advertised.</summary>
    public string? InstanceName => Volatile.Read(ref this.publication)?.InstanceName;

    public bool IsAdvertising => Volatile.Read(ref this.publication) is not null;

    /// <summary>Raised after the advertisement is published or withdrawn.</summary>
    public event EventHandler? Changed;


    internal void Attach(HttpServer httpServer)
    {
        if (Interlocked.CompareExchange(ref this.server, httpServer, null) is not null)
            return; // AdvertiseOverMdns called more than once

        httpServer.StateChanged += (_, state) => _ = this.SyncAsync(state);
        if (httpServer.IsRunning)
            _ = this.SyncAsync(HttpServerState.Running);
    }


    // state changes arrive on the server's threads, possibly back to back - apply them one at a time, in order
    async Task SyncAsync(HttpServerState state)
    {
        await this.gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (state == HttpServerState.Running && this.publication is null && this.server?.ListenUrl is { } url)
            {
                var listening = new Uri(url);
                if (IPAddress.TryParse(listening.DnsSafeHost, out var address) && IPAddress.IsLoopback(address))
                    this.logger.LogWarning("Advertising actors on {Url}, which only this device can reach - set HttpServerOptions.Address = IPAddress.Any", url);

                this.publication = await this.mdns.PublishActorsAsync(this.instanceName, listening.Port, this.prefix).ConfigureAwait(false);
                this.logger.LogInformation("Advertising actors as {Name} on port {Port}", this.publication.InstanceName, listening.Port);
                this.Changed?.Invoke(this, EventArgs.Empty);
            }
            else if (state is HttpServerState.Stopping or HttpServerState.Stopped && this.publication is { } published)
            {
                this.publication = null;
                await published.DisposeAsync().ConfigureAwait(false);
                this.Changed?.Invoke(this, EventArgs.Empty);
            }
        }
        catch (Exception ex)
        {
            // the server still works without the advertisement - peers can be given its address
            this.logger.LogWarning(ex, "Could not update the mDNS advertisement for the actor server");
        }
        finally
        {
            this.gate.Release();
        }
    }
}
