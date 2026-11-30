using Shiny.Actors;
using Shiny.Actors.Mesh;
using Shiny.UniversalHubs;

namespace Microsoft.Extensions.DependencyInjection;


public static class ActorMeshShinyActorBuilderExtensions
{
    /// <summary>
    /// What this device serves to other devices over the actor mesh, and how they authenticate. Add the hub itself - and
    /// pick its transports - with <c>AddUniversalServer(server =&gt; server.AddActorMesh(hub =&gt; ...))</c>.
    /// </summary>
    /// <remarks>Called again (another <c>AddShinyActors</c>), it adds to the same settings.</remarks>
    /// <exception cref="InvalidOperationException">Nothing is exposed, no authentication was chosen, or an exposed type has no JSON metadata.</exception>
    /// <example>
    /// <code>
    /// services.AddShinyActors(x => x
    ///     .UseDocumentDb(sqlite)
    ///     .UseMesh(mesh => mesh.Expose&lt;IChatRoom&gt;().ExposeStream&lt;ChatMessage&gt;().RequireSharedKey(meshKey)));
    ///
    /// services.AddUniversalServer(server => server
    ///     .AddActorMesh(hub => hub.UseHttp("_chat._tcp").UseBluetoothLE("180D", ChatCharacteristic)));
    /// </code>
    /// </example>
    public static ShinyActorBuilder UseMesh(this ShinyActorBuilder builder, Action<ActorMeshOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        ActorMesh.EnsureJsonRegistered();

        var options = builder.Services
            .Where(x => !x.IsKeyedService)
            .Select(x => x.ImplementationInstance)
            .OfType<ActorMeshOptions>()
            .FirstOrDefault();

        if (options is null)
        {
            options = new ActorMeshOptions();
            builder.Services.AddSingleton(options);
            builder.Services.AddSingleton<ActorMeshServer>();
        }

        configure(options);
        options.Validate();
        return builder;
    }
}


public static class ActorMeshServerExtensions
{
    /// <summary>
    /// Serves this device's actors to other devices as a hub on the universal server, over the transports
    /// <paramref name="transports"/> picks - Bluetooth LE, HTTP, Multipeer, Nearby. What it exposes, and how callers
    /// authenticate, is set with <c>AddShinyActors(x =&gt; x.UseMesh(...))</c>. Clients reach it with
    /// <c>AddUniversalHubClient&lt;IActorMeshHub&gt;(<paramref name="name"/>, ...)</c> and
    /// <see cref="ActorMeshClientExtensions.CreateActorSystem"/>.
    /// </summary>
    /// <param name="transports">The hub's transports and rules: <c>hub => hub.UseHttp("_myapp._tcp").UseBluetoothLE(...)</c>.</param>
    /// <param name="name">The hub's name - clients use the same one.</param>
    public static UniversalServerBuilder AddActorMesh(this UniversalServerBuilder server, Action<UniversalHubBuilder> transports, string name = ActorMesh.HubName)
    {
        ArgumentNullException.ThrowIfNull(transports);
        ActorMesh.EnsureJsonRegistered();
        return server.AddHub<ActorMeshHub>(name, transports);
    }
}
