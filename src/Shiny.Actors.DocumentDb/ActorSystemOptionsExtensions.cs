using Shiny.Actors.DocumentDb;
using Shiny.DocumentDb;

namespace Shiny.Actors;


public static class DocumentDbActorSystemOptionsExtensions
{
    /// <summary>
    /// Keeps actor state and reminders in an existing store - call <c>MapActorDocuments()</c>
    /// on its options when you build it. The store stays yours to dispose.
    /// </summary>
    public static ActorSystemOptions UseDocumentDb(this ActorSystemOptions options, IDocumentStore store)
    {
        options.StateProvider = new DocumentDbActorStateProvider(store, options.TimeProvider);
        options.ReminderStore = new DocumentDbActorReminderStore(store);
        options.EventStore = new DocumentDbActorEventStore(store);
        return options;
    }


    /// <summary>A named state provider on an existing store, for actors marked <c>[StateProvider("name")]</c>.</summary>
    public static ActorSystemOptions AddDocumentDbStateProvider(this ActorSystemOptions options, string name, IDocumentStore store)
        => options.AddStateProvider(name, new DocumentDbActorStateProvider(store, options.TimeProvider));
}

