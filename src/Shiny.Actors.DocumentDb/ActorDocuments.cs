using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb;

namespace Shiny.Actors.DocumentDb;


/// <summary>
/// One actor state. <see cref="Data"/> holds the state's own JSON; null marks a cleared state, kept as a tombstone so
/// its version keeps counting up - a writer still holding a version from before the clear gets a conflict, never a
/// version that was handed out again. <see cref="DocumentDbActorStateProvider.PurgeTombstonesAsync"/> removes old ones.
/// </summary>
public sealed class ActorStateDocument
{
    public string Id { get; set; } = "";
    public string ActorName { get; set; } = "";
    public string ActorId { get; set; } = "";
    public string StateName { get; set; } = "";

    /// <summary>Maintained by DocumentDb - every update is conditional on it. Half of the state's ETag.</summary>
    public int Version { get; set; }

    /// <summary>
    /// Random, chosen when the document is created and kept through every write and clear - the other half of the
    /// ETag, so a document created again after its tombstone was purged never hands out an ETag it gave before.
    /// </summary>
    public string Generation { get; set; } = "";

    public JsonElement? Data { get; set; }

    /// <summary>When the state was cleared (UTC) - set on tombstones only.</summary>
    public DateTimeOffset? ClearedAt { get; set; }
}


public sealed class ActorReminderDocument
{
    public string Id { get; set; } = "";
    public string ActorName { get; set; } = "";
    public string ActorId { get; set; } = "";
    public string Name { get; set; } = "";
    public DateTimeOffset DueAt { get; set; }
    public TimeSpan? Period { get; set; }
    public string? NotificationTitle { get; set; }
    public string? NotificationMessage { get; set; }
    public string? NotificationChannel { get; set; }
}


/// <summary>One event in a log. Its id ends in the zero-padded version.</summary>
public sealed class ActorEventDocument
{
    public string Id { get; set; } = "";
    public string Stream { get; set; } = "";
    public long Version { get; set; }
    public DateTimeOffset Timestamp { get; set; }
    public JsonElement Data { get; set; }
}


/// <summary>
/// A log's version. An append claims its versions here first, with a write conditional on <see cref="Revision"/>, so
/// two writers can never both get "event 5" - on every store, IndexedDB included - and trimming every event never
/// lets a version be reused.
/// </summary>
public sealed class ActorEventStreamDocument
{
    public string Id { get; set; } = "";
    public long Version { get; set; }

    /// <summary>Maintained by DocumentDb - every update of the marker is conditional on it.</summary>
    public int Revision { get; set; }
}


[JsonSerializable(typeof(ActorStateDocument))]
[JsonSerializable(typeof(ActorEventDocument))]
[JsonSerializable(typeof(ActorEventStreamDocument))]
[JsonSerializable(typeof(JsonElement))]
[JsonSerializable(typeof(ActorReminderDocument))]
public partial class ActorDocumentsJsonContext : JsonSerializerContext;


public static class ActorDocumentStoreOptionsExtensions
{
    /// <summary>
    /// Maps the actor documents' ids and the state version. Required on a store you build yourself and pass to
    /// <c>UseDocumentDb(IDocumentStore)</c> - without the version mapping, concurrent writers are not detected.
    /// </summary>
    public static TOptions MapActorDocuments<TOptions>(this TOptions options) where TOptions : IDocumentStoreOptions
    {
        options.Mappings.MapActorDocuments();
        return options;
    }


    /// <summary>The same mappings for any store's registry - IndexedDB's options, for one.</summary>
    public static DocumentMappingRegistry MapActorDocuments(this DocumentMappingRegistry mappings)
    {
        mappings.MapIdProperty<ActorStateDocument>(nameof(ActorStateDocument.Id));
        mappings.MapIdProperty<ActorReminderDocument>(nameof(ActorReminderDocument.Id));
        mappings.MapIdProperty<ActorEventDocument>(nameof(ActorEventDocument.Id));
        mappings.MapIdProperty<ActorEventStreamDocument>(nameof(ActorEventStreamDocument.Id));
        mappings.MapVersionProperty<ActorStateDocument>(nameof(ActorStateDocument.Version), d => d.Version, (d, v) => d.Version = v);
        mappings.MapVersionProperty<ActorEventStreamDocument>(nameof(ActorEventStreamDocument.Revision), d => d.Revision, (d, v) => d.Revision = v);

        // The actor documents are always written with ActorDocumentsJsonContext, whatever the store's own options say.
        // Left alone, the store works out where the version lives from its options - "version" on a camel-cased
        // IndexedDB store - while the document says "Version", so the version reads as 0 and every other write is a
        // conflict. Pinning the path to the name the context actually writes keeps the two in step on any store.
        PinVersionPath(mappings, typeof(ActorStateDocument), ActorDocumentsJsonContext.Default.ActorStateDocument, nameof(ActorStateDocument.Version));
        PinVersionPath(mappings, typeof(ActorEventStreamDocument), ActorDocumentsJsonContext.Default.ActorEventStreamDocument, nameof(ActorEventStreamDocument.Revision));
        return mappings;
    }


    static void PinVersionPath(DocumentMappingRegistry mappings, Type documentType, JsonTypeInfo typeInfo, string propertyName)
    {
        var mapping = mappings.ResolveVersionMapping(documentType);
        if (mapping is null)
            return;

        mapping.JsonPath = WrittenName(typeInfo, propertyName);
    }


    // The JSON name ActorDocumentsJsonContext gives a property - the name in the stored document
    internal static string WrittenName(JsonTypeInfo typeInfo, string propertyName)
        => typeInfo.Properties
            .Where(p => p.AttributeProvider is System.Reflection.MemberInfo member && member.Name == propertyName)
            .Select(p => p.Name)
            .FirstOrDefault()
            ?? typeInfo.Options.PropertyNamingPolicy?.ConvertName(propertyName)
            ?? propertyName;
}


public static class ActorDocumentStore
{
    /// <summary>
    /// A document store on <paramref name="databaseProvider"/> set up for actor documents - for
    /// <c>new ActorSystem(options)</c> without a container. The caller owns (and disposes) it; through
    /// <c>AddShinyActors(x =&gt; x.UseDocumentDb(provider))</c> the container does.
    /// </summary>
    public static DocumentStore Create(IDatabaseProvider databaseProvider, Action<DocumentStoreOptions>? configure = null)
    {
        var storeOptions = new DocumentStoreOptions
        {
            DatabaseProvider = databaseProvider,
            JsonSerializerOptions = new JsonSerializerOptions { TypeInfoResolver = ActorDocumentsJsonContext.Default },
            UseReflectionFallback = false
        }.MapActorDocuments();

        configure?.Invoke(storeOptions);
        return new DocumentStore(storeOptions);
    }
}


/// <summary>
/// Document ids built from user strings. Each part is escaped ('%' and '/'), so ("a/b", "c") and ("a", "b/c") never
/// share an id.
/// </summary>
static class ActorDocumentIds
{
    public static string Join(string a, string b, string c) => $"{Escape(a)}/{Escape(b)}/{Escape(c)}";

    static string Escape(string part) => part.Contains('%') || part.Contains('/')
        ? part.Replace("%", "%25", StringComparison.Ordinal).Replace("/", "%2F", StringComparison.Ordinal)
        : part;
}
