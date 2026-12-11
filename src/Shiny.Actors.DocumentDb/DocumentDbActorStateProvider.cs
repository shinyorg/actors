using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb;

namespace Shiny.Actors.DocumentDb;


/// <summary>
/// Actor state as documents in any Shiny.DocumentDb store. The ETag is the document's version plus its generation: an
/// insert expects nothing to exist, and every update and clear is conditional on the version that was read.
/// </summary>
/// <remarks>
/// <para>A clear keeps a tombstone rather than deleting, so the version keeps counting up through clears - an ETag
/// from before a clear never matches again. A tombstone reads as "nothing stored": a write with a null ETag takes it
/// over (conditionally on its version), and so does a write with the ETag the clear returned.</para>
/// <para>Remove old tombstones with <see cref="PurgeTombstonesAsync"/>. A state created again afterwards gets a new
/// generation, so its ETags still never repeat one handed out before the purge.</para>
/// </remarks>
public sealed class DocumentDbActorStateProvider(IDocumentStore store, TimeProvider? timeProvider = null) : IActorStateProvider
{
    static JsonTypeInfo<ActorStateDocument> Info => ActorDocumentsJsonContext.Default.ActorStateDocument;
    readonly TimeProvider time = timeProvider ?? TimeProvider.System;


    public async ValueTask<StoredState<TState>> ReadAsync<TState>(ActorStateKey key, JsonTypeInfo<TState> typeInfo, CancellationToken cancellationToken) where TState : class
    {
        var document = await store.Get(Id(key), Info, cancellationToken).ConfigureAwait(false);
        if (document is null)
            return default;

        var state = document.Data is { } data ? data.Deserialize(typeInfo) : null;
        return new(state, ETag(document));
    }


    public async ValueTask<string> WriteAsync<TState>(ActorStateKey key, TState state, JsonTypeInfo<TState> typeInfo, string? etag, CancellationToken cancellationToken) where TState : class
    {
        var document = Document(key, JsonSerializer.SerializeToElement(state, typeInfo));
        await this.SaveAsync(key, document, etag, cancellationToken).ConfigureAwait(false);
        return ETag(document);
    }


    public async ValueTask<string?> ClearAsync(ActorStateKey key, string? etag, CancellationToken cancellationToken)
    {
        if (etag is null)
        {
            // "nothing is stored" - true for no document or a tombstone, unless someone else wrote meanwhile
            var current = await store.Get(Id(key), Info, cancellationToken).ConfigureAwait(false);
            if (current is null)
                return null;

            return current.Data is null ? ETag(current) : throw new ActorStateConflictException(key, null, ETag(current));
        }

        var tombstone = Document(key, null);
        tombstone.ClearedAt = this.time.GetUtcNow().ToUniversalTime();
        await this.SaveAsync(key, tombstone, etag, cancellationToken).ConfigureAwait(false);
        return ETag(tombstone);
    }


    /// <summary>
    /// Deletes the tombstones of states cleared before <paramref name="clearedBefore"/>, to keep the store from growing
    /// with actors that are gone. ETags stay unique afterwards (see the remarks on the class); a writer still holding
    /// the tombstone's ETag gets a conflict and reloads. A tombstone written to between the query and the delete can
    /// be lost on stores without a set-based delete (IndexedDB), so keep the cutoff well in the past - hours or days.
    /// </summary>
    /// <returns>How many tombstones were removed.</returns>
    public async Task<int> PurgeTombstonesAsync(DateTimeOffset clearedBefore, CancellationToken cancellationToken = default)
    {
        var cutoff = clearedBefore.ToUniversalTime();
        return await store.Query(Info)
            .Where(d => d.ClearedAt != null && d.ClearedAt < cutoff)
            .ExecuteDelete(cancellationToken)
            .ConfigureAwait(false);
    }


    async ValueTask SaveAsync(ActorStateKey key, ActorStateDocument document, string? etag, CancellationToken cancellationToken)
    {
        var current = await store.Get(document.Id, Info, cancellationToken).ConfigureAwait(false);
        if (etag is null)
        {
            if (current is null)
            {
                await this.InsertAsync(key, document, cancellationToken).ConfigureAwait(false);
                return;
            }

            // a tombstone is "nothing stored" - take it over, conditionally on the version just read
            if (current.Data is not null)
                throw new ActorStateConflictException(key, null, ETag(current));

            await this.UpdateAsync(key, document, current.Generation, current.Version, null, cancellationToken).ConfigureAwait(false);
            return;
        }

        // an ETag of another generation (or none stored) is from a document that no longer exists
        if (!TryParse(etag, out var version, out var generation) || current is null || current.Generation != generation)
            throw new ActorStateConflictException(key, etag, current is null ? null : ETag(current));

        await this.UpdateAsync(key, document, generation, version, etag, cancellationToken).ConfigureAwait(false);
    }


    async ValueTask InsertAsync(ActorStateKey key, ActorStateDocument document, CancellationToken cancellationToken)
    {
        document.Generation = Guid.NewGuid().ToString("N");
        try
        {
            await store.Insert(document, Info, cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // a duplicate insert - report it as the conflict it is; anything else is a real failure
            var current = await store.Get(document.Id, Info, cancellationToken).ConfigureAwait(false);
            if (current is null)
                throw;

            throw new ActorStateConflictException(key, null, ETag(current));
        }
    }


    async ValueTask UpdateAsync(ActorStateKey key, ActorStateDocument document, string generation, int version, string? etag, CancellationToken cancellationToken)
    {
        document.Generation = generation;
        document.Version = version;
        try
        {
            await store.Update(document, Info, cancellationToken).ConfigureAwait(false);
        }
        catch (ConcurrencyException ex)
        {
            throw new ActorStateConflictException(key, etag, ex.ActualVersion is { } actual ? ETag(actual, generation) : null);
        }
        catch (InvalidOperationException)
        {
            // gone (a purged tombstone, or deleted under us) - the version we hold is stale; anything else is a real failure
            var current = await store.Get(document.Id, Info, cancellationToken).ConfigureAwait(false);
            if (current is not null && current.Generation == generation && current.Version == version)
                throw;

            throw new ActorStateConflictException(key, etag, current is null ? null : ETag(current));
        }
    }


    static ActorStateDocument Document(ActorStateKey key, JsonElement? data) => new()
    {
        Id = Id(key),
        ActorName = key.ActorName,
        ActorId = key.ActorId,
        StateName = key.StateName,
        Data = data
    };


    internal static string Id(ActorStateKey key) => ActorDocumentIds.Join(key.ActorName, key.StateName, key.ActorId);

    static string ETag(ActorStateDocument document) => ETag(document.Version, document.Generation);

    static string ETag(int version, string generation) => $"{version.ToString(CultureInfo.InvariantCulture)}-{generation}";

    static bool TryParse(string etag, out int version, out string generation)
    {
        var dash = etag.IndexOf('-', StringComparison.Ordinal);
        generation = dash < 0 ? "" : etag[(dash + 1)..];
        return int.TryParse(dash < 0 ? etag : etag.AsSpan(0, dash), NumberStyles.None, CultureInfo.InvariantCulture, out version) && dash > 0;
    }
}


/// <summary>Reminders as documents - one per reminder, keyed by actor name, actor id and reminder name.</summary>
/// <remarks>
/// <see cref="GetAllAsync"/> reads every reminder: the actor system loads the table once at startup and keeps it in
/// memory (that is how it arms its timer for the next due one), so a due-before query would save nothing.
/// </remarks>
public sealed class DocumentDbActorReminderStore(IDocumentStore store) : IActorReminderStore
{
    static JsonTypeInfo<ActorReminderDocument> Info => ActorDocumentsJsonContext.Default.ActorReminderDocument;


    public async ValueTask<IReadOnlyList<ActorReminder>> GetAllAsync(CancellationToken cancellationToken)
    {
        var documents = await store.Query(Info).ToList(cancellationToken).ConfigureAwait(false);
        return [.. documents.Select(d => new ActorReminder(
            d.ActorName,
            d.ActorId,
            d.Name,
            d.DueAt,
            d.Period,
            d.NotificationTitle is null || d.NotificationMessage is null
                ? null
                : new ReminderNotification(d.NotificationTitle, d.NotificationMessage) { Channel = d.NotificationChannel }
        ))];
    }


    public async ValueTask SaveAsync(ActorReminder reminder, CancellationToken cancellationToken)
    {
        var document = new ActorReminderDocument
        {
            Id = Id(reminder),
            ActorName = reminder.ActorName,
            ActorId = reminder.ActorId,
            Name = reminder.Name,
            DueAt = reminder.DueAt,
            Period = reminder.Period,
            NotificationTitle = reminder.Notification?.Title,
            NotificationMessage = reminder.Notification?.Message,
            NotificationChannel = reminder.Notification?.Channel
        };
        // a whole-document replace, so a period changed to null does not survive as the old value (a merge upsert keeps
        // members the patch leaves null, and IndexedDB has no replacing upsert)
        await store.ReplaceAsync(document, document.Id, Info, cancellationToken).ConfigureAwait(false);
    }


    public async ValueTask RemoveAsync(ActorReminder reminder, CancellationToken cancellationToken)
    {
        // a typed query delete: Remove<T> takes no type info, so on most providers it resolves the document from the
        // store's own options - which, on a store the app built, have never heard of the actor documents
        var id = Id(reminder);
        await store.Query(Info).Where(d => d.Id == id).ExecuteDelete(cancellationToken).ConfigureAwait(false);
    }


    static string Id(ActorReminder reminder) => ActorDocumentIds.Join(reminder.ActorName, reminder.ActorId, reminder.Name);
}


static class DocumentStoreReplaceExtensions
{
    /// <summary>
    /// Insert, or replace the whole document - on every provider. A losing race on the insert falls back to the update.
    /// </summary>
    public static async Task ReplaceAsync<T>(this IDocumentStore store, T document, string id, JsonTypeInfo<T> info, CancellationToken cancellationToken) where T : class
    {
        if (await store.Get(id, info, cancellationToken).ConfigureAwait(false) is not null)
        {
            await store.Update(document, info, cancellationToken).ConfigureAwait(false);
            return;
        }

        try
        {
            await store.Insert(document, info, cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidOperationException)
        {
            // someone inserted it first - replace theirs; anything else is a real failure
            if (await store.Get(id, info, cancellationToken).ConfigureAwait(false) is null)
                throw;

            await store.Update(document, info, cancellationToken).ConfigureAwait(false);
        }
    }
}
