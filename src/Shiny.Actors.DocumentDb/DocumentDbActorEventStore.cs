using System.Globalization;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Shiny.DocumentDb;

namespace Shiny.Actors.DocumentDb;


/// <summary>
/// Event logs as one document per event, plus a marker document per log holding its version. An append first claims
/// its versions on the marker - a write conditional on the marker's revision, atomic on every DocumentDb store
/// (SQL and IndexedDB alike) - and only then inserts the events, so two writers (two processes, two browser tabs) can
/// never both append the same version, even after the log was trimmed.
/// </summary>
public sealed class DocumentDbActorEventStore(IDocumentStore store) : IActorEventStore
{
    static JsonTypeInfo<ActorEventDocument> Info => ActorDocumentsJsonContext.Default.ActorEventDocument;
    static JsonTypeInfo<ActorEventStreamDocument> StreamInfo => ActorDocumentsJsonContext.Default.ActorEventStreamDocument;


    public async IAsyncEnumerable<StoredEvent> ReadAsync(ActorStateKey key, long afterVersion, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var stream = Stream(key);
        var events = store.Query(Info)
            .Where(d => d.Stream == stream && d.Version > afterVersion)
            .OrderBy(d => d.Version)
            .ToAsyncEnumerable(cancellationToken);

        await foreach (var e in events.ConfigureAwait(false))
            yield return new StoredEvent(e.Version, e.Timestamp, JsonSerializer.SerializeToUtf8Bytes(e.Data, ActorDocumentsJsonContext.Default.JsonElement));
    }


    public async ValueTask<long> AppendAsync(ActorStateKey key, long expectedVersion, IReadOnlyList<ReadOnlyMemory<byte>> events, DateTimeOffset timestamp, CancellationToken cancellationToken)
    {
        var stream = Stream(key);
        var marker = await store.Get(stream, StreamInfo, cancellationToken).ConfigureAwait(false);
        var current = Math.Max(marker?.Version ?? 0, await this.NewestAsync(stream, cancellationToken).ConfigureAwait(false));
        if (current != expectedVersion)
            throw Conflict(key, expectedVersion, current);

        if (events.Count == 0)
            return current;

        // parse before claiming - bad JSON must not leave claimed versions behind
        var documents = events.Select((json, i) =>
        {
            var version = expectedVersion + i + 1;
            using var parsed = JsonDocument.Parse(json);
            return new ActorEventDocument
            {
                Id = EventId(stream, version),
                Stream = stream,
                Version = version,
                Timestamp = timestamp,
                Data = parsed.RootElement.Clone()
            };
        }).ToList();

        var last = expectedVersion + events.Count;
        marker = await this.ClaimAsync(key, marker, expectedVersion, last, cancellationToken).ConfigureAwait(false);

        try
        {
            await store.BatchInsert(documents, Info, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            // hand the versions back, unless another writer has claimed past them - then they stay a gap
            try
            {
                marker.Version = expectedVersion;
                await store.Update(marker, StreamInfo, CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // best effort - the append's own failure is what matters
            }
            throw;
        }
        return last;
    }


    // a write conditional on the marker as it was read: whoever loses the race gets the conflict
    async Task<ActorEventStreamDocument> ClaimAsync(ActorStateKey key, ActorEventStreamDocument? marker, long expectedVersion, long last, CancellationToken cancellationToken)
    {
        var stream = Stream(key);
        var inserting = marker is null;
        try
        {
            if (marker is null)
            {
                marker = new ActorEventStreamDocument { Id = stream, Version = last };
                await store.Insert(marker, StreamInfo, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                marker.Version = last;
                await store.Update(marker, StreamInfo, cancellationToken).ConfigureAwait(false);
            }
            return marker;
        }
        catch (ConcurrencyException)
        {
            // someone claimed since we read the marker
            throw Conflict(key, expectedVersion, await this.GetVersionAsync(key, cancellationToken).ConfigureAwait(false));
        }
        catch (InvalidOperationException)
        {
            // a duplicate insert is the conflict it looks like; with no marker there at all it was a real failure
            if (inserting && await store.Get(stream, StreamInfo, cancellationToken).ConfigureAwait(false) is null)
                throw;

            throw Conflict(key, expectedVersion, await this.GetVersionAsync(key, cancellationToken).ConfigureAwait(false));
        }
    }


    public async ValueTask<long> GetVersionAsync(ActorStateKey key, CancellationToken cancellationToken)
    {
        // the marker is claimed before events are written, so it is normally ahead; the newest event covers a log
        // written before markers were claimed
        var stream = Stream(key);
        var marker = await store.Get(stream, StreamInfo, cancellationToken).ConfigureAwait(false);
        return Math.Max(marker?.Version ?? 0, await this.NewestAsync(stream, cancellationToken).ConfigureAwait(false));
    }


    public async ValueTask TrimAsync(ActorStateKey key, long throughVersion, CancellationToken cancellationToken)
    {
        var stream = Stream(key);
        var marker = await store.Get(stream, StreamInfo, cancellationToken).ConfigureAwait(false);
        var newest = await this.NewestAsync(stream, cancellationToken).ConfigureAwait(false);

        // the marker must remember the version before the events that carry it go - only ever moving it forward
        if (marker is null)
        {
            try
            {
                await store.Insert(new ActorEventStreamDocument { Id = stream, Version = newest }, StreamInfo, cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidOperationException)
            {
                // an appender created it meanwhile, ahead of what we saw; anything else is a real failure
                if (await store.Get(stream, StreamInfo, cancellationToken).ConfigureAwait(false) is null)
                    throw;
            }
        }
        else if (marker.Version < newest)
        {
            marker.Version = newest;
            try
            {
                await store.Update(marker, StreamInfo, cancellationToken).ConfigureAwait(false);
            }
            catch (ConcurrencyException)
            {
                // an appender moved it meanwhile - past what we saw
            }
        }

        await store.Query(Info).Where(d => d.Stream == stream && d.Version <= throughVersion).ExecuteDelete(cancellationToken).ConfigureAwait(false);
    }


    async Task<long> NewestAsync(string stream, CancellationToken cancellationToken)
    {
        var newest = await store.Query(Info)
            .Where(d => d.Stream == stream)
            .OrderByDescending(d => d.Version)
            .Paginate(0, 1)
            .FirstOrDefault(cancellationToken)
            .ConfigureAwait(false);
        return newest?.Version ?? 0;
    }


    static string Stream(ActorStateKey key) => ActorDocumentIds.Join(key.ActorName, key.StateName, key.ActorId);

    static string EventId(string stream, long version) => $"{stream}#{version.ToString("D12", CultureInfo.InvariantCulture)}";

    static ActorStateConflictException Conflict(ActorStateKey key, long expected, long actual)
        => new(key, expected.ToString(CultureInfo.InvariantCulture), actual.ToString(CultureInfo.InvariantCulture));
}
