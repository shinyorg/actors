using System.Text.Json;
using Shiny.Actors.DocumentDb;
using Shiny.DocumentDb;
using Shiny.DocumentDb.LiteDb;
using Shiny.DocumentDb.Sqlite;
using static Shiny.Actors.Tests.TestHelpers;

namespace Shiny.Actors.Tests;


/// <summary>
/// An app's store often has options of its own - camel case, its own context - that know nothing about the actor
/// documents. The actor documents are written with ActorDocumentsJsonContext either way, so the version the store
/// checks has to be the one the document actually carries.
/// </summary>
public class StoreNamingPolicyTests : IDisposable
{
    static readonly ActorStateKey Key = new("counter", "policy");
    readonly Stores stores = new();
    static System.Text.Json.Serialization.Metadata.JsonTypeInfo<CounterState> Info => TestJson.Default.CounterState;

    public void Dispose() => this.stores.Dispose();


    IDocumentStore CamelCaseStore()
    {
        var path = this.stores.NewLocation();
        Directory.CreateDirectory(path);
        return new DocumentStore(new DocumentStoreOptions
        {
            DatabaseProvider = new SqliteDatabaseProvider($"Data Source={Path.Combine(path, "actors.db")}"),
            // the app's own options: camel case, and a resolver that has never heard of the actor documents
            JsonSerializerOptions = new JsonSerializerOptions
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                TypeInfoResolver = TestJson.Default
            },
            UseReflectionFallback = false
        }.MapActorDocuments());
    }


    // a DocumentProviderBase store, which resolves type info strictly where the relational store never looks it up
    LiteDbDocumentStore StrictLiteDbStore()
    {
        var path = this.stores.NewLocation();
        Directory.CreateDirectory(path);
        return new LiteDbDocumentStore(new LiteDbDocumentStoreOptions
        {
            ConnectionString = $"Filename={Path.Combine(path, "actors.db")};Connection=direct",
            // the app's own options: a resolver that has never heard of the actor documents
            JsonSerializerOptions = new JsonSerializerOptions { TypeInfoResolver = TestJson.Default },
            UseReflectionFallback = false
        }.MapActorDocuments());
    }


    [Fact]
    public async Task Reminders_Are_Removed_On_A_Strict_Store_Whose_Options_Do_Not_Know_Them()
    {
        using var store = this.StrictLiteDbStore();
        await AssertReminderRemoved(store);
    }


    [Fact]
    public async Task Reminders_Are_Removed_On_A_Camel_Case_Store()
        => await AssertReminderRemoved(this.CamelCaseStore());


    static async Task AssertReminderRemoved(IDocumentStore store)
    {
        var reminders = new DocumentDbActorReminderStore(store);
        var keep = new ActorReminder("counter", "a", "keep", DateTimeOffset.UtcNow.AddMinutes(1), null);
        var drop = new ActorReminder("counter", "a", "drop", DateTimeOffset.UtcNow.AddMinutes(1), TimeSpan.FromMinutes(5));

        await reminders.SaveAsync(keep, Ct);
        await reminders.SaveAsync(drop, Ct);
        await reminders.RemoveAsync(drop, Ct);

        var left = await reminders.GetAllAsync(Ct);
        Assert.Equal("keep", Assert.Single(left).Name);
    }


    [Fact]
    public async Task State_Writes_Chain_On_A_Camel_Case_Store()
    {
        var provider = new DocumentDbActorStateProvider(this.CamelCaseStore());

        var etag = await provider.WriteAsync(Key, new CounterState { Count = 1 }, Info, null, Ct);
        for (var i = 2; i <= 5; i++)
            etag = await provider.WriteAsync(Key, new CounterState { Count = i }, Info, etag, Ct);

        var read = await provider.ReadAsync(Key, Info, Ct);
        Assert.Equal(5, read.State!.Count);
        Assert.Equal(etag, read.ETag);
    }


    [Fact]
    public async Task Stale_Writes_Are_Still_Conflicts_On_A_Camel_Case_Store()
    {
        var provider = new DocumentDbActorStateProvider(this.CamelCaseStore());

        var first = await provider.WriteAsync(Key, new CounterState { Count = 1 }, Info, null, Ct);
        await provider.WriteAsync(Key, new CounterState { Count = 2 }, Info, first, Ct);

        await Assert.ThrowsAsync<ActorStateConflictException>(() => provider.WriteAsync(Key, new CounterState(), Info, first, Ct).AsTask());
    }


    [Fact]
    public async Task Events_Append_On_A_Camel_Case_Store()
    {
        var events = new DocumentDbActorEventStore(this.CamelCaseStore());

        for (var i = 0; i < 3; i++)
            await events.AppendAsync(Key, i, [new byte[] { (byte)'1' }], DateTimeOffset.UtcNow, Ct);

        var read = new List<StoredEvent>();
        await foreach (var e in events.ReadAsync(Key, 0, Ct))
            read.Add(e);

        Assert.Equal(3, read.Count);
        Assert.Equal(3, await events.GetVersionAsync(Key, Ct));
    }


    [Fact]
    public void The_Pinned_Path_Is_The_Name_The_Context_Writes()
    {
        var registry = new DocumentMappingRegistry().MapActorDocuments();

        Assert.Equal("Version", registry.ResolveVersionMapping(typeof(ActorStateDocument))!.JsonPath);
        Assert.Equal("Revision", registry.ResolveVersionMapping(typeof(ActorEventStreamDocument))!.JsonPath);
    }
}
