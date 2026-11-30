using System.Collections.Concurrent;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.Json.Serialization.Metadata;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Shiny.Actors.DocumentDb;
using Shiny.Actors.Jobs;
using Shiny.Actors.Notifications;
using Shiny.Actors.Testing;
using Shiny.DocumentDb;
using Shiny.Jobs;
using Shiny.Notifications;
using static Shiny.Actors.Tests.TestHelpers;

namespace Shiny.Actors.Tests;


public interface ITappable : IActor
{
    Task<string[]> Taps();
}


public class TappableActor : Actor, ITappable, IReminderNotificationHandler
{
    readonly List<string> taps = [];

    public Task<string[]> Taps() => Task.FromResult(this.taps.ToArray());

    public ValueTask OnReminderNotificationTappedAsync(ReminderNotificationTap tap, CancellationToken cancellationToken)
    {
        this.taps.Add($"{tap.Reminder}:{tap.ActionIdentifier ?? "tap"}:{tap.DueAt?.UtcDateTime:HH:mm}");
        return default;
    }
}


public class DocumentDbHardeningTests : IDisposable
{
    readonly Stores stores = new();
    static JsonTypeInfo<CounterState> Info => TestJson.Default.CounterState;
    public void Dispose() => this.stores.Dispose();


    [Fact]
    public async Task Ids_With_Slashes_Never_Collide()
    {
        var store = Stores.NewDocumentStore(this.stores.NewLocation());
        var state = new DocumentDbActorStateProvider(store);
        var reminders = new DocumentDbActorReminderStore(store);
        var events = new DocumentDbActorEventStore(store);

        var left = new ActorStateKey("Timer", "a/b", "c");
        var right = new ActorStateKey("Timer", "a", "b/c");
        await state.WriteAsync(left, new CounterState { Count = 1 }, Info, null, Ct);
        await state.WriteAsync(right, new CounterState { Count = 2 }, Info, null, Ct); // would conflict if the ids were equal
        Assert.Equal(1, (await state.ReadAsync(left, Info, Ct)).State!.Count);
        Assert.Equal(2, (await state.ReadAsync(right, Info, Ct)).State!.Count);

        var due = new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        await reminders.SaveAsync(new ActorReminder("Timer", "a/b", "c", due, null), Ct);
        await reminders.SaveAsync(new ActorReminder("Timer", "a", "b/c", due, null), Ct);
        Assert.Equal(2, (await reminders.GetAllAsync(Ct)).Count);

        await events.AppendAsync(left, 0, [Encoding.UTF8.GetBytes("1")], due, Ct);
        Assert.Equal(0, await events.GetVersionAsync(right, Ct));
        Assert.Equal(1, await events.AppendAsync(right, 0, [Encoding.UTF8.GetBytes("2")], due, Ct));
    }


    [Fact]
    public async Task Purged_Tombstones_Read_As_Nothing_And_Old_ETags_Are_Conflicts()
    {
        var time = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var provider = new DocumentDbActorStateProvider(Stores.NewDocumentStore(this.stores.NewLocation()), time);
        var key = new ActorStateKey("counter", "gone");
        var kept = new ActorStateKey("counter", "kept");

        var first = await provider.WriteAsync(key, new CounterState { Count = 1 }, Info, null, Ct);
        var tombstone = await provider.ClearAsync(key, first, Ct);
        await provider.WriteAsync(kept, new CounterState { Count = 5 }, Info, null, Ct);
        time.Advance(TimeSpan.FromDays(2));
        var recent = await provider.ClearAsync(kept, (await provider.ReadAsync(kept, Info, Ct)).ETag, Ct);

        Assert.Equal(1, await provider.PurgeTombstonesAsync(time.GetUtcNow().AddDays(-1), Ct)); // only the old one
        Assert.Equal(default, await provider.ReadAsync(key, Info, Ct));
        Assert.Equal(recent, (await provider.ReadAsync(kept, Info, Ct)).ETag);

        // the document is gone: a stale ETag is a conflict, not an InvalidOperationException from the store
        await Assert.ThrowsAsync<ActorStateConflictException>(() => provider.WriteAsync(key, new CounterState(), Info, tombstone, Ct).AsTask());

        // created again from scratch - and an ETag from before the purge still never matches
        var again = await provider.WriteAsync(key, new CounterState { Count = 9 }, Info, null, Ct);
        Assert.NotEqual(first, again);
        await Assert.ThrowsAsync<ActorStateConflictException>(() => provider.WriteAsync(key, new CounterState(), Info, first, Ct).AsTask());
        Assert.Equal(9, (await provider.ReadAsync(key, Info, Ct)).State!.Count);
    }


    [Fact]
    public async Task Appenders_That_Trim_Never_Reuse_A_Version()
    {
        // the stale-writer-after-trim race: a check that passed, then someone appended and trimmed the event away
        var location = this.stores.NewLocation();
        var a = this.stores.CreateEvents("documentdb", location);
        var b = this.stores.CreateEvents("documentdb", location);
        var key = new ActorStateKey("account", "trim", "journal");
        var granted = new ConcurrentBag<long>();

        await Task.WhenAll(Enumerable.Range(0, 16).Select(i => Task.Run(async () =>
        {
            var store = i % 2 == 0 ? a : b;
            while (true)
            {
                var version = await store.GetVersionAsync(key, Ct);
                await Task.Yield();
                try
                {
                    var now = await store.AppendAsync(key, version, [Encoding.UTF8.GetBytes(i.ToString())], DateTimeOffset.UtcNow, Ct);
                    granted.Add(now);
                    await store.TrimAsync(key, now, Ct); // keep the log empty, so a reused version cannot collide on its id
                    return;
                }
                catch (ActorStateConflictException) { }
            }
        }, Ct)));

        Assert.Equal(Enumerable.Range(1, 16).Select(x => (long)x), granted.Order());
        Assert.Equal(16, await a.GetVersionAsync(key, Ct));
    }


    [Fact]
    public async Task UseDocumentDb_With_A_Database_Provider_Is_Owned_By_The_Container()
    {
        var path = this.stores.NewLocation();
        Directory.CreateDirectory(path);
        var services = new ServiceCollection()
            .AddShinyActors(x => x.UseDocumentDb(new Shiny.DocumentDb.Sqlite.SqliteDatabaseProvider($"Data Source={Path.Combine(path, "a.db")}")));

        var registration = Assert.Single(services, x => x.ServiceType == typeof(IDocumentStore));
        Assert.True(registration.IsKeyedService);
        Assert.NotNull(registration.KeyedImplementationFactory); // created - and so disposed - by the container

        await using var provider = services.BuildServiceProvider();
        Assert.IsType<DocumentDbActorStateProvider>(provider.GetRequiredService<ActorSystem>().Options.StateProvider);
    }
}


public class JobsHardeningTests
{
    [Fact]
    public void UseBackgroundReminders_Twice_Registers_The_Job_Once()
    {
        var services = new ServiceCollection()
            .AddShinyActors(x => x.UseBackgroundReminders())
            .AddShinyActors(x => x.UseBackgroundReminders(r => r with { RunOnForeground = true }));

        Assert.Single(services, x => x.ServiceType == typeof(IJob));
        Assert.Single(services, x => x.ServiceType == typeof(ActorReminderJob));
        var registrar = (JobRegistrar)services.Single(x => x.ImplementationInstance is JobRegistrar).ImplementationInstance!;
        Assert.True(registrar.Jobs[typeof(ActorReminderJob)].RunOnForeground); // the later settings win
    }


    [Fact]
    public void UseBackgroundReminders_Works_Beside_Keyed_Services()
    {
        // keyed descriptors throw on ImplementationInstance - UseDocumentDb adds one
        var services = new ServiceCollection()
            .AddKeyedSingleton("other", new object())
            .AddShinyActors(x => x.UseBackgroundReminders())
            .AddShinyActors(x => x.UseBackgroundReminders(r => r with { RunOnForeground = true }));

        Assert.Single(services, x => x.ServiceType == typeof(ActorReminderJob));
    }


    [Fact]
    public async Task The_Job_Does_Nothing_Once_The_System_Is_Disposed()
    {
        var host = new ActorTestHost(services => services.AddSingleton(new Probe()));
        await host.SetReminderAsync<AlarmActor>("late", host.Time.GetUtcNow().AddMinutes(1));
        var store = host.ReminderStore;
        var system = host.System;
        await host.DisposeAsync();

        host.Time.Advance(TimeSpan.FromMinutes(5));
        await new ActorReminderJob(system, NullLogger<ActorReminderJob>.Instance).Run(Ct);

        // not delivered, not counted as a failure and rescheduled - left as it was for the next process
        var reminder = Assert.Single(await store.GetAllAsync(Ct));
        Assert.Equal(new DateTimeOffset(2026, 1, 1, 0, 1, 0, TimeSpan.Zero), reminder.DueAt);
    }
}


public class NotificationHardeningTests
{
    static (ActorTestHost Host, OsNotifications Os) NewHost(Action<ReminderNotificationOptions>? configure = null)
    {
        ActorTestHost? host = null;
        var os = new OsNotifications(() => host!.Time.GetUtcNow());
        host = new ActorTestHost(
            services => services.AddSingleton(new Probe()).AddSingleton<INotificationManager>(os),
            actors => actors.UseReminderNotifications(configure)
        );
        return (host, os);
    }


    [Fact]
    public async Task A_Shown_Notification_Survives_Its_Reminder_Firing_In_Process()
    {
        var (host, os) = NewHost();
        await using var _ = host;

        await host.Get<IAlarm>().SetWithAlert("once", TimeSpan.FromMinutes(5), null, "Once");
        await host.Get<IAlarm>().SetWithAlert("water", TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(5), "Water");
        await host.AdvanceAsync(TimeSpan.FromMinutes(5), step: TimeSpan.FromMinutes(1)); // both shown by the OS, then fired in-process

        Assert.Equal(["Once", "Water"], os.Delivered.Select(x => x.Title).Order());
        Assert.All(os.Pending, x => Assert.Equal("Water", x.Title)); // the one-shot is done; the repeating one moved on
    }


    [Fact]
    public async Task Repeating_Reminders_Schedule_Several_Occurrences_And_Top_Them_Up()
    {
        var (host, os) = NewHost(o => o.UpcomingOccurrences = 4);
        await using var _ = host;
        var start = host.Time.GetUtcNow();

        await host.Get<IAlarm>().SetWithAlert("water", TimeSpan.FromMinutes(10), TimeSpan.FromMinutes(10), "Water");
        Assert.Equal([10, 20, 30, 40], os.Pending.Select(x => (int)(x.ScheduleDate!.Value - start).TotalMinutes).Order());

        await host.AdvanceAsync(TimeSpan.FromMinutes(20), step: TimeSpan.FromMinutes(1));
        Assert.Equal([30, 40, 50, 60], os.Pending.Select(x => (int)(x.ScheduleDate!.Value - start).TotalMinutes).Order());
        Assert.Equal(2, os.Delivered.Count);
        Assert.Equal(4, os.Sends - 2); // occurrences already pending were left alone, only the new ones sent
    }


    [Fact]
    public async Task Cancelling_A_Reminder_Cancels_Only_What_Is_Still_Pending()
    {
        var (host, os) = NewHost();
        await using var _ = host;

        await host.Get<IAlarm>().SetWithAlert("water", TimeSpan.FromMinutes(5), TimeSpan.FromMinutes(5), "Water");
        await host.AdvanceAsync(TimeSpan.FromMinutes(5), step: TimeSpan.FromMinutes(1)); // the OS shows the first; it fires in-process too

        await host.Get<IAlarm>().Cancel("water");
        Assert.Empty(os.Pending);
        Assert.Single(os.Delivered);
    }


    [Fact]
    public async Task A_Tap_Is_Delivered_To_The_Actor()
    {
        var (host, os) = NewHost();
        await using var _ = host;
        var tapDelegate = host.Services.GetServices<INotificationDelegate>().OfType<ReminderNotificationTapDelegate>().Single();

        var notification = new Notification
        {
            Payload = new Dictionary<string, string>
            {
                [ReminderNotificationObserver.PayloadActor] = "Shiny.Actors.Tests.TappableActor",
                [ReminderNotificationObserver.PayloadActorId] = "me",
                [ReminderNotificationObserver.PayloadReminder] = "standup",
                [ReminderNotificationObserver.PayloadDueAt] = "2026-01-01T09:30:00.0000000+00:00"
            }
        };
        await tapDelegate.OnEntry(new NotificationResponse(notification, null, null));
        await tapDelegate.OnEntry(new NotificationResponse(notification, "snooze", null));
        await tapDelegate.OnEntry(new NotificationResponse(new Notification { Title = "not ours" }, null, null));

        Assert.Equal(["standup:tap:09:30", "standup:snooze:09:30"], await host.Get<ITappable>("me").Taps());
    }


    /// <summary>Behaves like iOS: pending until due, then delivered; Cancel(id) removes both.</summary>
    sealed class OsNotifications(Func<DateTimeOffset> now) : INotificationManager
    {
        readonly Dictionary<int, Notification> pending = [];
        readonly List<Notification> delivered = [];

        public int Sends { get; private set; }

        public IReadOnlyList<Notification> Pending
        {
            get { lock (this.pending) { this.DeliverDue(now()); return [.. this.pending.Values]; } }
        }

        public IReadOnlyList<Notification> Delivered
        {
            get { lock (this.pending) { this.DeliverDue(now()); return [.. this.delivered]; } }
        }

        public void DeliverDue(DateTimeOffset at)
        {
            lock (this.pending)
            {
                foreach (var due in this.pending.Values.Where(x => x.ScheduleDate <= at).ToList())
                {
                    this.pending.Remove(due.Id);
                    this.delivered.Add(due);
                }
            }
        }

        public Task Send(Notification notification)
        {
            lock (this.pending)
            {
                this.Sends++;
                this.pending[notification.Id] = notification;
            }
            return Task.CompletedTask;
        }

        public Task Cancel(int id)
        {
            lock (this.pending)
            {
                this.pending.Remove(id);
                this.delivered.RemoveAll(x => x.Id == id);
            }
            return Task.CompletedTask;
        }

        public Task Cancel(CancelScope cancelScope = CancelScope.All) => throw new NotSupportedException();
        public Task<IList<Notification>> GetPendingNotifications() => Task.FromResult<IList<Notification>>([.. this.Pending]);
        public Task<Notification>? GetNotification(int notificationId) => null;
        public Task<AccessState> RequestAccess(AccessRequestFlags flags = AccessRequestFlags.Notification) => Task.FromResult(AccessState.Available);
        public Task<AccessState> GetCurrentAccess(AccessRequestFlags flags = AccessRequestFlags.Notification) => Task.FromResult(AccessState.Available);
        public void AddChannel(Channel channel) { }
        public void RemoveChannel(string channelId) { }
        public void ClearChannels() { }
        public Channel? GetChannel(string channelId) => null;
        public IList<Channel> GetChannels() => [];
    }
}


public class TestHostHardeningTests : IDisposable
{
    readonly Stores stores = new();
    public void Dispose() => this.stores.Dispose();


    [Fact]
    public async Task A_Store_Chosen_By_The_Test_Is_Used_And_Inspected()
    {
        await using var host = new ActorTestHost(
            services => services.AddSingleton(new Probe()),
            actors => actors.UseStateProvider<RecordingProvider>()
        );

        var provider = Assert.IsType<RecordingProvider>(host.StateStore);
        await host.SetStateAsync<CounterActor, CounterState>(new CounterState { Count = 41 });
        Assert.Equal(42, await host.Get<ICounter>().Increment());
        await host.DeactivateAllAsync();

        Assert.Equal(42, (await host.GetStateAsync<CounterActor, CounterState>())!.Count);
        Assert.True(provider.Writes >= 2);
    }


    [Fact]
    public async Task UseDocumentDb_In_A_Test_Is_What_The_Helpers_Read()
    {
        var store = Stores.NewDocumentStore(this.stores.NewLocation());
        await using var host = new ActorTestHost(services => services.AddSingleton(new Probe()), actors => actors.UseDocumentDb(store));

        await host.Get<IAlarm>().Set("later", TimeSpan.FromHours(1), null);
        await host.Get<ITagLog>().Add("x");
        Assert.IsType<DocumentDbActorStateProvider>(host.StateStore);
        Assert.Single(await new DocumentDbActorReminderStore(store).GetAllAsync(Ct));
        Assert.Single(await host.GetRemindersAsync<AlarmActor>());
        Assert.Equal(["x"], (await host.GetEventsAsync<TagLogActor, TagAdded>()).Select(x => x.Tag));
    }


    [Fact]
    public async Task Seeded_Versioned_State_Carries_Its_Stamp()
    {
        await using var host = new ActorTestHost(services => services.AddSingleton(new Probe()));
        await host.SetStateAsync<PersonActor, Person>(new Person { First = "Ada", Last = "Lovelace" });

        var raw = await host.StateStore.ReadAsync(new ActorStateKey("Shiny.Actors.Tests.PersonActor", ActorTestHost.DefaultId), TestJson.Default.JsonObject, Ct);
        Assert.Equal(2, raw.State!["$v"]!.GetValue<int>());
        Assert.Equal("Ada Lovelace", await host.Get<IPerson>().FullName()); // read as version 2 - no migration asked for
        Assert.Equal("Ada", (await host.GetStateAsync<PersonActor, Person>())!.First);
    }


    [Fact]
    public async Task Reminders_And_Events_Can_Be_Seeded()
    {
        await using var host = new ActorTestHost(services => services.AddSingleton(new Probe()));
        await host.SetReminderAsync<AlarmActor>("seeded", host.Time.GetUtcNow().AddMinutes(5));
        Assert.Equal(["seeded"], (await host.GetRemindersAsync<AlarmActor>()).Select(x => x.Name));

        await host.AdvanceAsync(TimeSpan.FromMinutes(5));
        Assert.Equal(["seeded"], await host.Get<IAlarm>().Rings());

        Assert.Equal(2, await host.AppendEventsAsync<TagLogActor, TagAdded>([new("a"), new("b")], "log"));
        Assert.Equal(["a", "b"], await host.Get<ITagLog>("log").Tags()); // TagAdded is [StateVersion(2)] - stamped, so it reads back
        Assert.Equal(["a", "b"], (await host.GetEventsAsync<TagLogActor, TagAdded>("log")).Select(x => x.Tag));
    }


    sealed class RecordingProvider : IActorStateProvider
    {
        readonly InMemoryActorStateProvider inner = new();
        int writes;
        public int Writes => Volatile.Read(ref this.writes);

        public ValueTask<StoredState<TState>> ReadAsync<TState>(ActorStateKey key, JsonTypeInfo<TState> typeInfo, CancellationToken cancellationToken) where TState : class
            => this.inner.ReadAsync(key, typeInfo, cancellationToken);

        public ValueTask<string> WriteAsync<TState>(ActorStateKey key, TState state, JsonTypeInfo<TState> typeInfo, string? etag, CancellationToken cancellationToken) where TState : class
        {
            Interlocked.Increment(ref this.writes);
            return this.inner.WriteAsync(key, state, typeInfo, etag, cancellationToken);
        }

        public ValueTask<string?> ClearAsync(ActorStateKey key, string? etag, CancellationToken cancellationToken)
            => this.inner.ClearAsync(key, etag, cancellationToken);
    }
}
