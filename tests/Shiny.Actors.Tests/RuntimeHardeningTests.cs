using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;
using Shiny.Actors.Testing;
using static Shiny.Actors.Tests.TestHelpers;

namespace Shiny.Actors.Tests;


public class RuntimeHardeningTests
{
    [Fact]
    public async Task Deactivating_With_Subscriptions_Still_Runs_OnDeactivate()
    {
        var (actors, probe, _) = Create();
        var listener = actors.Get<IWatcher>("w");
        await listener.Watch("one");
        await listener.Watch("two"); // two: disposing one used to break the loop over the rest

        await actors.DeactivateAsync<IWatcher>("w");

        Assert.Contains("deactivate:w", probe.Events);
        await actors.GetStream<Note>("one").PublishAsync(new Note("late"), Ct);
        await Task.Delay(50, Ct);
        Assert.DoesNotContain(probe.Events, e => e == "heard:late");
    }


    [Fact]
    public async Task Events_Raised_During_An_Interleaved_Confirm_Are_Kept()
    {
        var store = new BlockingEventStore();
        var (actors, _, _) = Create(o => o.EventStore = store);
        var journal = actors.Get<IInterleavedJournal>("j");

        var first = journal.AddAndConfirm("a");      // its append blocks
        await store.Blocked.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        var second = journal.AddAndConfirm("b");     // [Reentrant]: raises while the first append is in flight
        await Task.Delay(50, Ct);
        store.Release.SetResult();
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5), Ct);

        await actors.DeactivateAsync<IInterleavedJournal>("j");
        Assert.Equal(["a", "b"], await actors.Get<IInterleavedJournal>("j").Tags());
    }


    [Fact]
    public async Task A_Bounded_Mailbox_Makes_Callers_Wait()
    {
        var (actors, probe, _) = Create(o => o.MailboxCapacity = 1);
        var actor = actors.Get<IBackPressure>("bp");

        var holding = actor.Hold();
        await probe.Holding.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);

        await actor.Note("queued").AsTask().WaitAsync(TimeSpan.FromSeconds(5), Ct);   // the one slot
        var waiting = actor.Note("waits").AsTask();
        await Task.Delay(100, Ct);
        Assert.False(waiting.IsCompleted, "a full mailbox lets the caller through");

        probe.Released.SetResult();
        await waiting.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await holding.WaitAsync(TimeSpan.FromSeconds(5), Ct);
    }


    [Fact]
    public async Task A_Call_Back_Into_A_Running_Turn_Is_Not_Held_By_A_Full_Mailbox()
    {
        var (actors, probe, _) = Create(o => o.MailboxCapacity = 1);
        var shelf = actors.Get<IShelf>("full");

        var reading = shelf.ReadViaFriend("full-friend");  // read-only, waits for Released, then friend calls Peek back
        await probe.Holding.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        var first = shelf.Put("x");                        // takes the one slot, queued behind the reader
        var second = shelf.Put("y");                       // waits for room
        await Task.Delay(50, Ct);
        Assert.False(second.IsCompleted);
        probe.Released.SetResult();

        // the call back used to wait for room behind the puts, which waited on the reader, which waited on it
        Assert.Equal("empty", await reading.WaitAsync(TimeSpan.FromSeconds(5), Ct));
        await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(5), Ct);
    }


    [Fact]
    public async Task A_Snapshot_Never_Includes_Events_That_Are_Not_In_The_Log()
    {
        var store = new BlockingEventStore { FailSecondAppend = true };
        var (actors, _, _) = Create(o => o.EventStore = store);
        var journal = actors.Get<ISnapshottingJournal>("snap");

        var first = journal.AddAndConfirm("a");      // its append blocks
        await store.Blocked.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        var second = journal.AddAndConfirm("b");     // [Reentrant]: raises "b" while the first append is in flight
        await Task.Delay(50, Ct);
        store.Release.SetResult();
        await first.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await Assert.ThrowsAsync<IOException>(() => second.WaitAsync(TimeSpan.FromSeconds(5), Ct)); // "b" never reaches the log

        await actors.DeactivateAsync<ISnapshottingJournal>("snap");

        // the snapshot after the first append used to hold "b" already, so it came back from nowhere
        Assert.Equal(["a"], await actors.Get<ISnapshottingJournal>("snap").Tags());
    }


    [Fact]
    public async Task Old_Activation_Failures_Are_Forgotten()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 10, 1, 9, 0, 0, TimeSpan.Zero));
        var (actors, probe, _) = Create(o =>
        {
            o.TimeProvider = time;
            o.ActivationRetryBackoff = TimeSpan.FromMinutes(1);
        });
        probe.ActivationFailuresLeft = 10;
        var flaky = actors.Get<IFlaky>("old");

        await Assert.ThrowsAsync<InvalidOperationException>(() => flaky.Hello());
        await WaitUntil(() => actors.ActivationCount == 0);
        await Assert.ThrowsAsync<InvalidOperationException>(() => flaky.Hello()); // the second failure starts the backoff
        await WaitUntil(() => actors.ActivationCount == 0);

        time.Advance(TimeSpan.FromMinutes(65)); // past twice the longest backoff - the idle sweep forgets the failures
        await Assert.ThrowsAsync<InvalidOperationException>(() => flaky.Hello());
        await WaitUntil(() => actors.ActivationCount == 0);
        await Assert.ThrowsAsync<InvalidOperationException>(() => flaky.Hello()); // a first failure again: retried

        Assert.Equal(6, Volatile.Read(ref probe.ActivationFailuresLeft)); // constructed four times
    }


    [Fact]
    public async Task A_Reminder_Observer_Can_Change_Reminders()
    {
        var observer = new ChainingObserver();
        var (actors, _, _) = Create(o => o.AddReminderObserver(observer));
        observer.Actors = actors;

        // the observer registers "second" on another actor while it is told about "first" - it used to wait for the
        // reminder lock its own notification was holding
        await actors.Get<IReminderChain>("one").Add("first").WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal(["first", "second"], observer.Heard.Order());
    }


    [Fact]
    public async Task The_File_Store_Keeps_A_Bounded_Number_Of_Lock_Files()
    {
        var root = Path.Combine(Path.GetTempPath(), "shiny-actors-" + Guid.NewGuid().ToString("N"));
        try
        {
            var provider = new FileActorStateProvider(root);
            for (var i = 0; i < 300; i++)
            {
                var key = new ActorStateKey("locks", "id" + i);
                var etag = await provider.WriteAsync(key, new CounterState { Count = i }, TestJson.Default.CounterState, null, Ct);
                await provider.ClearAsync(key, etag, Ct);
            }

            Assert.InRange(Directory.GetFiles(Path.Combine(root, "locks", ".locks")).Length, 1, 256);
        }
        finally
        {
            Directory.Delete(root, recursive: true);
        }
    }


    [Fact]
    public async Task A_Read_Only_Call_Back_Into_A_Reader_Overtakes_A_Waiting_Writer()
    {
        var (actors, probe, _) = Create();
        var shelf = actors.Get<IShelf>("s");

        var reading = shelf.ReadViaFriend("friend");   // read-only, waits for Released, then friend calls Peek back
        await probe.Holding.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        var writing = shelf.Put("x");                  // exclusive: queued behind the reader
        await Task.Delay(50, Ct);
        probe.Released.SetResult();

        // the call back used to queue behind the writer, which waited on the reader, which waited on it
        Assert.Equal("empty", await reading.WaitAsync(TimeSpan.FromSeconds(5), Ct));
        await writing.WaitAsync(TimeSpan.FromSeconds(5), Ct);
    }


    [Fact]
    public async Task Calling_Back_Into_A_Reentrant_Actor_From_OnActivate_Throws_Instead_Of_Hanging()
    {
        var (actors, _, _) = Create();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(
            () => actors.Get<IEagerReentrant>("e").Hello().WaitAsync(TimeSpan.FromSeconds(5), Ct)
        );
        Assert.IsType<ActorDeadlockException>(ex.InnerException);
    }


    [Fact]
    public async Task Stream_Events_For_A_Deactivating_Actor_Are_Not_Handed_To_The_Next_Activation()
    {
        var (actors, probe, _) = Create();
        var watcher = actors.Get<IWatcher>("handover");
        await watcher.Watch("news");

        var busy = watcher.Busy(150);
        await Task.Delay(30, Ct);
        var stopping = actors.DeactivateAsync<IWatcher>("handover");
        await Task.Delay(30, Ct);
        await actors.GetStream<Note>("news").PublishAsync(new Note("during"), Ct); // set aside while stopping

        await busy.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await stopping.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await Task.Delay(50, Ct);

        // it used to bring the actor back and run the old instance's handler
        Assert.Single(probe.Events, e => e == "activate:handover");
        Assert.DoesNotContain("heard:during", probe.Events);
    }


    [Fact]
    public async Task A_Call_That_Takes_Too_Long_Times_Out_And_Is_Cancelled()
    {
        var (actors, probe, _) = Create(o => o.CallTimeout = TimeSpan.FromMilliseconds(100));

        await Assert.ThrowsAsync<TimeoutException>(() => actors.Get<IBackPressure>("slow").WaitForCancel(Ct));
        await Eventually(() => Task.FromResult(probe.Events.Contains("cancelled")), x => x, "the call's token is cancelled");
    }


    [Fact]
    public async Task An_Actor_That_Keeps_Failing_To_Activate_Fails_Fast()
    {
        var (actors, probe, _) = Create(o => o.ActivationRetryBackoff = TimeSpan.FromMinutes(10));
        probe.ActivationFailuresLeft = 5;
        var flaky = actors.Get<IFlaky>("ff");

        await Assert.ThrowsAsync<InvalidOperationException>(() => flaky.Hello());
        await WaitUntil(() => actors.ActivationCount == 0);
        await Assert.ThrowsAsync<InvalidOperationException>(() => flaky.Hello()); // retried - the second failure starts the backoff
        await WaitUntil(() => actors.ActivationCount == 0);

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => flaky.Hello());
        Assert.IsType<IOException>(ex.InnerException);
        Assert.Equal(3, Volatile.Read(ref probe.ActivationFailuresLeft)); // not constructed a third time
    }


    [Fact]
    public async Task Failed_One_Way_Calls_Reach_The_Dead_Letter_Observers()
    {
        var letters = new DeadLetters();
        var (actors, _, _) = Create(o => o.AddDeadLetterObserver(letters));

        await actors.Get<IBackPressure>("dl").Explode("boom");

        var letter = await letters.Received.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal("dl", letter.ActorId);
        Assert.Equal("Explode", letter.Label);
        Assert.Equal("boom", Assert.Single(letter.Arguments!));
        Assert.IsType<InvalidOperationException>(letter.Exception);
    }


    [Fact]
    public async Task A_Stuck_OnDeactivate_Does_Not_Hold_Up_Shutdown()
    {
        var (actors, _, _) = Create(o => o.DeactivationTimeout = TimeSpan.FromMilliseconds(50));
        await actors.Get<IStubborn>("s").Ping();

        await actors.DeactivateAsync<IStubborn>("s").WaitAsync(TimeSpan.FromSeconds(5), Ct);
        Assert.Equal(0, actors.ActivationCount);
    }


    [Fact]
    public async Task A_Failing_Reminder_Retries_Without_Rescheduling_Observers()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 10, 1, 9, 0, 0, TimeSpan.Zero));
        var observer = new CountingObserver();
        var (actors, _, _) = Create(o =>
        {
            o.TimeProvider = time;
            o.AddReminderObserver(observer);
        });

        await actors.Get<IBackPressure>("r").Remind();
        await Eventually(() => Task.FromResult(observer.Scheduled), c => c == 1, "the reminder is scheduled");

        time.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(0, await actors.RunDueRemindersAsync(cancellationToken: Ct)); // its handler throws
        time.Advance(TimeSpan.FromMinutes(1));
        await actors.RunDueRemindersAsync(cancellationToken: Ct);

        Assert.Equal(1, observer.Scheduled); // each retry used to look like a new schedule
    }


    [Fact]
    public async Task Startup_Catch_Up_Does_Not_Reschedule_A_Reminder_Registered_Meanwhile()
    {
        var store = new GatedReminderStore(new ActorReminder("Elsewhere", "stored", "old", new DateTimeOffset(2030, 1, 1, 0, 0, 0, TimeSpan.Zero), null));
        var observer = new CountingObserver();
        await using var host = new ActorTestHost(
            services => services.AddSingleton(new Probe()),
            actors => actors.Configure(o =>
            {
                o.ReminderStore = store;
                o.AddReminderObserver(observer);
            })
        );

        // the table load holds the reminder gate - the registration queues behind it, ahead of startup's catch-up
        var remind = host.Get<IBackPressure>("new").Remind();
        await store.Loading.Task.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await Task.Delay(100, Ct);
        store.Release.SetResult();

        await remind.WaitAsync(TimeSpan.FromSeconds(5), Ct);
        await host.WaitForQuietAsync();

        Assert.Equal(1, observer.ScheduledFor("stored")); // caught up: it came from the store
        Assert.Equal(1, observer.ScheduledFor("new"));    // already told when it was registered
    }


    [Fact]
    public async Task A_Durable_Stream_Delivers_Even_When_Trimming_Fails()
    {
        var (actors, _, _) = Create(o =>
        {
            o.EventStore = new BlockingEventStore { FailTrim = true };
            o.AddDurableStream<Note>(retain: 1);
        });

        var heard = new ConcurrentQueue<string>();
        using var _ = actors.GetStream<Note>("trim").Subscribe((n, _) => { heard.Enqueue(n.Text); return default; });
        foreach (var text in new[] { "1", "2", "3" })
            await actors.GetStream<Note>("trim").PublishAsync(new Note(text), Ct);

        await Eventually(() => Task.FromResult(heard.Count), c => c == 3, "every event is delivered");
    }


    static async Task WaitUntil(Func<bool> condition)
        => await Eventually(() => Task.FromResult(condition()), x => x, "the condition holds");


    sealed class DeadLetters : IActorDeadLetterObserver
    {
        public TaskCompletionSource<ActorDeadLetter> Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask OnDeadLetterAsync(ActorDeadLetter letter, CancellationToken cancellationToken)
        {
            this.Received.TrySetResult(letter);
            return default;
        }
    }


    sealed class ChainingObserver : IActorReminderObserver
    {
        public IActorSystem? Actors { get; set; }
        public ConcurrentQueue<string> Heard { get; } = new();

        public async ValueTask OnScheduledAsync(ActorReminder reminder, CancellationToken cancellationToken)
        {
            this.Heard.Enqueue(reminder.Name);
            if (reminder.Name == "first")
                await this.Actors!.Get<IReminderChain>("two").Add("second").WaitAsync(TimeSpan.FromSeconds(5), cancellationToken);
        }

        public ValueTask OnRemovedAsync(ActorReminder reminder, CancellationToken cancellationToken) => default;
    }


    sealed class CountingObserver : IActorReminderObserver
    {
        readonly ConcurrentDictionary<string, int> byActor = new();
        int scheduled;
        public int Scheduled => Volatile.Read(ref this.scheduled);
        public int ScheduledFor(string actorId) => this.byActor.GetValueOrDefault(actorId);

        public ValueTask OnScheduledAsync(ActorReminder reminder, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref this.scheduled);
            this.byActor.AddOrUpdate(reminder.ActorId, 1, (_, c) => c + 1);
            return default;
        }

        public ValueTask OnRemovedAsync(ActorReminder reminder, CancellationToken cancellationToken) => default;
    }


    /// <summary>In-memory, seeded - and the first load waits for <see cref="Release"/>.</summary>
    sealed class GatedReminderStore(params ActorReminder[] seed) : IActorReminderStore
    {
        readonly InMemoryActorReminderStore inner = new();
        int loads;

        public TaskCompletionSource Loading { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public async ValueTask<IReadOnlyList<ActorReminder>> GetAllAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Increment(ref this.loads) == 1)
            {
                foreach (var reminder in seed)
                    await this.inner.SaveAsync(reminder, cancellationToken);

                this.Loading.SetResult();
                await this.Release.Task.WaitAsync(cancellationToken);
            }
            return await this.inner.GetAllAsync(cancellationToken);
        }

        public ValueTask SaveAsync(ActorReminder reminder, CancellationToken cancellationToken) => this.inner.SaveAsync(reminder, cancellationToken);
        public ValueTask RemoveAsync(ActorReminder reminder, CancellationToken cancellationToken) => this.inner.RemoveAsync(reminder, cancellationToken);
    }


    /// <summary>In-memory, but the first append waits for <see cref="Release"/> - and trimming can be made to fail.</summary>
    sealed class BlockingEventStore : IActorEventStore
    {
        readonly InMemoryActorEventStore inner = new();
        int appends;

        public TaskCompletionSource Blocked { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public bool FailTrim { get; init; }
        public bool FailSecondAppend { get; init; }

        public IAsyncEnumerable<StoredEvent> ReadAsync(ActorStateKey key, long afterVersion, CancellationToken cancellationToken)
            => this.inner.ReadAsync(key, afterVersion, cancellationToken);

        public async ValueTask<long> AppendAsync(ActorStateKey key, long expectedVersion, IReadOnlyList<ReadOnlyMemory<byte>> events, DateTimeOffset timestamp, CancellationToken cancellationToken)
        {
            var append = this.FailTrim ? 0 : Interlocked.Increment(ref this.appends);
            if (append == 1)
            {
                this.Blocked.TrySetResult();
                await this.Release.Task.ConfigureAwait(false);
            }
            if (append == 2 && this.FailSecondAppend)
                throw new IOException("disk full");
            return await this.inner.AppendAsync(key, expectedVersion, events, timestamp, cancellationToken).ConfigureAwait(false);
        }

        public ValueTask<long> GetVersionAsync(ActorStateKey key, CancellationToken cancellationToken)
            => this.inner.GetVersionAsync(key, cancellationToken);

        public ValueTask TrimAsync(ActorStateKey key, long throughVersion, CancellationToken cancellationToken)
            => this.FailTrim ? throw new IOException("file in use") : this.inner.TrimAsync(key, throughVersion, cancellationToken);
    }
}


public interface IWatcher : IActor
{
    Task Watch(string streamKey);
    Task Busy(int milliseconds);
}


public class WatcherActor(Probe probe) : Actor, IWatcher
{
    public Task Watch(string streamKey)
    {
        this.Actors.GetStream<Note>(streamKey).Subscribe((note, _) =>
        {
            probe.Log("heard:" + note.Text);
            return default;
        });
        return Task.CompletedTask;
    }

    public Task Busy(int milliseconds) => Task.Delay(milliseconds);

    protected override ValueTask OnActivateAsync(CancellationToken cancellationToken)
    {
        probe.Log("activate:" + this.Id);
        return default;
    }

    protected override ValueTask OnDeactivateAsync(DeactivationReason reason, CancellationToken cancellationToken)
    {
        probe.Log("deactivate:" + this.Id);
        return default;
    }
}


public interface IInterleavedJournal : IActor
{
    Task AddAndConfirm(string tag);
    Task<string[]> Tags();
}


[Reentrant]
public class InterleavedJournalActor : JournaledActor<TagState, TagAdded>, IInterleavedJournal
{
    protected override void Apply(TagState state, TagAdded @event) => state.Tags.Add(@event.Tag);

    public async Task AddAndConfirm(string tag)
    {
        this.RaiseEvent(new TagAdded(tag));
        await this.ConfirmEventsAsync();
    }

    public Task<string[]> Tags() => Task.FromResult(this.State.Tags.ToArray());
}


public interface ISnapshottingJournal : IActor
{
    Task AddAndConfirm(string tag);
    Task<string[]> Tags();
}


[Reentrant]
public class SnapshottingJournalActor : JournaledActor<TagState, TagAdded>, ISnapshottingJournal
{
    protected override int SnapshotEvery => 1;

    protected override void Apply(TagState state, TagAdded @event) => state.Tags.Add(@event.Tag);

    public async Task AddAndConfirm(string tag)
    {
        this.RaiseEvent(new TagAdded(tag));
        await this.ConfirmEventsAsync();
    }

    public Task<string[]> Tags() => Task.FromResult(this.State.Tags.ToArray());
}


public interface IReminderChain : IActor
{
    Task Add(string name);
}


public class ReminderChainActor : Actor, IReminderChain, IRemindable
{
    public Task Add(string name) => this.RegisterReminderAsync(name, TimeSpan.FromHours(1)).AsTask();

    public ValueTask ReceiveReminderAsync(ReminderTick tick, CancellationToken cancellationToken) => default;
}


public interface IBackPressure : IActor
{
    Task Hold();
    [OneWay] ValueTask Note(string text);
    [OneWay] ValueTask Explode(string why);
    Task WaitForCancel(CancellationToken cancellationToken = default);
    Task Remind();
}


public class BackPressureActor(Probe probe) : Actor, IBackPressure, IRemindable
{
    public async Task Hold()
    {
        probe.Holding.TrySetResult();
        await probe.Released.Task;
    }

    public ValueTask Note(string text)
    {
        probe.Log("note:" + text);
        return default;
    }

    public ValueTask Explode(string why) => throw new InvalidOperationException(why);

    public async Task WaitForCancel(CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(Timeout.Infinite, cancellationToken);
        }
        catch (OperationCanceledException)
        {
            probe.Log("cancelled");
            throw;
        }
    }

    public Task Remind() => this.RegisterReminderAsync("fail", TimeSpan.FromMinutes(1)).AsTask();

    public ValueTask ReceiveReminderAsync(ReminderTick tick, CancellationToken cancellationToken)
        => throw new InvalidOperationException("reminder handler broken");
}


public interface IShelf : IActor
{
    [ReadOnly] Task<string> ReadViaFriend(string friend);
    [ReadOnly] Task<string> Peek();
    Task Put(string item);
}


public class ShelfActor(Probe probe) : Actor, IShelf
{
    string? item;

    public async Task<string> ReadViaFriend(string friend)
    {
        probe.Holding.TrySetResult();
        await probe.Released.Task;
        return await this.Actors.Get<IShelfFriend>(friend).PeekAt(this.Id);
    }

    public Task<string> Peek() => Task.FromResult(this.item ?? "empty");

    public Task Put(string item)
    {
        this.item = item;
        return Task.CompletedTask;
    }
}


public interface IShelfFriend : IActor
{
    Task<string> PeekAt(string shelf);
}


public class ShelfFriendActor : Actor, IShelfFriend
{
    public Task<string> PeekAt(string shelf) => this.Actors.Get<IShelf>(shelf).Peek();
}


public interface IEagerReentrant : IActor
{
    Task<string> Hello();
}


[Reentrant]
public class EagerReentrantActor : Actor, IEagerReentrant
{
    protected override async ValueTask OnActivateAsync(CancellationToken cancellationToken)
        => await this.Actors.Get<IEchoBack>("echo").CallHello(this.Id);

    public Task<string> Hello() => Task.FromResult("hello");
}


public interface IEchoBack : IActor
{
    Task<string> CallHello(string id);
}


public class EchoBackActor : Actor, IEchoBack
{
    public Task<string> CallHello(string id) => this.Actors.Get<IEagerReentrant>(id).Hello();
}


public interface IStubborn : IActor
{
    Task Ping();
}


public class StubbornActor : Actor, IStubborn
{
    public Task Ping() => Task.CompletedTask;

    protected override async ValueTask OnDeactivateAsync(DeactivationReason reason, CancellationToken cancellationToken)
        => await Task.Delay(Timeout.Infinite, CancellationToken.None); // ignores its token
}
