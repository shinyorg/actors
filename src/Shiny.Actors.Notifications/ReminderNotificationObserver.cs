using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Microsoft.Extensions.Logging;
using Shiny.Notifications;

namespace Shiny.Actors.Notifications;


/// <summary>
/// Keeps OS-scheduled local notifications in line with every reminder that carries a <see cref="ReminderNotification"/>:
/// scheduled for its due time (and, for a repeating reminder, the next few occurrences), moved when the reminder
/// advances, cancelled when it goes away. The OS shows them on time whether or not the app is running.
/// </summary>
/// <remarks>
/// <para>Each occurrence is its own notification. Only notifications still pending are ever cancelled - one the OS
/// already showed stays in Notification Center until the user deals with it, even when the reminder then fires in-process.</para>
/// <para>A repeating reminder schedules <see cref="ReminderNotificationOptions.UpcomingOccurrences"/> occurrences
/// ahead, topped up each time the app runs the reminder (foreground, or a Shiny.Actors.Jobs background run).</para>
/// <para>The notification's payload carries <see cref="PayloadActor"/>, <see cref="PayloadActorId"/>,
/// <see cref="PayloadReminder"/> and <see cref="PayloadDueAt"/>; a tap is routed to an actor implementing
/// <see cref="IReminderNotificationHandler"/>.</para>
/// </remarks>
public sealed class ReminderNotificationObserver(
    INotificationManager notifications,
    ReminderNotificationOptions? options = null,
    TimeProvider? timeProvider = null,
    ILogger<ReminderNotificationObserver>? logger = null
) : IActorReminderObserver
{
    public const string PayloadActor = "shiny.actors.actor";
    public const string PayloadActorId = "shiny.actors.id";
    public const string PayloadReminder = "shiny.actors.reminder";
    public const string PayloadDueAt = "shiny.actors.due";

    readonly TimeProvider time = timeProvider ?? TimeProvider.System;
    readonly int upcoming = Math.Max(1, options?.UpcomingOccurrences ?? ReminderNotificationOptions.DefaultUpcomingOccurrences);
    readonly SemaphoreSlim gate = new(1, 1); // reschedules of one reminder must not interleave their list-then-change


    public async ValueTask OnScheduledAsync(ActorReminder reminder, CancellationToken cancellationToken)
    {
        await this.gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var pending = await this.PendingForAsync(reminder).ConfigureAwait(false);
            var wanted = this.Occurrences(reminder).ToDictionary(x => NotificationId(reminder with { DueAt = x }));

            // pending ones for occurrences no longer wanted (moved, notification removed) go; delivered ones are never touched
            foreach (var stale in pending.Where(x => !wanted.ContainsKey(x.Id) || !Matches(x, reminder.Notification!)))
                await notifications.Cancel(stale.Id).ConfigureAwait(false);

            var kept = pending.Where(x => wanted.ContainsKey(x.Id) && Matches(x, reminder.Notification!)).Select(x => x.Id).ToHashSet();
            foreach (var (id, dueAt) in wanted)
            {
                if (kept.Contains(id))
                    continue;

                await notifications.Send(Build(reminder, id, dueAt)).ConfigureAwait(false);
                logger?.LogDebug("Scheduled notification {Id} for reminder {Reminder} at {DueAt}", id, reminder.Name, dueAt);
            }
        }
        finally
        {
            this.gate.Release();
        }
    }


    public async ValueTask OnRemovedAsync(ActorReminder reminder, CancellationToken cancellationToken)
    {
        await this.gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            foreach (var notification in await this.PendingForAsync(reminder).ConfigureAwait(false))
                await notifications.Cancel(notification.Id).ConfigureAwait(false);
        }
        finally
        {
            this.gate.Release();
        }
    }


    /// <summary>A stable id per occurrence (actor, id, reminder, due time) - the same occurrence always maps to the same notification.</summary>
    public static int NotificationId(ActorReminder reminder)
    {
        var due = reminder.DueAt.UtcTicks.ToString(CultureInfo.InvariantCulture);
        var hash = SHA256.HashData(Encoding.UTF8.GetBytes($"{reminder.ActorName}\n{reminder.ActorId}\n{reminder.Name}\n{due}"));
        return (BitConverter.ToInt32(hash, 0) & 0x7FFFFFFF) | 1; // positive, never 0 (0 means "assign one")
    }


    // past due means it's firing in-process right now (or at startup) - a notification for it would be stale
    IEnumerable<DateTimeOffset> Occurrences(ActorReminder reminder)
    {
        if (reminder.Notification is null)
            yield break;

        var now = this.time.GetUtcNow();
        var due = reminder.DueAt;
        var count = reminder.Period is { } period && period > TimeSpan.Zero ? this.upcoming : 1;
        for (var i = 0; i < count; i++)
        {
            if (due > now)
                yield return due;

            if (reminder.Period is not { } step || step <= TimeSpan.Zero)
                yield break;
            due += step;
        }
    }


    async Task<List<Shiny.Notifications.Notification>> PendingForAsync(ActorReminder reminder)
    {
        var pending = await notifications.GetPendingNotifications().ConfigureAwait(false);
        return [.. pending.Where(x =>
            x.Payload is { } p &&
            p.TryGetValue(PayloadActor, out var actor) && actor == reminder.ActorName &&
            p.TryGetValue(PayloadActorId, out var id) && id == reminder.ActorId &&
            p.TryGetValue(PayloadReminder, out var name) && name == reminder.Name
        )];
    }


    static bool Matches(Shiny.Notifications.Notification scheduled, ReminderNotification content)
        => scheduled.Title == content.Title && scheduled.Message == content.Message && scheduled.Channel == content.Channel;


    static Shiny.Notifications.Notification Build(ActorReminder reminder, int id, DateTimeOffset dueAt) => new()
    {
        Id = id,
        Title = reminder.Notification!.Title,
        Message = reminder.Notification.Message,
        Channel = reminder.Notification.Channel,
        ScheduleDate = dueAt,
        Payload = new Dictionary<string, string>
        {
            [PayloadActor] = reminder.ActorName,
            [PayloadActorId] = reminder.ActorId,
            [PayloadReminder] = reminder.Name,
            [PayloadDueAt] = dueAt.ToString("O", CultureInfo.InvariantCulture)
        }
    };
}


/// <summary>Settings for <c>UseReminderNotifications</c>.</summary>
public sealed class ReminderNotificationOptions
{
    public const int DefaultUpcomingOccurrences = 3;

    /// <summary>
    /// How many occurrences of a repeating reminder are scheduled ahead with the OS (default 3), so they keep coming
    /// while the app is not running. iOS keeps at most 64 pending notifications per app - mind the total.
    /// </summary>
    public int UpcomingOccurrences { get; set; } = DefaultUpcomingOccurrences;
}
