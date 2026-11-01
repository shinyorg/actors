using System.Globalization;
using Microsoft.Extensions.Logging;
using Shiny.Actors.Internals;
using Shiny.Notifications;

namespace Shiny.Actors.Notifications;


/// <summary>
/// Implement on an actor class to hear when the user taps (or answers) a notification of one of its reminders. The
/// call is a normal turn - it activates the actor if needed. The reminder itself still fires as usual.
/// </summary>
public interface IReminderNotificationHandler
{
    ValueTask OnReminderNotificationTappedAsync(ReminderNotificationTap tap, CancellationToken cancellationToken);
}


/// <summary>A tap on a reminder's notification.</summary>
/// <param name="Reminder">The reminder's name.</param>
/// <param name="DueAt">The occurrence the notification was for.</param>
/// <param name="ActionIdentifier">The channel action chosen, or null for a plain tap.</param>
/// <param name="Text">A text reply, when the action takes one.</param>
public sealed record ReminderNotificationTap(string Reminder, DateTimeOffset? DueAt, string? ActionIdentifier, string? Text);


/// <summary>
/// Routes taps on reminder notifications to the actor that owns the reminder (when it implements
/// <see cref="IReminderNotificationHandler"/>). Registered by <c>UseReminderNotifications()</c> next to the app's own
/// delegates - Shiny calls every one; notifications without the reminder payload are ignored here.
/// </summary>
public sealed class ReminderNotificationTapDelegate(ActorSystem actors, ILogger<ReminderNotificationTapDelegate>? logger = null) : INotificationDelegate
{
    public async Task OnEntry(NotificationResponse response)
    {
        if (!TryRead(response, out var actorName, out var actorId, out var tap))
            return;

        var registration = actors.FindRegistrationByName(actorName);
        if (registration is null || !typeof(IReminderNotificationHandler).IsAssignableFrom(registration.ImplementationType))
            return;

        try
        {
            var item = new AskItem<IReminderNotificationHandler>((actor, ct) => actor.OnReminderNotificationTappedAsync(tap, ct), CancellationToken.None, null);
            await actors.PostAsync(registration, actorId, item, CancellationToken.None).ConfigureAwait(false);
            await item.Task.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger?.LogError(ex, "Notification tap for reminder {Reminder} of {Actor}/{Id} failed", tap.Reminder, actorName, actorId);
        }
    }


    /// <summary>The reminder a notification response is for - false when it is not a reminder notification.</summary>
    public static bool TryRead(NotificationResponse response, out string actorName, out string actorId, out ReminderNotificationTap tap)
    {
        actorName = actorId = "";
        tap = null!;

        var payload = response.Notification?.Payload;
        if (payload is null ||
            !payload.TryGetValue(ReminderNotificationObserver.PayloadActor, out var name) ||
            !payload.TryGetValue(ReminderNotificationObserver.PayloadActorId, out var id) ||
            !payload.TryGetValue(ReminderNotificationObserver.PayloadReminder, out var reminder))
            return false;

        DateTimeOffset? dueAt = payload.TryGetValue(ReminderNotificationObserver.PayloadDueAt, out var due) &&
            DateTimeOffset.TryParse(due, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
            ? parsed
            : null;

        actorName = name;
        actorId = id;
        tap = new ReminderNotificationTap(reminder, dueAt, response.ActionIdentifier, response.Text);
        return true;
    }
}
