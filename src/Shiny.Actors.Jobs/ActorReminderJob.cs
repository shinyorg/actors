using Microsoft.Extensions.Logging;
using Shiny.Jobs;

namespace Shiny.Actors.Jobs;


/// <summary>
/// Fires every due actor reminder, then deactivates the actors it woke so their state is written before the OS
/// suspends the app again. While the app is in the foreground the actor system fires reminders on its own timer.
/// A run after the actor system was disposed (the app shutting down) does nothing.
/// </summary>
public sealed class ActorReminderJob(ActorSystem actors, ILogger<ActorReminderJob> logger) : IJob
{
    public async Task Run(CancellationToken cancelToken)
    {
        int fired;
        try
        {
            fired = await actors.RunDueRemindersAsync(deactivateAfter: true, cancelToken).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return; // the system went away under the job - the next run, in the next process, picks the reminders up
        }

        if (fired > 0)
            logger.LogInformation("Fired {Count} actor reminder(s) from the background", fired);
    }
}
