using Shiny;
using Shiny.Actors;
using Shiny.Actors.Jobs;
using Shiny.Jobs;

namespace Microsoft.Extensions.DependencyInjection;


public static class JobsShinyActorBuilderExtensions
{
    /// <summary>
    /// Fires due reminders from the background through the OS scheduler (iOS BGTaskScheduler, Android WorkManager). The OS
    /// decides when - typically every 15 minutes or more - so a reminder due while the app isn't running fires on the
    /// next wake-up, not on the dot. Pair with <c>UseReminderNotifications()</c> for on-time alerts.
    /// </summary>
    /// <remarks>
    /// <para>Use persistent storage - an in-memory reminder store is empty after the OS restarts the process to run the job.
    /// Follow the Shiny.Jobs platform setup (iOS Info.plist identifiers).</para>
    /// <para>Calling it again registers nothing twice; a <paramref name="configure"/> passed then replaces the job's settings.</para>
    /// </remarks>
    public static ShinyActorBuilder UseBackgroundReminders(this ShinyActorBuilder builder, Func<JobRegistration, JobRegistration>? configure = null)
    {
        // keyed descriptors throw on ImplementationInstance, so they're skipped first
        var registrar = builder.Services
            .Where(x => !x.IsKeyedService)
            .Select(x => x.ImplementationInstance)
            .OfType<JobRegistrar>()
            .FirstOrDefault();
        if (registrar?.Jobs.ContainsKey(typeof(ActorReminderJob)) != true)
        {
            builder.Services.AddJob<ActorReminderJob>(configure ?? (static r => r));
            return builder;
        }

        if (configure is not null)
        {
            // the registrar keeps the newest settings, but also adds the job's container entries again - drop those
            var count = builder.Services.Count;
            registrar.Register<ActorReminderJob>(configure);
            while (builder.Services.Count > count)
                builder.Services.RemoveAt(builder.Services.Count - 1);
        }
        return builder;
    }
}
