using Microsoft.Extensions.DependencyInjection.Extensions;
using Shiny;
using Shiny.Actors;
using Shiny.Actors.Notifications;
using Shiny.Notifications;

namespace Microsoft.Extensions.DependencyInjection;


public static class NotificationsShinyActorBuilderExtensions
{
    /// <summary>
    /// Reminders registered with a <see cref="ReminderNotification"/> become OS-scheduled local notifications - on time,
    /// app running or not - and a tap on one is delivered to the actor if it implements
    /// <see cref="IReminderNotificationHandler"/>. Request notification access from the app.
    /// </summary>
    /// <remarks>
    /// On iOS, Android, Mac and Windows this registers Shiny.Notifications too, unless the app already has (register it
    /// yourself first for a delegate or iOS configuration). On plain .NET, register an <see cref="INotificationManager"/>
    /// yourself - Shiny.Notifications.Linux, for one. Calling it again only applies <paramref name="configure"/>.
    /// </remarks>
    public static ShinyActorBuilder UseReminderNotifications(this ShinyActorBuilder builder, Action<ReminderNotificationOptions>? configure = null)
    {
#if ANDROID || IOS || MACCATALYST || WINDOWS
        if (!builder.Services.Any(x => x.ServiceType == typeof(INotificationManager)))
            builder.Services.AddNotifications();
#endif

        // one options object however many times this is called, so settings accumulate
        var options = builder.Services.FirstOrDefault(x => x.ServiceType == typeof(ReminderNotificationOptions))?.ImplementationInstance as ReminderNotificationOptions;
        if (options is null)
        {
            options = new ReminderNotificationOptions();
            builder.Services.AddSingleton(options);
        }
        configure?.Invoke(options);

        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<IActorReminderObserver, ReminderNotificationObserver>());
        builder.Services.TryAddEnumerable(ServiceDescriptor.Singleton<INotificationDelegate, ReminderNotificationTapDelegate>());
        return builder;
    }
}
