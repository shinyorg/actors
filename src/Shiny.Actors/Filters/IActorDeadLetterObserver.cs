namespace Shiny.Actors;


/// <summary>
/// Told about one-way work that failed - a <see cref="OneWayAttribute"/> call or a stream event the actor threw on,
/// or one that never ran because its actor failed to activate. Nobody waits on these, so without an observer they are
/// only logged. Retry, park them somewhere, or raise an alert.
/// </summary>
/// <remarks>
/// Register with <c>actors.AddDeadLetterObserver(...)</c> or as an <see cref="IActorDeadLetterObserver"/> service.
/// Observers run off the actor's turn; an observer that throws is logged and the rest still run.
/// </remarks>
public interface IActorDeadLetterObserver
{
    ValueTask OnDeadLetterAsync(ActorDeadLetter letter, CancellationToken cancellationToken);
}


/// <param name="ActorName">The registered actor name.</param>
/// <param name="ActorId">The actor's id.</param>
/// <param name="Label">The method key for a call (<c>"Notify"</c>, <c>"Add(int)"</c>), otherwise what it was (<c>"stream"</c>, <c>"timer"</c>).</param>
/// <param name="Arguments">The call's arguments, when it was a method call.</param>
/// <param name="Exception">Why it failed.</param>
public sealed record ActorDeadLetter(string ActorName, string ActorId, string Label, object?[]? Arguments, Exception Exception);
