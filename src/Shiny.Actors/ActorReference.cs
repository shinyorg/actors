using System.ComponentModel;
using Shiny.Actors.Internals;
using Shiny.Actors.Remoting;

namespace Shiny.Actors;


/// <summary>
/// The address behind a generated proxy. Generated code calls this; application code
/// uses the actor interface instead.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class ActorReference
{
    readonly ActorSystem system;

    internal ActorReference(ActorSystem system, ActorRegistration registration, string id)
    {
        this.system = system;
        this.Registration = registration;
        this.Id = id;
    }


    public string Id { get; }

    public ActorRegistration Registration { get; }


    public async Task<TResult> Ask<TActor, TResult>(ActorMethod method, object?[] arguments, Func<TActor, CancellationToken, ValueTask<TResult>> call, CancellationToken cancellationToken)
        where TActor : class
    {
        using var timeout = this.StartTimeout(ref cancellationToken);
        var item = new AskItem<TActor, TResult>(call, cancellationToken, CallChain.Current) { Method = method, Arguments = arguments };
        try
        {
            await this.PostAsync(item, cancellationToken).ConfigureAwait(false);
            return await item.Task.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeout?.TimedOut == true)
        {
            throw this.TimedOut(method);
        }
    }


    public async Task Ask<TActor>(ActorMethod method, object?[] arguments, Func<TActor, CancellationToken, ValueTask> call, CancellationToken cancellationToken)
        where TActor : class
    {
        using var timeout = this.StartTimeout(ref cancellationToken);
        var item = new AskItem<TActor>(call, cancellationToken, CallChain.Current) { Method = method, Arguments = arguments };
        try
        {
            await this.PostAsync(item, cancellationToken).ConfigureAwait(false);
            await item.Task.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeout?.TimedOut == true)
        {
            throw this.TimedOut(method);
        }
    }


    /// <summary>Queues the call and returns once it is in the mailbox.</summary>
    public ValueTask Tell<TActor>(ActorMethod method, object?[] arguments, Func<TActor, CancellationToken, ValueTask> call)
        where TActor : class
        => this.system.PostAsync(this.Registration, this.Id, new TellItem<TActor>(call) { Method = method, Arguments = arguments }, CancellationToken.None);

    public override string ToString() => $"{this.Registration.Name}/{this.Id}";


    async ValueTask PostAsync(MailboxItem item, CancellationToken cancellationToken)
    {
        try
        {
            await this.system.PostAsync(this.Registration, this.Id, item, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            item.Abandon(); // never queued - let go of its cancellation registration
            throw;
        }
    }


    // a linked token that also fires after ActorSystemOptions.CallTimeout; null (and the caller's token) when there is none
    CallTimeout? StartTimeout(ref CancellationToken cancellationToken)
    {
        var after = this.system.Options.CallTimeout;
        if (after == Timeout.InfiniteTimeSpan || after <= TimeSpan.Zero)
            return null;

        // wall-clock on purpose: a test advancing a fake clock by an hour must not time out the call in flight
        var timeout = new CallTimeout(after, TimeProvider.System, cancellationToken);
        cancellationToken = timeout.Token;
        return timeout;
    }


    TimeoutException TimedOut(ActorMethod method)
        => new($"'{this}' did not finish {method.Name} within {this.system.Options.CallTimeout} (ActorSystemOptions.CallTimeout).");


    sealed class CallTimeout : IDisposable
    {
        readonly CancellationTokenSource timer;
        readonly CancellationTokenSource linked;

        public CallTimeout(TimeSpan after, TimeProvider time, CancellationToken caller)
        {
            this.timer = new CancellationTokenSource(after, time);
            this.linked = CancellationTokenSource.CreateLinkedTokenSource(caller, this.timer.Token);
        }

        public CancellationToken Token => this.linked.Token;
        public bool TimedOut => this.timer.IsCancellationRequested;

        public void Dispose()
        {
            this.linked.Dispose();
            this.timer.Dispose();
        }
    }
}


/// <summary>Implemented by every generated proxy.</summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public interface IActorProxy
{
    ActorReference Reference { get; }
}
