using System.Text;

namespace Shiny.Actors.Internals;


/// <summary>
/// One node per turn in progress, linked back through the asks that led to it. A caller whose chain
/// contains the target's current turn is waiting on itself.
/// </summary>
/// <remarks>
/// A chain can cross processes: a remote call sends the ids of its nodes, and the server rebuilds them as remote
/// nodes (no activation) - so a call that comes back to a turn still waiting on it matches by id.
/// </remarks>
sealed class CallChain
{
    const int MaxWireNodes = 32;
    static readonly AsyncLocal<CallChain?> current = new();

    readonly ActorActivation? activation;
    string? id;


    public CallChain(ActorActivation activation, CallChain? parent)
    {
        this.activation = activation;
        this.Parent = parent;
    }


    CallChain(string id, CallChain? parent)
    {
        this.id = id;
        this.Parent = parent;
    }


    public static CallChain? Current
    {
        get => current.Value;
        set => current.Value = value;
    }

    /// <summary>The turn's activation - null for a node that ran in another process.</summary>
    public ActorActivation? Activation => this.activation;
    public CallChain? Parent { get; }


    // only a turn whose calls leave the process ever needs an id
    string Id
    {
        get
        {
            var value = Volatile.Read(ref this.id);
            if (value is null)
            {
                Interlocked.CompareExchange(ref this.id, Guid.NewGuid().ToString("N"), null);
                value = this.id;
            }
            return value!;
        }
    }


    public bool Contains(CallChain? node)
    {
        if (node is null)
            return false;

        var nodeId = Volatile.Read(ref node.id); // null: it never crossed the wire, so no remote node can be it
        for (var c = this; c is not null; c = c.Parent)
            if (ReferenceEquals(c, node) || (c.activation is null && nodeId is not null && c.id == nodeId))
                return true;

        return false;
    }


    /// <summary>The chain's ids, nearest first, for <c>x-actor-chain</c>. Very deep chains are cut - detection is best effort past that.</summary>
    public string Encode()
    {
        var sb = new StringBuilder();
        var count = 0;
        for (var c = this; c is not null && count < MaxWireNodes; c = c.Parent, count++)
        {
            if (sb.Length > 0)
                sb.Append(',');
            sb.Append(c.Id);
        }
        return sb.ToString();
    }


    /// <summary>The caller's chain from <c>x-actor-chain</c>; null when there is none. Malformed ids are skipped.</summary>
    public static CallChain? Decode(string? header)
    {
        if (string.IsNullOrEmpty(header))
            return null;

        var ids = header.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Where(x => x.Length is > 0 and <= 64)
            .Take(MaxWireNodes)
            .ToList();

        CallChain? chain = null;
        for (var i = ids.Count - 1; i >= 0; i--)
            chain = new CallChain(ids[i], chain);
        return chain;
    }


    public string Describe(ActorActivation target)
    {
        var path = new List<string> { target.ToString() };
        for (var c = this; c is not null; c = c.Parent)
        {
            var name = c.activation?.ToString() ?? "(remote)";
            if (name != "(remote)" || path[^1] != name)
                path.Add(name);
        }

        path.Reverse();
        return string.Join(" -> ", path);
    }
}
