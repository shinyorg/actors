using System.Text.Json;
using System.Text.Json.Serialization;
using Shiny.Actors.Remoting;
using Shiny.UniversalHubs;

namespace Shiny.Actors.Mesh;


/// <summary>
/// The one hub every actor call and stream travels through, on every transport the app serves it over. Clients register
/// it with <c>AddUniversalHubClient&lt;IActorMeshHub&gt;(ActorMesh.HubName, ...)</c> and talk to it through
/// <see cref="ActorMeshTransport"/> - its methods are the wire protocol, not an API to call by hand.
/// </summary>
/// <remarks>
/// A connection answers <see cref="Challenge"/> with <see cref="Authenticate"/> before anything else: until then every
/// call is refused with 401, unless the host allows anonymous callers.
/// </remarks>
[UniversalHubContract]
public interface IActorMeshHub
{
    /// <summary>A fresh nonce for this connection - each one can be answered once.</summary>
    Task<MeshChallenge> Challenge();

    /// <summary>Answers the latest challenge. A wrong answer ends the connection.</summary>
    Task<MeshAuthResult> Authenticate(MeshCredentials credentials, CancellationToken cancellationToken);

    Task<MeshReply> Invoke(MeshCall call, CancellationToken cancellationToken);

    Task<MeshReply> Publish(string stream, string key, JsonElement item, CancellationToken cancellationToken);

    /// <summary>
    /// Events with their sequence. With <paramref name="afterSequence"/>, a durable stream replays what came after it first.
    /// Refusals arrive as <see cref="HubRemoteException"/>s whose type is <c>actors.{status}.{error}</c>.
    /// </summary>
    IAsyncEnumerable<MeshStreamItem> Subscribe(string stream, string key, long? afterSequence, bool requireDurable, CancellationToken cancellationToken);
}


/// <param name="Nonce">Base64, single use.</param>
/// <param name="HostId">The host's <c>UniversalServerOptions.HostId</c> - bound into the proofs, so one host's answer is useless at another.</param>
/// <param name="ConnectionId">This connection - bound into the proofs, so an answer can't be replayed on another connection.</param>
/// <param name="Scheme">What the host expects - <see cref="SharedKeyAuthenticator.SchemeName"/>, a custom one, or <see cref="ActorMesh.AnonymousScheme"/>.</param>
public sealed record MeshChallenge(string Nonce, string HostId, string ConnectionId, string Scheme);

/// <param name="Identity">Who the client says it is; the scheme decides whether that is trusted.</param>
/// <param name="Proof">The scheme's answer to the challenge (base64 for <see cref="SharedKeyAuthenticator"/>).</param>
/// <param name="ClientNonce">The client's own nonce (base64), for a scheme where the host proves itself back.</param>
public sealed record MeshCredentials(string Scheme, string? Identity, string Proof, string? ClientNonce = null);

/// <param name="HostProof">The host's proof that it holds the secret too - checked by the client before it trusts the host.</param>
public sealed record MeshAuthResult(bool Accepted, string? Identity, string? Error, string? HostProof = null);

/// <param name="Arguments">The call's JSON argument array, as <see cref="ActorWire.WriteArguments"/> wrote it.</param>
/// <param name="CallChain">The caller's call chain (<see cref="ActorWire.EncodeCallChain"/>), so a cycle across devices fails instead of hanging.</param>
public sealed record MeshCall(string Contract, string ActorId, string Method, JsonElement Arguments, Dictionary<string, string>? Context, string? CallChain);

/// <param name="Status">HTTP-style: 200 with a result, 204 without one, 202 for a publish; 4xx/5xx with a <see cref="RemoteError"/> body.</param>
public sealed record MeshReply(int Status, JsonElement? Body);

public sealed record MeshStreamItem(long Sequence, JsonElement Item);


[JsonSerializable(typeof(MeshChallenge))]
[JsonSerializable(typeof(MeshCredentials))]
[JsonSerializable(typeof(MeshAuthResult))]
[JsonSerializable(typeof(MeshCall))]
[JsonSerializable(typeof(MeshReply))]
[JsonSerializable(typeof(MeshStreamItem))]
[JsonSerializable(typeof(RemoteError))]
[JsonSerializable(typeof(JsonElement))]
[JsonSerializable(typeof(string))]
[JsonSerializable(typeof(long?))]
[JsonSerializable(typeof(bool))]
public partial class ActorMeshJsonContext : JsonSerializerContext;


/// <summary>Names shared by the host and its clients.</summary>
public static class ActorMesh
{
    /// <summary>The hub's default name - what clients pass to <c>AddUniversalHubClient&lt;IActorMeshHub&gt;</c>.</summary>
    public const string HubName = "shiny-actors";

    /// <summary>The scheme a host that allows anonymous callers announces - nothing to answer.</summary>
    public const string AnonymousScheme = "anonymous";

    // the hub's values travel through the app's IHubSerializer (JSON by default), which finds their metadata here
    static int registered;

    internal static void EnsureJsonRegistered()
    {
        if (Interlocked.Exchange(ref registered, 1) == 0)
            Json.AddContext(ActorMeshJsonContext.Default);
    }


    internal static byte[] ToBytes(JsonElement element) => JsonSerializer.SerializeToUtf8Bytes(element, ActorMeshJsonContext.Default.JsonElement);

    internal static JsonElement ToElement(ReadOnlySpan<byte> json) => JsonSerializer.Deserialize(json, ActorMeshJsonContext.Default.JsonElement);
}
