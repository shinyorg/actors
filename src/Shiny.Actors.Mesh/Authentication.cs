using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using Shiny.UniversalHubs;

namespace Shiny.Actors.Mesh;


/// <summary>
/// Decides who a connection is, from its answer to the host's challenge. Return null to refuse it - the connection is
/// then closed.
/// </summary>
public interface IActorMeshAuthenticator
{
    /// <summary>Announced in the challenge; a client answering with another scheme is refused.</summary>
    string Scheme { get; }

    ValueTask<ActorMeshAuthentication?> AuthenticateAsync(ActorMeshAuthenticationContext context, CancellationToken cancellationToken);
}


/// <summary>What a challenge was and how the client answered it.</summary>
public sealed class ActorMeshAuthenticationContext
{
    internal ActorMeshAuthenticationContext(HubConnection connection, string hostId, byte[] nonce, MeshCredentials credentials)
    {
        this.Connection = connection;
        this.HostId = hostId;
        this.Nonce = nonce;
        this.Credentials = credentials;
    }

    public HubConnection Connection { get; }
    public string HostId { get; }

    /// <summary>The nonce the host sent - already used up, whatever the outcome.</summary>
    public ReadOnlyMemory<byte> Nonce { get; }

    public MeshCredentials Credentials { get; }
}


/// <param name="User">Who the connection is from now on - what authorize callbacks and request context maps see.</param>
/// <param name="HostProof">The host's proof back to the client, for a scheme that has one.</param>
public sealed record ActorMeshAuthentication(ClaimsPrincipal User, string? HostProof = null);


/// <summary>The client's side of a scheme: answers the host's challenge, and checks the host's proof when it sends one.</summary>
public interface IActorMeshCredentials
{
    string Scheme { get; }

    ValueTask<MeshCredentials> CreateAsync(MeshChallenge challenge, CancellationToken cancellationToken);

    /// <summary>
    /// Whether the host proved itself. Returning false ends the connection before any call is sent. Schemes without a host
    /// proof return true.
    /// </summary>
    bool VerifyHost(MeshChallenge challenge, MeshCredentials sent, MeshAuthResult result) => true;
}


/// <summary>
/// Every device holds the same secret key, and proves it to the other side without sending it: an HMAC-SHA256 over the
/// host's nonce, the client's nonce, the host id, the connection id and the client's identity. Both directions - the
/// host proves it holds the key too, so a client never talks to a host that merely claims to be in the mesh.
/// </summary>
/// <remarks>
/// <para>Anyone with the key is trusted, and the identity they send is taken as given. Use a random key of 32 bytes
/// (<see cref="GenerateKey"/>), and hand it to devices out of band - a QR code, a pairing screen, your server.</para>
/// <para>This authenticates the connection, not each message: traffic on a link with no encryption of its own can still
/// be read, and an attacker relaying the whole connection can act on it once it is authenticated. Use a link that is
/// encrypted (TLS over HTTP, a paired Bluetooth link) where that matters.</para>
/// </remarks>
public sealed class SharedKeyAuthenticator : IActorMeshAuthenticator
{
    public const string SchemeName = "shared-key";

    readonly byte[] key;


    public SharedKeyAuthenticator(ReadOnlySpan<byte> key) => this.key = SharedKeyProof.DeriveKey(key);


    public string Scheme => SchemeName;


    /// <summary>A random 32-byte key.</summary>
    public static byte[] GenerateKey() => RandomNumberGenerator.GetBytes(32);


    public ValueTask<ActorMeshAuthentication?> AuthenticateAsync(ActorMeshAuthenticationContext context, CancellationToken cancellationToken)
    {
        var credentials = context.Credentials;
        if (!SharedKeyProof.TryDecode(credentials.Proof, out var proof) || !SharedKeyProof.TryDecode(credentials.ClientNonce, out var clientNonce) || clientNonce.Length < 16)
            return ValueTask.FromResult<ActorMeshAuthentication?>(null);

        var expected = SharedKeyProof.Client(this.key, context.HostId, context.Connection.Id, context.Nonce.Span, clientNonce, credentials.Identity);
        if (!CryptographicOperations.FixedTimeEquals(expected, proof))
            return ValueTask.FromResult<ActorMeshAuthentication?>(null);

        var name = credentials.Identity ?? context.Connection.Client.Name ?? context.Connection.Id;
        var user = new ClaimsPrincipal(new ClaimsIdentity([new Claim(ClaimTypes.Name, name)], SchemeName));
        var hostProof = SharedKeyProof.Host(this.key, context.HostId, context.Connection.Id, context.Nonce.Span, clientNonce, credentials.Identity);
        return ValueTask.FromResult<ActorMeshAuthentication?>(new(user, Convert.ToBase64String(hostProof)));
    }
}


/// <summary>The client's half of <see cref="SharedKeyAuthenticator"/> - the same key.</summary>
public sealed class SharedKeyCredentials : IActorMeshCredentials
{
    readonly byte[] key;
    readonly string? identity;


    /// <param name="identity">Who this device is to the host; the hub client's name when null.</param>
    public SharedKeyCredentials(ReadOnlySpan<byte> key, string? identity = null)
    {
        this.key = SharedKeyProof.DeriveKey(key);
        this.identity = identity;
    }


    public string Scheme => SharedKeyAuthenticator.SchemeName;


    public ValueTask<MeshCredentials> CreateAsync(MeshChallenge challenge, CancellationToken cancellationToken)
    {
        var nonce = Convert.FromBase64String(challenge.Nonce);
        var clientNonce = RandomNumberGenerator.GetBytes(32);
        var proof = SharedKeyProof.Client(this.key, challenge.HostId, challenge.ConnectionId, nonce, clientNonce, this.identity);
        return ValueTask.FromResult(new MeshCredentials(this.Scheme, this.identity, Convert.ToBase64String(proof), Convert.ToBase64String(clientNonce)));
    }


    public bool VerifyHost(MeshChallenge challenge, MeshCredentials sent, MeshAuthResult result)
    {
        if (!SharedKeyProof.TryDecode(result.HostProof, out var proof) || !SharedKeyProof.TryDecode(sent.ClientNonce, out var clientNonce))
            return false;

        var expected = SharedKeyProof.Host(this.key, challenge.HostId, challenge.ConnectionId, Convert.FromBase64String(challenge.Nonce), clientNonce, sent.Identity);
        return CryptographicOperations.FixedTimeEquals(expected, proof);
    }
}


static class SharedKeyProof
{
    const int MinKeyLength = 16;
    static readonly byte[] KeyInfo = "shiny-actors-mesh/shared-key/1"u8.ToArray();


    // a key only ever used for these proofs, whatever else the app uses the secret for
    public static byte[] DeriveKey(ReadOnlySpan<byte> secret)
    {
        if (secret.Length < MinKeyLength)
            throw new ArgumentException($"A mesh key needs at least {MinKeyLength} bytes - SharedKeyAuthenticator.GenerateKey() makes a good one.", nameof(secret));

        return HKDF.DeriveKey(HashAlgorithmName.SHA256, secret.ToArray(), 32, salt: [], info: KeyInfo);
    }


    // the direction is part of what is signed, so the host's proof can never be replayed as the client's
    public static byte[] Client(byte[] key, string hostId, string connectionId, ReadOnlySpan<byte> nonce, ReadOnlySpan<byte> clientNonce, string? identity)
        => Compute(key, "client", hostId, connectionId, nonce, clientNonce, identity);

    public static byte[] Host(byte[] key, string hostId, string connectionId, ReadOnlySpan<byte> nonce, ReadOnlySpan<byte> clientNonce, string? identity)
        => Compute(key, "host", hostId, connectionId, nonce, clientNonce, identity);


    static byte[] Compute(byte[] key, string direction, string hostId, string connectionId, ReadOnlySpan<byte> nonce, ReadOnlySpan<byte> clientNonce, string? identity)
    {
        // length-prefixed fields, so no two different inputs sign the same bytes
        var buffer = new List<byte>(256);
        Append(buffer, Encoding.UTF8.GetBytes(direction));
        Append(buffer, Encoding.UTF8.GetBytes(hostId));
        Append(buffer, Encoding.UTF8.GetBytes(connectionId));
        Append(buffer, nonce);
        Append(buffer, clientNonce);
        Append(buffer, Encoding.UTF8.GetBytes(identity ?? ""));
        return HMACSHA256.HashData(key, buffer.ToArray());
    }


    static void Append(List<byte> buffer, ReadOnlySpan<byte> field)
    {
        Span<byte> length = stackalloc byte[4];
        System.Buffers.Binary.BinaryPrimitives.WriteInt32BigEndian(length, field.Length);
        buffer.AddRange(length);
        buffer.AddRange(field);
    }


    public static bool TryDecode(string? base64, out byte[] bytes)
    {
        bytes = [];
        if (base64 is null)
            return false;

        var buffer = new byte[base64.Length];
        if (!Convert.TryFromBase64String(base64, buffer, out var written))
            return false;

        bytes = buffer[..written];
        return true;
    }
}
