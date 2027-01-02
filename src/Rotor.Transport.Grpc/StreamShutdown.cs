namespace Rotor.Transport.Grpc;

/// <summary>
/// Closes the streams, which never end on their own. A stopping node does so once it has drained, not as soon as the
/// shutdown is announced, so that consumers can still acknowledge what they hold.
/// </summary>
public sealed class StreamShutdown
{
    // Not disposed, because calls may still be linking to it while the host stops.
    private readonly CancellationTokenSource _closing = new();

    public CancellationToken Token => _closing.Token;

    public Task CloseAsync() => _closing.CancelAsync();
}
