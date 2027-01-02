using System.Buffers;

namespace Rotor.Core.Storage;

/// <summary>
/// A write-only stream that passes on what is written in chunks of one size, holding no more than one. A full chunk is
/// passed on only once more arrives, so the last one, possibly the only one, is left in <see cref="Remainder"/>.
/// </summary>
public sealed class ChunkedWriteStream(
    int chunkBytes, Func<ReadOnlyMemory<byte>, CancellationToken, ValueTask> emit) : Stream
{
    private byte[]? _chunk = ArrayPool<byte>.Shared.Rent(chunkBytes);
    private int _length;

    public ReadOnlyMemory<byte> Remainder => _chunk.AsMemory(0, _length);

    public override bool CanRead => false;

    public override bool CanSeek => false;

    public override bool CanWrite => true;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override async ValueTask WriteAsync(
        ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_chunk is null, this);
        while (!buffer.IsEmpty)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_length == chunkBytes)
            {
                await emit(Remainder, cancellationToken);
                _length = 0;
            }

            var count = Math.Min(chunkBytes - _length, buffer.Length);
            buffer.Span[..count].CopyTo(_chunk.AsSpan(_length));
            _length += count;
            buffer = buffer[count..];
        }
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    // A synchronous write could not wait for a chunk to be passed on.
    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    protected override void Dispose(bool disposing)
    {
        if (disposing && _chunk is { } chunk)
        {
            _chunk = null;
            ArrayPool<byte>.Shared.Return(chunk);
        }

        base.Dispose(disposing);
    }
}
