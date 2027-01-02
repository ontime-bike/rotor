using System.Buffers.Binary;
using System.IO.Hashing;

namespace Rotor.Core.Storage;

/// <summary>Passes on what is written, keeping its CRC32.</summary>
internal sealed class ChecksumWriteStream(
    Stream destination, Action<int>? written, CancellationToken defaultCancellationToken = default) : Stream
{
    private readonly Crc32 _crc = new();

    public uint Checksum => _crc.GetCurrentHashAsUInt32();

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
        _crc.Append(buffer.Span);
        var ct = cancellationToken.CanBeCanceled ? cancellationToken : defaultCancellationToken;
        await destination.WriteAsync(buffer, ct);
        written?.Invoke(buffer.Length);
    }

    public override Task WriteAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        WriteAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override void Flush()
    {
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();
}

/// <summary>
/// Reads <c>head</c>, already taken from the source, and then the source, except for its last <c>trailerBytes</c>,
/// which hold the CRC32 of the rest.
/// </summary>
internal sealed class ChecksumReadStream : Stream
{
    private readonly Stream _source;
    private readonly int _trailerBytes;
    private readonly Crc32 _crc = new();
    private readonly byte[] _buffer = new byte[64 * 1024];
    private int _start;
    private int _end;

    public ChecksumReadStream(Stream source, ReadOnlySpan<byte> head, int trailerBytes)
    {
        _source = source;
        _trailerBytes = trailerBytes;
        head.CopyTo(_buffer);
        _end = head.Length;
    }

    public override bool CanRead => true;

    public override bool CanSeek => false;

    public override bool CanWrite => false;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default)
    {
        while (_end - _start <= _trailerBytes)
        {
            _buffer.AsSpan(_start, _end - _start).CopyTo(_buffer);
            _end -= _start;
            _start = 0;
            var read = await _source.ReadAsync(_buffer.AsMemory(_end), cancellationToken);
            if (read == 0)
            {
                return 0;
            }

            _end += read;
        }

        var count = Math.Min(buffer.Length, _end - _start - _trailerBytes);
        _buffer.AsSpan(_start, count).CopyTo(buffer.Span);
        _crc.Append(_buffer.AsSpan(_start, count));
        _start += count;
        return count;
    }

    public override Task<int> ReadAsync(byte[] buffer, int offset, int count, CancellationToken cancellationToken) =>
        ReadAsync(buffer.AsMemory(offset, count), cancellationToken).AsTask();

    /// <summary>Reads to the end and compares the trailer with what came before it.</summary>
    public async ValueTask<bool> VerifyTrailerAsync(CancellationToken cancellationToken)
    {
        var rest = new byte[4096];
        while (await ReadAsync(rest, cancellationToken) > 0)
        {
        }

        return _end - _start == sizeof(uint)
            && BinaryPrimitives.ReadUInt32LittleEndian(_buffer.AsSpan(_start)) == _crc.GetCurrentHashAsUInt32();
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override void Flush()
    {
    }

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}
