using System.IO.Hashing;

namespace Rotor.Core.Storage;

/// <summary>
/// Reads a stream through a buffer that grows only as far as the largest item asked for, and only as its bytes arrive.
/// </summary>
internal sealed class StreamBuffer(Stream stream, Crc32? crc = null)
{
    private byte[] _buffer = new byte[64 * 1024];
    private int _start;
    private int _end;

    /// <summary>Returns false if the stream ends first.</summary>
    public async ValueTask<bool> TryFillAsync(int count, CancellationToken cancellationToken)
    {
        while (_end - _start < count)
        {
            if (_start > 0 && _start + count > _buffer.Length)
            {
                _buffer.AsSpan(_start, _end - _start).CopyTo(_buffer);
                _end -= _start;
                _start = 0;
            }

            if (_end == _buffer.Length)
            {
                Array.Resize(ref _buffer, (int)Math.Min(2L * _buffer.Length, count));
            }

            var read = await stream.ReadAsync(_buffer.AsMemory(_end), cancellationToken);
            if (read == 0)
            {
                return false;
            }

            _end += read;
        }

        return true;
    }

    /// <summary>Consumes bytes that were filled. They are valid until the next fill.</summary>
    public ReadOnlyMemory<byte> Take(int count)
    {
        var taken = _buffer.AsMemory(_start, count);
        _start += count;
        crc?.Append(taken.Span);
        return taken;
    }
}
