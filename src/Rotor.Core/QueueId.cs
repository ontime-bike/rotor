namespace Rotor.Core;

/// <summary>One incarnation of a queue: a queue deleted and created again has another generation.</summary>
public readonly record struct QueueId(string Name, long Generation)
{
    // Storage names files after the hex of the name, which most file systems limit to 255 characters.
    public const int MaxNameLength = 100;

    public static bool IsValidName(string name) =>
        name.Length is > 0 and <= MaxNameLength
        && name.All(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '_' or '-');
}

public sealed class QueueNotFoundException(string queue) : Exception($"Queue '{queue}' does not exist.")
{
    public string Queue { get; } = queue;
}
