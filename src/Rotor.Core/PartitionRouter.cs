using System.IO.Hashing;
using System.Text;

namespace Rotor.Core;

public static class PartitionRouter
{
    /// <summary>Stable across processes and nodes, unlike string.GetHashCode.</summary>
    // Queue names cannot contain the separator.
    public static int PartitionFor(string queue, string taskId, int partitionCount) =>
        (int)(XxHash64.HashToUInt64(Encoding.UTF8.GetBytes($"{queue}/{taskId}")) % (ulong)partitionCount);
}
