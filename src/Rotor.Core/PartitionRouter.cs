using System.IO.Hashing;
using System.Text;

namespace Rotor.Core;

public static class PartitionRouter
{
    /// <summary>Stable across processes and nodes, unlike string.GetHashCode.</summary>
    public static int PartitionFor(string taskId, int partitionCount) =>
        (int)(XxHash64.HashToUInt64(Encoding.UTF8.GetBytes(taskId)) % (ulong)partitionCount);
}
