using BenchmarkDotNet.Attributes;
using Rotor.Cluster.SingleNode;
using Rotor.Core;
using Rotor.Core.Dispatch;
using Rotor.Storage.FileSystem;

namespace Rotor.Benchmarks;

/// <summary>Full reschedule-then-dispatch cycle; the reported time is per task.</summary>
[MemoryDiagnoser]
public class CycleBenchmarks : ITaskDispatcher
{
    private const int Tasks = 10_000;

    private readonly List<TaskDispatch> _received = new(Tasks);
    private TaskCompletionSource _allReceived = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private RotorNode _node = null!;
    private string _directory = null!;

    [Params(DurabilityMode.None, DurabilityMode.CommitWindow, DurabilityMode.Immediate)]
    public DurabilityMode Mode { get; set; }

    [Params(16)]
    public int Partitions { get; set; }

    [GlobalSetup]
    public async Task SetupAsync()
    {
        _directory = Directory.CreateTempSubdirectory("rotor-bench-").FullName;
        var options = new RotorOptions
        {
            PartitionCount = Partitions,
            Durability = new DurabilityOptions { Mode = Mode }
        };
        _node = await RotorNode.StartAsync(options, new FileSystemStorage(_directory), new SingleNodeCoordinator(), this);
        await _node.CreateQueueAsync("q");
        var payload = new byte[256];
        await Task.WhenAll(Enumerable.Range(0, Tasks)
            .Select(i => _node.EnqueueAsync("q", $"task-{i}", payload, DateTimeOffset.UtcNow)));
        await _allReceived.Task;
    }

    [GlobalCleanup]
    public async Task CleanupAsync()
    {
        await _node.DisposeAsync();
        Directory.Delete(_directory, recursive: true);
    }

    [Benchmark(OperationsPerInvoke = Tasks)]
    public async Task RescheduleAndDispatchAsync()
    {
        TaskDispatch[] batch;
        lock (_received)
        {
            batch = [.. _received];
            _received.Clear();
            _allReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        var past = DateTimeOffset.UtcNow.AddSeconds(-1);
        await Task.WhenAll(batch.Select(d => _node.RescheduleAsync("q", d.TaskId, d.Version, past)));
        await _allReceived.Task;
    }

    public ValueTask DispatchAsync(string queue, IReadOnlyList<TaskDispatch> batch, CancellationToken cancellationToken)
    {
        lock (_received)
        {
            _received.AddRange(batch);
            if (_received.Count == Tasks)
            {
                _allReceived.TrySetResult();
            }
        }

        return ValueTask.CompletedTask;
    }
}
