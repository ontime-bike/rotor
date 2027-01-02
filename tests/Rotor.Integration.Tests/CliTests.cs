using System.Text.Json.Nodes;
using Rotor.Cli;

namespace Rotor.Integration.Tests;

public sealed class CliTests
{
    [Fact]
    public async Task QueuesAreCreatedListedAndDeleted()
    {
        await using var host = await TestHost.StartAsync();

        Assert.Equal((0, "Created queue jobs.\n"), await RunAsync(host, "create-queue", "--queue", "jobs"));
        Assert.Equal((0, "Queue jobs already exists.\n"), await RunAsync(host, "create-queue", "--queue", "jobs"));
        Assert.Contains("jobs\n", (await RunAsync(host, "list-queues")).Output);
        Assert.Equal((0, "Deleted queue jobs.\n"), await RunAsync(host, "delete-queue", "--queue", "jobs"));
        Assert.DoesNotContain("jobs", (await RunAsync(host, "list-queues")).Output);
    }

    [Fact]
    public async Task SeedingAddsEveryTaskOnceWithinTheSpread()
    {
        await using var host = await TestHost.StartAsync();
        string[] seed =
            ["seed", "--create-queue", "--queue", "jobs", "--tasks", "1201", "--spread", "1h", "--payload-bytes", "3"];
        var before = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

        Assert.Equal((0, "jobs: seeded 1201 tasks, 0 of which already existed.\n"), await RunAsync(host, seed));
        Assert.Equal((0, "jobs: seeded 1201 tasks, 1201 of which already existed.\n"), await RunAsync(host, seed));

        var after = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        foreach (var id in new[] { "jobs-0", "jobs-1200" })
        {
            var task = await host.Node.GetAsync("jobs", id);
            Assert.NotNull(task);
            Assert.Equal(3, task.Payload.Length);
            Assert.InRange(task.ScheduleAtUnixMs, before, after + 3_600_000);
        }
    }

    [Fact]
    public async Task SeededJsonPayloadsMoveOnAtEveryRun()
    {
        await using var host = await TestHost.StartAsync();

        await RunAsync(
            host, "seed", "--create-queue", "--queue", "jobs", "--tasks", "2", "--spread", "1h", "--json-payload");

        var task = await host.Node.GetAsync("jobs", "jobs-1");
        Assert.NotNull(task);
        Assert.Equal(256, task.Payload.Length);
        var next = JsonNode.Parse(SamplePayload.Next("jobs-1", task.Payload.Span, 256))!;
        Assert.Equal(("jobs-1", 1L), ((string)next["task"]!, (long)next["iteration"]!));
        Assert.Equal((string)JsonNode.Parse(task.Payload.Span)!["notes"]!, (string)next["notes"]!);
    }

    [Fact]
    public async Task SeedingAMissingQueueFails()
    {
        await using var host = await TestHost.StartAsync();

        var (code, _) = await RunAsync(host, "seed", "--queue", "absent", "--tasks", "5000");

        Assert.Equal(1, code);
    }

    [Theory]
    [InlineData("drop-queue")]
    [InlineData("seed", "--queue", "jobs")]
    [InlineData("seed", "--queue", "jobs", "--tasks", "0")]
    [InlineData("seed", "--queue", "jobs", "--tasks", "1", "--spread", "5")]
    [InlineData("create-queue", "--queue")]
    [InlineData("list-queues", "--queue", "jobs")]
    public async Task WrongArgumentsAreRejected(params string[] args) =>
        Assert.Equal(2, await RotorCli.RunAsync(args, TextWriter.Null, TextWriter.Null));

    private static async Task<(int Code, string Output)> RunAsync(TestHost host, params string[] args)
    {
        using var output = new StringWriter { NewLine = "\n" };
        var code = await RotorCli.RunAsync(
            [.. args, "--address", host.Address], output, TextWriter.Null);
        return (code, output.ToString());
    }
}
