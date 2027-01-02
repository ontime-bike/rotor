using System.Globalization;
using Grpc.Core;
using Rotor.Client;

namespace Rotor.Cli;

public static class RotorCli
{
    private const int BatchSize = 500;
    private static readonly TimeSpan UnavailablePatience = TimeSpan.FromSeconds(60);

    private const string Usage = """
        Usage: rotor-cli <command> [options]

        Commands:
          create-queue --queue NAME
          delete-queue --queue NAME      Deletes the queue and its tasks
          list-queues
          seed --queue NAME --tasks N    Adds N tasks. Tasks that already exist are left untouched
            --spread DURATION            First runs are at random within this time from now (default 0)
            --payload-bytes N            Payload size (default 256)
        --json-payload               Sends a JSON object of about that size instead of zeros
            --concurrency N              Requests of 500 tasks in flight (default 8)
            --id-prefix TEXT             Task IDs are <prefix>-<number> (default the queue name)
            --create-queue               Creates the queue first if needed

        Options of every command:
          --address URL                  Default ROTOR_ADDRESS, or http://localhost:8080
          --token TOKEN                  Default ROTOR_TOKEN

        A DURATION is a number followed by ms, s, m or h, such as 5m.
        """;

    public static async Task<int> Main(string[] args)
    {
        using var stop = new CancellationTokenSource();
        Console.CancelKeyPress += (_, e) =>
        {
            e.Cancel = true;
            stop.Cancel();
        };
        return await RunAsync(args, Console.Out, Console.Error, stop.Token);
    }

    /// <summary>Returns 0 on success, 1 on failure and 2 if the arguments are wrong.</summary>
    public static async Task<int> RunAsync(
        string[] args, TextWriter output, TextWriter error, CancellationToken cancellationToken = default)
    {
        try
        {
            if (args is [] or ["help" or "--help" or "-h", ..])
            {
                output.WriteLine(Usage);
                return args is [] ? 2 : 0;
            }

            var command = args[0];
            string[] allowed = command switch
            {
                "create-queue" or "delete-queue" => ["queue"],
                "list-queues" => [],
                "seed" => ["queue", "tasks", "spread", "payload-bytes", "json-payload", "concurrency", "id-prefix", "create-queue"],
                _ => throw new ArgumentException($"Unknown command '{command}'.")
            };
            var options = Parse(args[1..], [.. allowed, "address", "token"]);
            var queue = allowed.Contains("queue") ? Required(options, "queue") : "";
            var seed = command == "seed" ? SeedSettings.From(options, queue) : null;

            using var client = new RotorClient(new RotorClientOptions
            {
                Address = options.GetValueOrDefault("address")
                    ?? Environment("ROTOR_ADDRESS") ?? "http://localhost:8080",
                Token = options.GetValueOrDefault("token") ?? Environment("ROTOR_TOKEN")
            });

            switch (command)
            {
                case "create-queue":
                    var created = await RetryAsync(
                        () => client.CreateQueueAsync(queue, cancellationToken), error, cancellationToken);
                    output.WriteLine(created ? $"Created queue {queue}." : $"Queue {queue} already exists.");
                    break;
                case "delete-queue":
                    var deleted = await RetryAsync(
                        () => client.DeleteQueueAsync(queue, cancellationToken), error, cancellationToken);
                    output.WriteLine(deleted ? $"Deleted queue {queue}." : $"Queue {queue} does not exist.");
                    break;
                case "list-queues":
                    foreach (var name in await RetryAsync(
                        () => client.ListQueuesAsync(cancellationToken), error, cancellationToken))
                    {
                        output.WriteLine(name);
                    }

                    break;
                default:
                    if (options.ContainsKey("create-queue"))
                    {
                        await RetryAsync(
                            () => client.CreateQueueAsync(queue, cancellationToken), error, cancellationToken);
                    }

                    await SeedAsync(client, seed!, output, error, cancellationToken);
                    break;
            }

            return 0;
        }
        catch (ArgumentException exception)
        {
            error.WriteLine($"{exception.Message} Run 'rotor-cli help' for usage.");
            return 2;
        }
        catch (RpcException exception)
        {
            error.WriteLine($"{exception.StatusCode}: {exception.Status.Detail}");
            return 1;
        }
        catch (OperationCanceledException)
        {
            error.WriteLine("Cancelled.");
            return 1;
        }
    }

    private static async Task SeedAsync(
        RotorClient client, SeedSettings seed, TextWriter output, TextWriter error, CancellationToken cancellationToken)
    {
        var payload = new byte[seed.PayloadBytes];
        long claimed = 0, sent = 0, added = 0;
        using var failed = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var workers = Task.WhenAll(Enumerable.Range(0, seed.Concurrency).Select(_ => Task.Run(SendBatchesAsync)));
        while (await Task.WhenAny(workers, Task.Delay(TimeSpan.FromSeconds(5), failed.Token)) != workers
            && !failed.IsCancellationRequested)
        {
            output.WriteLine($"{seed.Queue}: {Interlocked.Read(ref sent)}/{seed.Tasks}");
        }

        await workers;
        cancellationToken.ThrowIfCancellationRequested();
        output.WriteLine($"{seed.Queue}: seeded {seed.Tasks} tasks, {seed.Tasks - added} of which already existed.");

        async Task SendBatchesAsync()
        {
            long first;
            while ((first = Interlocked.Add(ref claimed, BatchSize) - BatchSize) < seed.Tasks)
            {
                var spreadMs = (long)seed.Spread.TotalMilliseconds;
                var tasks = Enumerable.Range(0, (int)Math.Min(BatchSize, seed.Tasks - first))
                    .Select(i => $"{seed.IdPrefix}-{first + i}")
                    .Select(id => new NewRotorTask(
                        id,
                        seed.JsonPayload ? SamplePayload.Create(id, seed.PayloadBytes) : payload,
                        DateTimeOffset.UtcNow.AddMilliseconds(Random.Shared.NextInt64(spreadMs + 1))))
                    .ToList();
                try
                {
                    var created = await RetryAsync(
                        () => client.EnqueueAsync(seed.Queue, tasks, failed.Token), error, failed.Token);
                    Interlocked.Add(ref added, created.Count(c => c));
                    Interlocked.Add(ref sent, tasks.Count);
                }
                catch when (failed.IsCancellationRequested)
                {
                    // Another worker failed, or the command was cancelled.
                    return;
                }
                catch
                {
                    await failed.CancelAsync();
                    throw;
                }
            }
        }
    }

    // Scripts often run while the server is still starting. Every command is harmless to repeat.
    private static async Task<T> RetryAsync<T>(Func<Task<T>> call, TextWriter error, CancellationToken cancellationToken)
    {
        var deadline = DateTime.UtcNow + UnavailablePatience;
        while (true)
        {
            try
            {
                return await call();
            }
            catch (RpcException exception)
                when (exception.StatusCode == StatusCode.Unavailable && DateTime.UtcNow < deadline)
            {
                error.WriteLine($"Server unavailable, retrying: {exception.Status.Detail}");
                await Task.Delay(1000, cancellationToken);
            }
        }
    }

    private static Dictionary<string, string> Parse(string[] args, string[] allowed)
    {
        var options = new Dictionary<string, string>();
        for (var i = 0; i < args.Length; i++)
        {
            var name = args[i].StartsWith("--", StringComparison.Ordinal) ? args[i][2..] : "";
            if (!allowed.Contains(name))
            {
                throw new ArgumentException($"Unknown option '{args[i]}'.");
            }

            if (name is "create-queue" or "json-payload")
            {
                options[name] = "";
            }
            else if (++i < args.Length)
            {
                options[name] = args[i];
            }
            else
            {
                throw new ArgumentException($"Option --{name} needs a value.");
            }
        }

        return options;
    }

    private static string Required(Dictionary<string, string> options, string name) =>
        options.GetValueOrDefault(name) is { Length: > 0 } value
            ? value
            : throw new ArgumentException($"Option --{name} is required.");

    private static string? Environment(string name) =>
        System.Environment.GetEnvironmentVariable(name) is { Length: > 0 } value ? value : null;

    private sealed record SeedSettings(
        string Queue, long Tasks, TimeSpan Spread, int PayloadBytes, bool JsonPayload, int Concurrency, string IdPrefix)
    {
        public static SeedSettings From(Dictionary<string, string> options, string queue)
        {
            return new SeedSettings(
                queue,
                Number("tasks", Required(options, "tasks"), 1),
                Duration(options.GetValueOrDefault("spread") ?? "0s"),
                (int)Number("payload-bytes", options.GetValueOrDefault("payload-bytes") ?? "256", 0),
                options.ContainsKey("json-payload"),
                (int)Number("concurrency", options.GetValueOrDefault("concurrency") ?? "8", 1),
                options.GetValueOrDefault("id-prefix") ?? queue);
        }

        private static long Number(string name, string value, long min) =>
            long.TryParse(value, NumberStyles.None, CultureInfo.InvariantCulture, out var number)
                && number >= min && number <= int.MaxValue
                ? number
                : throw new ArgumentException($"Option --{name} must be a number of at least {min}.");

        private static TimeSpan Duration(string value)
        {
            var digits = value.TakeWhile(char.IsAsciiDigit).Count();
            var milliseconds = value[digits..] switch
            {
                "ms" => 1,
                "s" => 1_000,
                "m" => 60_000,
                "h" => 3_600_000,
                _ => 0
            };
            return milliseconds > 0 && int.TryParse(value[..digits], out var number)
                ? TimeSpan.FromMilliseconds((long)number * milliseconds)
                : throw new ArgumentException($"'{value}' is not a duration such as 500ms, 30s, 5m or 1h.");
        }
    }
}
