using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace Rotor.Cli;

/// <summary>
/// The JSON payload of load test tasks. The Java load test client writes the same.
/// </summary>
public static class SamplePayload
{
    private static readonly string[] Words =
        ["order", "invoice", "retry", "customer", "shipment", "pending", "priority", "warehouse", "payment", "review",
            "express", "account", "region", "north", "south", "gift"];

    /// <summary>Notes pad the object to <paramref name="size"/> bytes, if the other fields leave room.</summary>
    public static byte[] Create(string taskId, int size)
    {
        var customer = Random.Shared.Next(100_000);
        var amount = Random.Shared.Next(100, 100_000) / 100m;
        var start = string.Create(
            System.Globalization.CultureInfo.InvariantCulture,
            $"{{\"task\":{JsonSerializer.Serialize(taskId)},\"customer\":{customer},\"amount\":{amount},"
            + $"\"iteration\":0,\"updatedAt\":{DateTimeOffset.UtcNow.ToUnixTimeMilliseconds()},\"notes\":\"");
        var length = Math.Max(0, size - Encoding.UTF8.GetByteCount(start) - 2);
        var notes = new StringBuilder();
        while (notes.Length < length)
        {
            notes.Append(Words[Random.Shared.Next(Words.Length)]).Append(' ');
        }

        notes.Length = length;
        return Encoding.UTF8.GetBytes($"{start}{notes}\"}}");
    }

    /// <summary>The payload of the task's next run, or a new one if it has no such JSON.</summary>
    public static byte[] Next(string taskId, ReadOnlySpan<byte> payload, int size)
    {
        try
        {
            if (JsonNode.Parse(payload) is JsonObject json && json["iteration"] is JsonValue iteration)
            {
                json["iteration"] = iteration.GetValue<long>() + 1;
                json["updatedAt"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
                return JsonSerializer.SerializeToUtf8Bytes(json);
            }
        }
        catch (JsonException)
        {
        }

        return Create(taskId, size);
    }
}
