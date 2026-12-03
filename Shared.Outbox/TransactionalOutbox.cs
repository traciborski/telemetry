namespace Shared.Outbox;

public class TransactionalOutbox
{
    public long Id { get; set; }

    public required string Topic { get; init; }

    public required string? Key { get; init; }

    public required string Payload { get; init; }

    public required DateTimeOffset CreatedAt { get; init; }

    public required Dictionary<string, string> Headers { get; init; } 
}
