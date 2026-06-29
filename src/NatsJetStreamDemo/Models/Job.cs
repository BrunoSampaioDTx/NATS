namespace NatsJetStreamDemo.Models;

// The message that travels through the stream. NATS.Net serializes it to JSON.
public record Job(Guid Id, string Payload);
