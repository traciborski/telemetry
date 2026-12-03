using KafkaFlow;
using Shared.Messaging;

namespace Shared.Messaging2;

/// <summary>
/// KafkaFlow-based alternative to <see cref="Shared.Messaging.KafkaProducer"/>. Constructed by KafkaFlow's
/// DI container as a typed producer (registered via
/// <see cref="KafkaFlowMessagingExtensions.AddKafkaProducer2"/>) rather than owning its own
/// Confluent.Kafka producer instance.
///
/// <see cref="MessagingHelper.ToKafkaHeaders"/> is reused as-is to build the header bag: KafkaFlow's own
/// <see cref="MessageHeaders"/> wraps a real <c>Confluent.Kafka.Headers</c> instance internally, so handing
/// it the Confluent headers built by MessagingHelper is a genuine, direct reuse - not a port. Tracing,
/// tenant tagging and W3C trace-context injection happen in <see cref="MessagingTelemetryMiddleware"/>,
/// registered on this producer alongside it.
/// </summary>
public sealed class KafkaProducer2(IMessageProducer<KafkaProducer2> producer)
{
    public Task PublishAsync(string topic, string? key, object value, Dictionary<string, string> headers, CancellationToken cancellationToken) =>
        PublishAsync(topic, key, value, new MessageHeaders(MessagingHelper.ToKafkaHeaders(headers)), cancellationToken);

    public Task PublishAsync(string topic, string? key, object value, IMessageHeaders headers, CancellationToken cancellationToken)
    {
        // KafkaFlow's IMessageProducer.ProduceAsync has no CancellationToken parameter - this is best effort only.
        cancellationToken.ThrowIfCancellationRequested();
        return producer.ProduceAsync(topic, key, value, headers);
    }
}
