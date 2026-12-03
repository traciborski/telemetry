using KafkaFlow;

namespace Shared.Messaging2;

/// <summary>
/// Base class for KafkaFlow-based consumers, mirroring the developer ergonomics of
/// <see cref="Shared.Messaging.KafkaConsumerWorker{TValue}"/>: subclasses only implement
/// <see cref="Handle(string,TValue,CancellationToken)"/>.
///
/// Unlike KafkaConsumerWorker, topic/group id/worker count are NOT constructor arguments here - KafkaFlow
/// requires that configuration to be registered once at the composition root (see
/// <see cref="KafkaFlowMessagingExtensions.AddKafkaConsumerWorker{TWorker,TValue}"/>) because all
/// consumers/producers in a process share a single KafkaFlow bus, instead of each owning its own
/// Confluent.Kafka consumer/producer like today's classes do.
///
/// Parallelism, JSON deserialization, tracing/tenant propagation and offset completion (commit only after
/// a successful Handle, mirroring KafkaConsumerWorker's "commit on success only" semantics) are all
/// delegated to KafkaFlow's own worker pool + <see cref="MessagingTelemetryMiddleware"/>, both wired up by
/// the same extension method - this class only has to implement the message handling itself.
/// </summary>
public abstract class KafkaConsumerWorker2<TValue> : IMessageHandler<TValue>
{
    public Task Handle(IMessageContext context, TValue message)
    {
        var tenantId = (string)context.Items[MessagingTelemetryMiddleware.TenantIdItemKey];
        return Handle(tenantId, message, context.ConsumerContext.WorkerStopped);
    }

    protected abstract Task Handle(string tenantId, TValue message, CancellationToken cancellationToken);
}
