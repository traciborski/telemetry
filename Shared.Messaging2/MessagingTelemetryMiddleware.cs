using System.Diagnostics;
using System.Text;
using KafkaFlow;
using OpenTelemetry.Context.Propagation;
using Shared.Messaging;

namespace Shared.Messaging2;

/// <summary>
/// Ports the tracing/tenant conventions of <see cref="MessagingTelemetry"/> (same <c>Messaging.Kafka</c>
/// ActivitySource instance, same tag names, same <c>tenant-id</c> header) onto KafkaFlow's middleware
/// pipeline. KafkaFlow exposes its own <see cref="IMessageHeaders"/> abstraction instead of
/// Confluent.Kafka's <c>Headers</c>, so the header extraction/injection glue below can't reuse
/// MessagingTelemetry's Confluent-typed helpers as-is - this is the one adapter layer that genuinely has
/// to be re-implemented; everything else (ActivitySource, attribute names, the W3C propagator) is reused
/// directly via the project reference to Shared.Messaging.
///
/// Register this middleware first (outermost) in both the consumer's and the producer's AddMiddlewares
/// chain, so the resulting span covers (de)serialization plus handler/produce execution - matching the
/// span boundaries of KafkaConsumerWorker/KafkaProducer.
/// </summary>
public sealed class MessagingTelemetryMiddleware : IMessageMiddleware
{
    /// <summary>Key used to stash the resolved tenant id on <see cref="IMessageContext.Items"/> so
    /// <see cref="KafkaConsumerWorker2{TValue}"/> doesn't need to re-parse headers.</summary>
    internal const string TenantIdItemKey = MessagingTelemetry.TenantIdAttributeName;

    private static readonly TextMapPropagator Propagator = Propagators.DefaultTextMapPropagator;

    public Task Invoke(IMessageContext context, MiddlewareDelegate next) =>
        context.ConsumerContext is not null
            ? InvokeConsume(context, next)
            : InvokeProduce(context, next);

    private static async Task InvokeConsume(IMessageContext context, MiddlewareDelegate next)
    {
        var topic = context.ConsumerContext.Topic;
        var tenantId = GetTenantId(context.Headers);
        var parentContext = ExtractTraceContext(context.Headers);

        context.Items[TenantIdItemKey] = tenantId;

        using var activity = MessagingTelemetry.ActivitySource.StartActivity($"{topic} process", ActivityKind.Consumer, parentContext);
        activity?.SetTag(MessagingTelemetry.TenantIdAttributeName, tenantId);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("messaging.operation", "process");
        activity?.SetTag("messaging.kafka.message.key", context.Message.Key);

        try
        {
            await next(context);
            context.ConsumerContext.Complete();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            activity?.AddException(ex);
            // Swallow, same as KafkaConsumerWorker.ProcessMessage: don't complete the message, so its
            // offset is never stored and it gets redelivered, instead of taking down the whole worker.
        }
    }

    private static async Task InvokeProduce(IMessageContext context, MiddlewareDelegate next)
    {
        var topic = context.ProducerContext.Topic;
        var tenantId = GetTenantId(context.Headers);
        var parentContext = ExtractTraceContext(context.Headers);

        using var activity = MessagingTelemetry.ActivitySource.StartActivity($"{topic} publish", ActivityKind.Producer, parentContext);
        activity?.SetTag(MessagingTelemetry.TenantIdAttributeName, tenantId);
        activity?.SetTag("messaging.system", "kafka");
        activity?.SetTag("messaging.destination.name", topic);
        activity?.SetTag("messaging.operation", "publish");
        activity?.SetTag("messaging.kafka.message.key", context.Message.Key);

        if (activity is not null)
        {
            InjectTraceContext(activity, context.Headers);
        }

        try
        {
            await next(context);
            activity?.SetTag("messaging.kafka.destination.partition", context.ProducerContext.Partition);
            activity?.SetTag("messaging.kafka.message.offset", context.ProducerContext.Offset);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            activity?.SetStatus(ActivityStatusCode.Error, ex.Message);
            activity?.AddException(ex);
            throw;
        }
    }

    private static string GetTenantId(IMessageHeaders headers)
    {
        var tenantId = TryGetString(headers, MessagingHelper.TenantIdHeaderName);
        return string.IsNullOrWhiteSpace(tenantId)
            ? throw new InvalidOperationException($"Missing required tenant header '{MessagingHelper.TenantIdHeaderName}'.")
            : tenantId;
    }

    private static ActivityContext ExtractTraceContext(IMessageHeaders headers) =>
        Propagator.Extract(default, headers, ExtractHeader).ActivityContext;

    private static void InjectTraceContext(Activity activity, IMessageHeaders headers) =>
        Propagator.Inject(new PropagationContext(activity.Context, default), headers, InjectHeader);

    private static void InjectHeader(IMessageHeaders headers, string key, string value) =>
        headers[key] = Encoding.UTF8.GetBytes(value);

    private static IEnumerable<string> ExtractHeader(IMessageHeaders headers, string key)
    {
        var value = TryGetString(headers, key);
        return value is null ? [] : [value];
    }

    private static string? TryGetString(IMessageHeaders headers, string key)
    {
        byte[]? bytes = null;

        // IMessageHeaders only exposes enumeration (no TryGetValue); take the last match, mirroring
        // Confluent.Kafka.Headers.TryGetLastBytes semantics used by MessagingTelemetry/MessagingHelper.
        foreach (var header in headers)
        {
            if (header.Key == key)
            {
                bytes = header.Value;
            }
        }

        return bytes is null ? null : Encoding.UTF8.GetString(bytes);
    }
}
