using KafkaFlow;
using KafkaFlow.Configuration;
using KafkaFlow.Serializer;
using Microsoft.Extensions.DependencyInjection;

namespace Shared.Messaging2;

/// <summary>
/// Composition-root helpers for the KafkaFlow-based alternative messaging stack.
///
/// KafkaFlow uses a single shared bus per process - every consumer/producer is declared up front via
/// <c>AddKafka</c>/<c>AddCluster</c> - unlike Shared.Messaging's KafkaConsumerWorker/KafkaProducer, which
/// are independent, self-contained objects you can <c>new</c> up or register individually. These helpers
/// keep the call-site as close as possible to that AddSingleton&lt;KafkaProducer&gt;() /
/// AddHostedService&lt;TWorker&gt;() ergonomics, e.g.:
/// <code>
/// builder.Services.AddKafkaFlowMessaging(builder.Configuration["Kafka:BootstrapServers"], cluster =&gt; cluster
///     .AddKafkaProducer2()
///     .AddKafkaConsumerWorker&lt;OrderCreatedConsumer2, OrderCreatedMessage&gt;(KafkaTopics.OrdersCreated, groupId: "service-b"));
/// </code>
///
/// Deliberately does not call UseLogHandler/UseConsoleLog: KafkaFlow defaults to its built-in
/// NullLogHandler when none is configured, which matches this repository's convention that libraries
/// should only emit traces, not logs.
/// </summary>
public static class KafkaFlowMessagingExtensions
{
    /// <summary>
    /// Registers a single KafkaFlow cluster (bus) for the process and starts/stops it with the host,
    /// exactly like <see cref="Microsoft.Extensions.Hosting.BackgroundService"/>-derived workers do today.
    /// </summary>
    public static IServiceCollection AddKafkaFlowMessaging(this IServiceCollection services, string? bootstrapServers, Action<IClusterConfigurationBuilder> configureCluster)
    {
        ArgumentNullException.ThrowIfNull(configureCluster);
        var brokers = bootstrapServers ?? throw new InvalidOperationException("no kafka");

        return services.AddKafkaFlowHostedService(kafka => kafka
            .AddCluster(cluster =>
            {
                cluster.WithBrokers([brokers]);
                configureCluster(cluster);
            }));
    }

    /// <summary>
    /// Registers a <see cref="KafkaConsumerWorker2{TValue}"/> subclass as a KafkaFlow consumer: JSON
    /// deserialization, tracing/tenant propagation and manual offset completion (commit only after a
    /// successful Handle) via <see cref="MessagingTelemetryMiddleware"/>.
    /// </summary>
    public static IClusterConfigurationBuilder AddKafkaConsumerWorker<TWorker, TValue>(this IClusterConfigurationBuilder cluster, string topic, string groupId, int workerCount = 4)
        where TWorker : KafkaConsumerWorker2<TValue>
    {
        return cluster.AddConsumer(consumer => consumer
            .Topic(topic)
            .WithGroupId(groupId)
            .WithAutoOffsetReset(AutoOffsetReset.Earliest)
            .WithBufferSize(100)
            .WithWorkersCount(workerCount)
            .WithManualMessageCompletion()
            .AddMiddlewares(middlewares => middlewares
                .Add<MessagingTelemetryMiddleware>()
                .AddDeserializer<JsonCoreDeserializer>()
                .AddTypedHandlers(handlers => handlers.AddHandler<TWorker>())));
    }

    /// <summary>
    /// Registers <see cref="KafkaProducer2"/> as a typed KafkaFlow producer with JSON serialization and the
    /// same tracing/tenant middleware used by <see cref="AddKafkaConsumerWorker{TWorker,TValue}"/>.
    /// </summary>
    public static IClusterConfigurationBuilder AddKafkaProducer2(this IClusterConfigurationBuilder cluster, string? defaultTopic = null)
    {
        // AddProducer<KafkaProducer2>() below only registers IMessageProducer<KafkaProducer2> - KafkaFlow
        // does not automatically make KafkaProducer2 itself resolvable, so it has to be added explicitly
        // (mirrors today's builder.Services.AddSingleton<KafkaProducer>() call in each service's Program.cs).
        cluster.DependencyConfigurator.Add<KafkaProducer2>(InstanceLifetime.Singleton);

        return cluster.AddProducer<KafkaProducer2>(producer =>
        {
            if (!string.IsNullOrEmpty(defaultTopic))
            {
                producer.DefaultTopic(defaultTopic);
            }

            producer
                .WithAcks(Acks.Leader)
                .AddMiddlewares(middlewares => middlewares
                    .Add<MessagingTelemetryMiddleware>()
                    .AddSerializer<JsonCoreSerializer>());
        });
    }
}
