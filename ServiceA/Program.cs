using System.Text.Json;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using OpenTelemetry.Trace;
using ServiceA;
using Shared.Messaging;
using Shared.Messaging.Contracts;
using Shared.Outbox;
using Shared.Telemetry;

var builder = WebApplication.CreateBuilder(args);
builder.AddServiceTelemetry("ServiceA");
builder.Services.AddSingleton(sp => new KafkaProducer(builder.Configuration["Kafka:BootstrapServers"]));

var sqlConnectionString =
    builder.Configuration["Sql:ConnectionString"] ?? throw new Exception("no sql connection string");
builder.Services
    .AddDbContext<AppDbContext>(x => x.UseSqlServer(sqlConnectionString));
builder.Services
    .AddOpenTelemetry()
    .WithTracing(x => x.AddEntityFrameworkCoreInstrumentation())
    .WithMetrics(x => x.AddMeter(OutboxTelemetry.MeterName, OrdersMetrics.MeterName));
builder.Services.AddHostedService<OutboxWorker<AppDbContext>>();

builder.WebHost.UseUrls("http://*:8080");
var app = builder.Build();
app.UseTenantTelemetry();
app.UseRequestPayloadTelemetry();

using (var scope = app.Services.CreateScope())
{
    await scope.ServiceProvider.GetRequiredService<AppDbContext>().Database.EnsureCreatedAsync();
}

app.MapPost("/orders",
    async ([FromHeader(Name = "tenant-id")] string tenantId, OrderRequest request, AppDbContext db, ILogger<Program> logger, CancellationToken cancellationToken) =>
    {
        var message = new OrderCreatedMessage(Guid.NewGuid(), request.Product, request.Quantity, DateTimeOffset.UtcNow);
        logger.LogInformation("Order for {Product} x {Quantity} - {OrderId}", request.Product, request.Quantity, message.OrderId);

        var order = new Order
        {
            Id = message.OrderId,
            Product = request.Product,
            Quantity = request.Quantity,
            CreatedAt = message.CreatedAt,
        };

        var outboxMessage = new TransactionalOutbox
        {
            Topic = KafkaTopics.OrdersCreated,
            Key = message.OrderId.ToString(),
            Payload = JsonSerializer.Serialize(message),
            CreatedAt = message.CreatedAt,
            Headers = new() { ["tenant-id"] = tenantId }
        };

        MessagingTelemetry.InjectTraceContext(outboxMessage.Headers);

        db.Orders.Add(order);
        db.OutboxMessages.Add(outboxMessage);
        await db.SaveChangesAsync(cancellationToken);

        OrdersMetrics.Increment(request.Product);

        return Results.Accepted(value: new { message.OrderId });
    });

app.MapGet("/health", () => Results.Ok("healthy"));

app.Run();