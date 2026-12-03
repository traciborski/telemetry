using System.Text;
using Confluent.Kafka;

namespace Shared.Messaging;

public static class MessagingHelper
{
    public const string TenantIdHeaderName = "tenant-id";

    public static string GetTenantId(Headers headers)
    {
        var tenantId = headers.TryGetLastBytes(TenantIdHeaderName, out var bytes) ? Encoding.UTF8.GetString(bytes) : null;
        return string.IsNullOrWhiteSpace(tenantId) ? throw new InvalidOperationException($"Missing required tenant header '{TenantIdHeaderName}'.") : tenantId;
    }

    public static string GetTenantId(IDictionary<string, string> headers)
    {
        headers.TryGetValue(TenantIdHeaderName, out var tenantId);
        return string.IsNullOrWhiteSpace(tenantId) ? throw new InvalidOperationException($"Missing required tenant header '{TenantIdHeaderName}'.") : tenantId;
    }

    public static void SetTenantId(Headers headers, string tenantId)
    {
        headers.Remove(TenantIdHeaderName);
        headers.Add(TenantIdHeaderName, Encoding.UTF8.GetBytes(tenantId));
    }

    public static void SetTenantId(IDictionary<string, string> headers, string tenantId)
        => headers[TenantIdHeaderName] = tenantId;

    public static Headers ToKafkaHeaders(IDictionary<string, string> headers)
    {
        var result = new Headers();

        foreach (var (key, value) in headers)
        {
            result.Add(key, Encoding.UTF8.GetBytes(value));
        }

        return result;
    }
}
