using System.Diagnostics;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;

namespace Shared.Telemetry;

public static class RequestPayloadTelemetryExtensions
{
    public const string PayloadAttributeName = "payload";

    /// <summary>
    /// Tags the current Activity (span) of every HTTP request with a 'payload' attribute
    /// containing the raw request (method, path, query, headers and body).
    /// </summary>
    public static IApplicationBuilder UseRequestPayloadTelemetry(this IApplicationBuilder app)
    {
        return app.Use(async (context, next) =>
        {
            var request = context.Request;

            var body = string.Empty;
            if (request.ContentLength is > 0)
            {
                request.EnableBuffering();
                using var reader = new StreamReader(request.Body, Encoding.UTF8, detectEncodingFromByteOrderMarks: false, leaveOpen: true);
                body = await reader.ReadToEndAsync();
                request.Body.Position = 0;
            }

            var headers = string.Join("; ", request.Headers.Select(h => $"{h.Key}={string.Join(",", h.Value.ToArray())}"));

            var payload = $"{request.Method} {request.Path}{request.QueryString} | Headers: {headers} | Body: {body}";

            Activity.Current?.SetTag(PayloadAttributeName, payload);

            await next();
        });
    }
}
