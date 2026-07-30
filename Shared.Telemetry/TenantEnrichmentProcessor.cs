using System.Diagnostics;
using OpenTelemetry;

namespace Shared.Telemetry;

public sealed class TenantEnrichmentProcessor : BaseProcessor<Activity>
{
    public override void OnStart(Activity activity)
    {
        if (activity.GetTagItem(TenantTelemetryExtensions.TenantIdAttributeName) is not null)
        {
            return;
        }

        // if parent tenant id != tenant id  => exception

        for (var parent = activity.Parent; parent is not null; parent = parent.Parent)
        {
            var tenantId = parent.GetTagItem(TenantTelemetryExtensions.TenantIdAttributeName);
            if (tenantId is not null)
            {
                activity.SetTag(TenantTelemetryExtensions.TenantIdAttributeName, tenantId);
                return;
            }
        }
    }
}
