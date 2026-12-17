<#
  Times span-metrics (Mimir) equivalents of the elements-universal-otel Tempo panels, all in parallel (= dashboard open).
  Every query runs as a range query (30 points over -Range), the heaviest form a panel can take.
  Example: ./scripts/bench-promql.ps1 -Range 1h -Repeat 3
#>
param(
    [string]$Range = '1h',
    [int]$Repeat = 3,
    [datetime]$End = (Get-Date).ToUniversalTime()
)
$ErrorActionPreference = 'Stop'
$base = 'http://127.0.0.1:9009/prometheus/api/v1/query_range'
$c = 'traces_spanmetrics_calls_total'
$l = 'traces_spanmetrics_latency_bucket'
$srv = 'span_kind="SPAN_KIND_SERVER"'
$http = "$srv,http_request_method!=`"`""
$kafka = 'span_kind="SPAN_KIND_CONSUMER",messaging_system="kafka",messaging_operation_type="process"'
$r = "[$Range]"
$queries = [ordered]@{
    'Incoming HTTP requests with 5xx (count)'   = "sum by (service) (increase($c{$srv,http_response_status_code=~`"5..`"}$r))"
    'Incoming HTTP requests with 4xx'           = "sum by (service) (increase($c{$srv,http_response_status_code=~`"4..`"}$r))"
    'Incoming HTTP requests with 5xx (%)'       = "100 * sum by (service) (increase($c{$srv,http_response_status_code=~`"5..`"}$r)) / sum by (service) (increase($c{$http}$r))"
    'Requests by operation and status'          = "sum by (span_name, http_response_status_code) (increase($c{$srv,http_response_status_code!=`"`"}$r))"
    'Incoming HTTP requests by service'         = "sum by (service) (increase($c{$http}$r))"
    'Incoming HTTP requests over time'          = "sum by (service) (rate($c{$http}[2m]))"
    'Top 15 operations by 5xx count'            = "topk(15, sum by (span_name) (increase($c{$srv,http_response_status_code=~`"5..`"}$r)))"
    'Top 15 operations by volume'               = "topk(15, sum by (span_name) (increase($c{$http}$r)))"
    'Failed spans by service'                   = "sum by (service) (increase($c{span_kind=~`"SPAN_KIND_SERVER|SPAN_KIND_CONSUMER`",status_code=`"STATUS_CODE_ERROR`"}$r))"
    'Failed outgoing HTTP requests'             = "sum by (service) (increase($c{span_kind=`"SPAN_KIND_CLIENT`",http_response_status_code=~`"[45]..`"}$r))"
    'P99 by service'                            = "histogram_quantile(0.99, sum by (le, service) (rate($l{$http}$r)))"
    'P99 by operation top 15'                   = "topk(15, histogram_quantile(0.99, sum by (le, span_name) (rate($l{$http}$r))))"
    'Kafka consumer processing by service'      = "sum by (service) (increase($c{$kafka}$r))"
    'Top 15 failed Kafka consumer operations'   = "topk(15, sum by (span_name) (increase($c{$kafka,status_code=`"STATUS_CODE_ERROR`"}$r)))"
    'Kafka P99 by service and operation'        = "histogram_quantile(0.99, sum by (le, service, span_name) (rate($l{$kafka}$r)))"
}
if ($Range -notmatch '^(\d+)([mhd])$') { throw "Range like 15m, 1h, 7d" }
$seconds = [int]$Matches[1] * @{ m = 60; h = 3600; d = 86400 }[$Matches[2]]
$to = [DateTimeOffset]$End
$from = $to.AddSeconds(-$seconds)
$step = [Math]::Max(15, [int]($seconds / 30))
$window = "start=$($from.ToUnixTimeSeconds())&end=$($to.ToUnixTimeSeconds())&step=$step"
for ($i = 1; $i -le $Repeat; $i++) {
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $res = $queries.GetEnumerator() | ForEach-Object -ThrottleLimit 32 -Parallel {
        $q = [uri]::EscapeDataString($_.Value)
        $uri = "$($using:base)?query=$q&$($using:window)"
        $t = [Diagnostics.Stopwatch]::StartNew()
        try { $r = Invoke-RestMethod -Uri $uri -Headers @{ 'X-Scope-OrgID' = 'default' } -TimeoutSec 60; $ok = $r.status -eq 'success'; $n = $r.data.result.Count }
        catch { $ok = $false; $n = 0 }
        [pscustomobject]@{ Panel = $_.Key; Ms = $t.ElapsedMilliseconds; Ok = $ok; Series = $n }
    }
    "run $i/$Repeat`: wall $($sw.ElapsedMilliseconds) ms, errors $(@($res | Where-Object { -not $_.Ok }).Count)"
    if ($i -eq $Repeat) { $res | Sort-Object Panel | Format-Table -AutoSize | Out-String -Width 200 }
}
