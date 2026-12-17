<#
.SYNOPSIS
  Benchmarks the trace queries of the services dashboard straight against the backends: TraceQL metrics against the Tempo
  query-frontend, span-metrics PromQL (`traces_spanmetrics_*`) against Mimir.
.DESCRIPTION
  Queries are read from the dashboard JSON (no hand-copied TraceQL), variables are substituted the way Grafana does
  (${Apps:regex} / ${Namespace:regex} = the variable's "All": allValue or every value of the custom list), range panels use
  step = roundInterval(range / maxDataPoints) like Grafana ($__interval = step, $__range = range, $__rate_interval =
  max(step + 15s, 60s) for the 15 s span-metrics collection interval), instant panels hit the instant endpoints.
  Modes:
    Single - queries one after another (cost of each query)
    Burst  - all queries in parallel (= opening the dashboard; wall time = dashboard load time)
  -Cold sends flush_all to every Tempo memcached before each run (Single: before each query) = first dashboard open.
  Results: printed as a markdown table (paste into BENCHMARKS.md) + raw JSON in bench-results/.
.EXAMPLE
  ./scripts/bench.ps1 -Range 1h -Mode Burst -Cold -Repeat 3 -Label baseline
  ./scripts/bench.ps1 -Range 15m,1h,6h,24h -Mode Single -Cold -Label baseline
  ./scripts/bench.ps1 -Range 15m,1h -End '2026-12-17T13:25' -Cold -Label baseline   # fixed window over a loaded dataset
#>
param(
    [string[]]$Range = @('1h'),
    [ValidateSet('Single', 'Burst')][string]$Mode = 'Burst',
    [switch]$Cold,
    [int]$Repeat = 3,
    [string[]]$Apps,                  # default: All
    [string[]]$Namespace,             # default: All
    # 127.0.0.1, not localhost: on Windows localhost tries ::1 first and adds ~2 s per request
    [string]$TempoUrl = 'http://127.0.0.1:3200',
    [string]$PrometheusUrl = 'http://127.0.0.1:9009/prometheus',
    [string]$Tenant = 'default',
    [string]$Dashboard = (Join-Path $PSScriptRoot '..\observability\grafana\dashboards\elements-universal-otel.json'),
    [string]$Match,                   # only panels whose title matches this regex
    [string]$Label = 'run',
    [int]$TimeoutSec = 120,
    [datetime]$End                    # fixed window end (reproducible dataset); default: now
)
$ErrorActionPreference = 'Stop'

function ConvertTo-Seconds([string]$r) {
    if ($r -notmatch '^(\d+)([smhd])$') { throw "Bad range '$r' (use e.g. 15m, 1h, 24h)" }
    [int]$matches[1] * @{ s = 1; m = 60; h = 3600; d = 86400 }[$matches[2]]
}

function Format-Regex([string[]]$values) {
    $escaped = $values | ForEach-Object { [regex]::Replace($_, '[\\^$*+?.()|\[\]{}/]', '\$0') }
    if ($escaped.Count -eq 1) { return $escaped[0] }
    '(' + ($escaped -join '|') + ')'
}

function Clear-TempoCache {
    $names = podman ps --format '{{.Names}}' | Where-Object { $_ -like 'tempo-memcached-*' }
    foreach ($n in $names) { podman exec $n sh -c 'printf "flush_all\r\nquit\r\n" | nc localhost 11211' | Out-Null }
}

# --- load queries from the dashboard ---
$d = Get-Content -Raw $Dashboard | ConvertFrom-Json -Depth 100
$vars = $d.spec.variables
# Grafana "All" for a custom variable: allValue if set, otherwise every value as an alternation.
function Get-AllRegex([string]$name) {
    $s = ($vars | Where-Object { $_.spec.name -eq $name }).spec
    if ($s.allValue) { return $s.allValue }
    Format-Regex @($s.query -split ',' | ForEach-Object Trim | Where-Object { $_ })
}
$appsRegex = if ($Apps) { Format-Regex $Apps } else { Get-AllRegex 'Apps' }
$nsRegex = if ($Namespace) { Format-Regex $Namespace } else { Get-AllRegex 'Namespace' }

$queries = foreach ($e in $d.spec.elements.PSObject.Properties) {
    $p = $e.Value.spec
    $i = 0
    foreach ($q in $p.data.spec.queries) {
        $s = $q.spec.query.spec
        $isTempo = $q.spec.query.group -eq 'tempo' -and $s.queryType -eq 'traceql'
        $isProm = $q.spec.query.group -eq 'prometheus' -and $s.expr -match 'traces_spanmetrics_'
        if (-not ($isTempo -or $isProm)) { continue }
        if ($Match -and $p.title -notmatch $Match) { continue }
        $i++
        [pscustomobject]@{
            Panel         = if ($i -gt 1) { "$($p.title) #$i" } else { $p.title }
            Source        = if ($isTempo) { 'tempo' } else { 'prometheus' }
            Instant       = if ($isTempo) { $s.metricsQueryType -eq 'instant' } else { [bool]$s.instant }
            MaxDataPoints = $p.data.spec.queryOptions.maxDataPoints
            Query         = $(if ($isTempo) { $s.query } else { $s.expr }).Replace('${Apps:regex}', $appsRegex).Replace('${Namespace:regex}', $nsRegex)
        }
    }
}
if (-not $queries) { throw 'No trace queries matched.' }
Write-Host "$($queries.Count) queries | apps=$appsRegex namespace=$nsRegex | mode=$Mode cold=$Cold repeat=$Repeat"

$invokeText = {
    param($q, $url, $promUrl, $tenant, $start, $end, $timeout)
    # Grafana rangeutil.roundInterval
    function Get-RoundIntervalMs([double]$ms) {
        $table = @(
            @(1500, 1000), @(3500, 2000), @(7500, 5000), @(12500, 10000), @(17500, 15000), @(25000, 20000), @(45000, 30000),
            @(90000, 60000), @(210000, 120000), @(450000, 300000), @(750000, 600000), @(1050000, 900000), @(1500000, 1200000),
            @(2700000, 1800000), @(5400000, 3600000), @(9000000, 7200000), @(16200000, 10800000), @(32400000, 21600000),
            @(86400000, 43200000), @(604800000, 86400000))
        foreach ($t in $table) { if ($ms -lt $t[0]) { return $t[1] } }
        return 604800000
    }
    $sw = [Diagnostics.Stopwatch]::StartNew()
    $mdp = if ($q.MaxDataPoints) { $q.MaxDataPoints } else { 1000 }
    $step = [int]((Get-RoundIntervalMs ([Math]::Max(1000, ($end - $start) * 1000 / $mdp))) / 1000)
    $res = [ordered]@{ Panel = $q.Panel; Source = $q.Source; Ms = 0; Error = $null; Series = 0; InspectedBytes = 0; InspectedSpans = 0; Jobs = 0 }
    if ($q.Source -eq 'prometheus') {
        $promStep = [Math]::Max(15, $step)
        $expr = $q.Query.Replace('$__rate_interval', "$([Math]::Max($promStep + 15, 60))s").Replace('$__interval', "${promStep}s").Replace('$__range', "$($end - $start)s")
        $enc = [uri]::EscapeDataString($expr)
        $uri = if ($q.Instant) { "$promUrl/api/v1/query?query=$enc&time=$end" } else { "$promUrl/api/v1/query_range?query=$enc&start=$start&end=$end&step=$promStep" }
        try {
            $r = Invoke-RestMethod -Uri $uri -Headers @{ 'X-Scope-OrgID' = $tenant } -TimeoutSec $timeout
            $res.Series = @($r.data.result).Count
        }
        catch { $res.Error = ($_.Exception.Message -split "`n")[0] }
        $res.Ms = $sw.ElapsedMilliseconds
        return [pscustomobject]$res
    }
    $enc = [uri]::EscapeDataString($q.Query)
    if ($q.Instant) {
        $uri = "$url/api/metrics/query?q=$enc&start=$start&end=$end"
    }
    else {
        $uri = "$url/api/metrics/query_range?q=$enc&start=$start&end=$end&step=${step}s"
    }
    try {
        $r = Invoke-RestMethod -Uri $uri -Headers @{ 'X-Scope-OrgID' = $tenant } -TimeoutSec $timeout
        $res.Series = @($r.series).Count
        $res.InspectedBytes = [long]$r.metrics.inspectedBytes
        $res.InspectedSpans = [long]$r.metrics.inspectedSpans
        $res.Jobs = [int]$r.metrics.totalJobs
    }
    catch { $res.Error = ($_.Exception.Message -split "`n")[0] }
    $res.Ms = $sw.ElapsedMilliseconds
    [pscustomobject]$res
}.ToString()

$Range = @($Range | ForEach-Object { $_ -split ',' } | Where-Object { $_ })
$all = @()
foreach ($r in $Range) {
    $seconds = ConvertTo-Seconds $r
    for ($n = 1; $n -le $Repeat; $n++) {
        $to = if ($PSBoundParameters.ContainsKey('End')) { ([DateTimeOffset]$End).ToUnixTimeSeconds() } else { [DateTimeOffset]::UtcNow.ToUnixTimeSeconds() }
        $from = $to - $seconds
        if ($Mode -eq 'Burst') {
            if ($Cold) { Clear-TempoCache }
            $sw = [Diagnostics.Stopwatch]::StartNew()
            $results = $queries | ForEach-Object -ThrottleLimit 32 -Parallel {
                $fn = [scriptblock]::Create($using:invokeText)
                & $fn $_ $using:TempoUrl $using:PrometheusUrl $using:Tenant $using:from $using:to $using:TimeoutSec
            }
            $wall = $sw.ElapsedMilliseconds
        }
        else {
            $fn = [scriptblock]::Create($invokeText)
            $results = foreach ($q in $queries) {
                if ($Cold) { Clear-TempoCache }
                & $fn $q $TempoUrl $PrometheusUrl $Tenant $from $to $TimeoutSec
            }
            $wall = ($results | Measure-Object Ms -Sum).Sum
        }
        $all += [pscustomobject]@{ Range = $r; Run = $n; WallMs = $wall; Results = $results }
        $errs = @($results | Where-Object Error).Count
        Write-Host ("  {0} run {1}/{2}: wall {3} ms, errors {4}" -f $r, $n, $Repeat, $wall, $errs)
    }
}

# --- summary ---
function Get-Pct([double[]]$v, [double]$p) {
    $s = $v | Sort-Object
    $s[[Math]::Min($s.Count - 1, [Math]::Ceiling($p * $s.Count) - 1)]
}
$md = [Collections.Generic.List[string]]::new()
$md.Add("### $Label – mode=$Mode, cold=$Cold, repeat=$Repeat, end=$(if ($PSBoundParameters.ContainsKey('End')) { $End.ToString('s') } else { 'now' }), apps=$appsRegex, namespace=$nsRegex")
$md.Add('')
$md.Add('| Range | Wall p50 [ms] | Wall max [ms] | Errors |')
$md.Add('|---|---:|---:|---:|')
foreach ($g in $all | Group-Object Range) {
    $w = [double[]]($g.Group.WallMs)
    $e = ($g.Group.Results | Where-Object Error).Count
    $md.Add("| $($g.Name) | $(Get-Pct $w 0.5) | $(($w | Measure-Object -Maximum).Maximum) | $e |")
}
$md.Add('')
$md.Add('| Range | Panel | p50 [ms] | p95 [ms] | max [ms] | errors | MB inspected | jobs |')
$md.Add('|---|---|---:|---:|---:|---:|---:|---:|')
foreach ($g in $all | Group-Object Range) {
    foreach ($pg in $g.Group.Results | Group-Object Panel) {
        $ms = [double[]]($pg.Group.Ms)
        $err = @($pg.Group | Where-Object Error).Count
        $mb = [Math]::Round((($pg.Group.InspectedBytes | Measure-Object -Maximum).Maximum) / 1MB, 1)
        $jobs = ($pg.Group.Jobs | Measure-Object -Maximum).Maximum
        $md.Add("| $($g.Name) | $($pg.Name) | $(Get-Pct $ms 0.5) | $(Get-Pct $ms 0.95) | $(($ms | Measure-Object -Maximum).Maximum) | $err | $mb | $jobs |")
    }
}
$errors = $all.Results | Where-Object Error | Select-Object -First 5
if ($errors) { $md.Add(''); $md.Add('Errors (first 5):'); $errors | ForEach-Object { $md.Add("- $($_.Panel): $($_.Error)") } }

$outDir = Join-Path $PSScriptRoot '..\bench-results'
New-Item -ItemType Directory -Force $outDir | Out-Null
$stamp = Get-Date -Format 'yyyyMMdd-HHmmss'
$all | ConvertTo-Json -Depth 6 | Set-Content (Join-Path $outDir "$stamp-$Label.json")
$md -join "`n" | Set-Content (Join-Path $outDir "$stamp-$Label.md")
$md -join "`n"
