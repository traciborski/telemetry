<#
.SYNOPSIS
  Synthetic trace load: k6 xk6-client-tracing -> otel-collector:4317 -> Tempo (template: scripts/k6/traces.js).
.EXAMPLE
  ./scripts/load.ps1 -Rate 200 -Duration 30m        # ~200 traces/s (~1000 spans/s)
  ./scripts/load.ps1 -Rate 1000 -Duration 1h -Detach
#>
param(
    [int]$Rate = 100,          # traces per second
    [string]$Duration = '10m',
    [int]$Vus = 50,
    [string]$Namespaces = 'tenant-a,tenant-b,tenant-c',
    [switch]$Detach
)
$ErrorActionPreference = 'Stop'
Push-Location (Join-Path $PSScriptRoot '..')
try {
    $runArgs = @('compose', '--profile', 'load', 'run', '--rm', '--no-deps',
        '-e', "RATE=$Rate", '-e', "DURATION=$Duration", '-e', "VUS=$Vus", '-e', "NAMESPACES=$Namespaces")
    if ($Detach) { $runArgs += '-d' }
    $runArgs += 'k6-tracing'
    Write-Host "podman $($runArgs -join ' ')"
    & podman @runArgs
}
finally { Pop-Location }
