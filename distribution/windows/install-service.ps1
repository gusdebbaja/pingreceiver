<#
.SYNOPSIS
  Installs the pilot agent as a Windows service running as LocalSystem.

.EXAMPLE
  # From an elevated PowerShell, in the repo root, after building the .exe:
  .\distribution\windows\install-service.ps1 -Binary .\_build\otelcol-connectiongraph.exe `
      -OtlpEndpoint https://otel-gateway.example.internal:4318 -NetworkScopeId dc1-prod-zone-a
#>
param(
  [string]$Binary = ".\_build\otelcol-connectiongraph.exe",
  [Parameter(Mandatory = $true)][string]$OtlpEndpoint,
  [string]$NetworkScopeId = "",
  [string]$DeploymentEnvironment = "pilot",
  [string]$HostId = ""
)
$ErrorActionPreference = "Stop"
$Name       = "otelcol-connectiongraph"
$InstallDir = Join-Path $env:ProgramFiles $Name
$DataDir    = Join-Path $env:ProgramData $Name
$Exe        = Join-Path $InstallDir "$Name.exe"
$Config     = Join-Path $DataDir "config.yaml"

New-Item -ItemType Directory -Force -Path $InstallDir, $DataDir | Out-Null
Copy-Item $Binary $Exe -Force
Copy-Item (Join-Path $PSScriptRoot "..\config\windows.yaml") $Config -Force

if (Get-Service $Name -ErrorAction SilentlyContinue) {
  Stop-Service $Name -Force
  sc.exe delete $Name | Out-Null
  Start-Sleep -Seconds 2
}

# The collector writes to the Application event log under its service name.
if (-not [System.Diagnostics.EventLog]::SourceExists($Name)) {
  New-EventLog -LogName Application -Source $Name
}

New-Service -Name $Name -DisplayName "OpenTelemetry Collector (connection_graph)" `
  -BinaryPathName "`"$Exe`" --config `"$Config`"" -StartupType Automatic | Out-Null

# Service-scoped environment variables used by the config.
$envVars = @("OTLP_ENDPOINT=$OtlpEndpoint", "NETWORK_SCOPE_ID=$NetworkScopeId",
             "DEPLOYMENT_ENVIRONMENT=$DeploymentEnvironment", "HOST_ID=$HostId")
Set-ItemProperty -Path "HKLM:\SYSTEM\CurrentControlSet\Services\$Name" -Name Environment `
  -Type MultiString -Value $envVars

# Restart on failure: 10s, 10s, 60s.
sc.exe failure $Name reset= 86400 actions= restart/10000/restart/10000/restart/60000 | Out-Null

Start-Service $Name
Get-Service $Name
Write-Host "Events: Get-EventLog -LogName Application -Source $Name -Newest 20"
Write-Host "Local copy of the output: $DataDir\events.jsonl"
