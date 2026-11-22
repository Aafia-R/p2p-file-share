
# docker/start_laptop3.ps1
# Laptop 3: Peer 5 (downloader).
# Tracker runs on Laptop 1.
#
# By default Peer 5 keeps its saved chunks and resumes.
# Add -Fresh to delete Peer 5's saved chunks and manifest first.

param(
    [Parameter(Mandatory = $true)]
    [string]$TrackerIP,

    [string]$LanIP,

    [switch]$Fresh
)

$ErrorActionPreference = "Stop"

# Load shared Docker helpers.
. (Join-Path $PSScriptRoot "start_common.ps1")

Write-Host "`nStarting P2P deployment on Laptop 3..." -ForegroundColor Cyan

# Detect this laptop's LAN IP if not supplied.
if (-not $LanIP) {
    $LanIP = Get-LanIPv4
}

# These functions throw on invalid addresses.
Test-IPv4Address $TrackerIP
Test-IPv4Address $LanIP

Write-Host "Laptop 3 LAN IP:     $LanIP" -ForegroundColor Green
Write-Host "Laptop 1 tracker IP: $TrackerIP" -ForegroundColor Green
Write-Host "Check both against ipconfig before continuing." -ForegroundColor Yellow

# Check Docker and the project image.
Initialize-Docker

# Check the tracker HTTP status endpoint (port 9001).
Write-Host "`nChecking tracker at ${TrackerIP}:9001..."

try {
    $null = Invoke-RestMethod `
        -Uri "http://${TrackerIP}:9001/status" `
        -TimeoutSec 5
}
catch {
    throw ("Cannot reach the tracker at ${TrackerIP}:9001. " +
           "Is it running on Laptop 1? Is the firewall open for ports 9000 and 9001? " +
           "Does the Wi-Fi allow laptop-to-laptop traffic?")
}

Write-Host "Tracker is reachable." -ForegroundColor Green

# Check the tracker registration port (9000).
Write-Host "Checking tracker TCP port 9000..."

if (-not (Test-NetConnection `
    -ComputerName $TrackerIP `
    -Port 9000 `
    -InformationLevel Quiet)) {

    throw "Tracker port 9000 is not reachable from this laptop. Check the firewall on Laptop 1."
}

Write-Host "Tracker TCP port 9000 is reachable." -ForegroundColor Green

# Start peer5 as a downloader.
Start-PeerContainer `
    -ContainerName "p2p-peer5" `
    -PeerID "peer5" `
    -Port 9101 `
    -TrackerIP $TrackerIP `
    -LanIP $LanIP `
    -Fresh:$Fresh

# Display deployment information.
Show-DeploymentInfo `
    -LanIP $LanIP `
    -TrackerIP $TrackerIP `
    -PeerDescriptions @(
        "Peer 5 (Downloader): ${LanIP}:9101"
    )

Write-Host "`nContainer status:" -ForegroundColor Cyan
docker ps
