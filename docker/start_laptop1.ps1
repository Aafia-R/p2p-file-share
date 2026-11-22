
# docker/start_laptop1.ps1
# Laptop 1: Tracker + Peer 1 (Seeder) + Peer 2 (Downloader)
#
# By default Peer 2 keeps its saved chunks and resumes.
# Add -Fresh to delete Peer 2's saved chunks and manifest first.

param(
    [string]$LanIP,

    [switch]$Fresh
)

$ErrorActionPreference = "Stop"

# Load shared Docker and networking functions.
. (Join-Path $PSScriptRoot "start_common.ps1")


# ------------------------------------------------------------
# 1. Detect and validate this laptop's LAN IP.
# ------------------------------------------------------------

if (-not $LanIP) {
    $LanIP = Get-LanIPv4
}

Test-IPv4Address $LanIP

Write-Host "`nLaptop 1 LAN IP: $LanIP" -ForegroundColor Green
Write-Host "Check this address against ipconfig before continuing."


# ------------------------------------------------------------
# 2. Check Docker and required project files.
# ------------------------------------------------------------

Initialize-Docker

$TestFile = Join-Path $DataDir "testfile.bin"
$ManifestFile = Join-Path $DataDir "manifest.json"

if (-not (Test-Path $TestFile)) {
    throw "data\testfile.bin is missing. Run: python -m tools.make_test_file"
}

if (-not (Test-Path $ManifestFile)) {
    throw "data\manifest.json is missing. Run: python -m tools.make_manifest"
}


# ------------------------------------------------------------
# 3. Start the tracker.
# ------------------------------------------------------------

Write-Host "`nStarting tracker..." -ForegroundColor Cyan

Remove-OldContainer "p2p-tracker"

# logs/ is mounted so the tracker container can write files there too.
# Its console output is saved to logs/ by Remove-OldContainer and
# stop_all.ps1 before the container is removed.
docker run -d --init `
    --name p2p-tracker `
    -p 9000:9000 `
    -p 9001:9001 `
    --mount "type=bind,source=$LogDir,target=/app/logs" `
    $Image

if ($LASTEXITCODE -ne 0) {
    throw "Failed to start tracker."
}


# ------------------------------------------------------------
# 4. Wait for the tracker HTTP status endpoint.
# ------------------------------------------------------------

Write-Host "Waiting for tracker to become ready..."

$trackerReady = $false

for ($i = 0; $i -lt 30; $i++) {
    # Check whether the tracker container is still running.
    $old = $ErrorActionPreference

    try {
        $ErrorActionPreference = "Continue"

        $running = docker inspect -f '{{.State.Running}}' p2p-tracker 2>&1
        $inspectExit = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $old
    }

    if ($inspectExit -ne 0 -or $running -ne "true") {
        docker logs p2p-tracker
        throw "Tracker container stopped. See the log above."
    }

    try {
        $null = Invoke-RestMethod `
            -Uri "http://127.0.0.1:9001/status" `
            -TimeoutSec 2

        $trackerReady = $true
        break
    }
    catch {
        Start-Sleep -Seconds 1
    }
}

if (-not $trackerReady) {
    docker logs p2p-tracker
    throw "Tracker did not become ready within 30 seconds."
}

Write-Host "Tracker is ready." -ForegroundColor Green


# ------------------------------------------------------------
# 5. Start Peer 1 (Seeder).
# ------------------------------------------------------------

Write-Host "`nStarting Peer 1 (Seeder)..." -ForegroundColor Cyan

Start-PeerContainer `
    -ContainerName "p2p-peer1" `
    -PeerID "peer1" `
    -Port 9101 `
    -TrackerIP $LanIP `
    -LanIP $LanIP `
    -IsSeeder $true


# ------------------------------------------------------------
# 6. Wait until the tracker confirms the seeder has 256 chunks.
# ------------------------------------------------------------

Write-Host "`nWaiting for seeder to register with all 256 chunks..."

$seederReady = $false

for ($i = 0; $i -lt 90; $i++) {

    # Fail immediately if the peer container crashes.
    $old = $ErrorActionPreference

    try {
        $ErrorActionPreference = "Continue"

        $running = docker inspect -f '{{.State.Running}}' p2p-peer1 2>&1
        $inspectExit = $LASTEXITCODE
    }
    finally {
        $ErrorActionPreference = $old
    }

    if ($inspectExit -ne 0 -or $running -ne "true") {
        docker logs p2p-peer1
        throw "p2p-peer1 stopped. See the log above."
    }

    # Ask the tracker whether peer1 is alive and has all chunks.
    try {
        $status = Invoke-RestMethod `
            -Uri "http://127.0.0.1:9001/status" `
            -TimeoutSec 2

        $seed = $status.peers | Where-Object {
            $_.peer_id -eq "peer1" -and
            $_.alive -and
            $_.chunks_held -eq 256
        }

        if ($seed) {
            $seederReady = $true
            break
        }
    }
    catch {
        # Tracker may be temporarily unavailable. Retry.
    }

    Start-Sleep -Seconds 1
}

if (-not $seederReady) {
    docker logs p2p-peer1
    throw "Seeder did not register with all 256 chunks within 90 seconds."
}

Write-Host "Seeder registered successfully with 256 chunks." -ForegroundColor Green


# ------------------------------------------------------------
# 7. Start Peer 2 (Downloader).
# ------------------------------------------------------------

Write-Host "`nStarting Peer 2 (Downloader)..." -ForegroundColor Cyan

Start-PeerContainer `
    -ContainerName "p2p-peer2" `
    -PeerID "peer2" `
    -Port 9102 `
    -TrackerIP $LanIP `
    -LanIP $LanIP `
    -Fresh:$Fresh


# ------------------------------------------------------------
# 8. Print deployment information.
# ------------------------------------------------------------

Show-DeploymentInfo `
    -LanIP $LanIP `
    -TrackerIP $LanIP `
    -PeerDescriptions @(
        "Peer 1 (Seeder):     ${LanIP}:9101"
        "Peer 2 (Downloader): ${LanIP}:9102"
    )

Write-Host "`nTracker status API:"
Write-Host "http://${LanIP}:9001/status"

Write-Host "`nDashboard:"
Write-Host "Open dashboard\index.html?tracker=$LanIP in your browser."

Write-Host "`nContainer status:" -ForegroundColor Cyan

docker ps
