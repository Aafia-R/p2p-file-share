
# docker/start_common.ps1
# Shared functions used by all three laptop startup scripts.

$ErrorActionPreference = "Stop"

$Image = "p2p-file-share"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$DataDir = Join-Path $RepoRoot "data"


# ------------------------------------------------------------
# Detect this laptop's LAN IPv4 address.
# ------------------------------------------------------------

function Get-LanIPv4 {
    # Find the active default network route.
    $route = Get-NetRoute -DestinationPrefix "0.0.0.0/0" |
        Sort-Object RouteMetric |
        Select-Object -First 1

    if (-not $route) {
        throw "Could not find an active default network route. Supply -LanIP manually."
    }

    # Get a usable IPv4 address from that network interface.
    $address = Get-NetIPAddress `
        -InterfaceIndex $route.InterfaceIndex `
        -AddressFamily IPv4 |
        Where-Object {
            $_.IPAddress -ne "127.0.0.1" -and
            -not $_.IPAddress.StartsWith("169.254.")
        } |
        Select-Object -First 1

    if (-not $address) {
        throw "Could not detect a usable LAN IPv4 address. Supply -LanIP manually."
    }

    return $address.IPAddress
}


# ------------------------------------------------------------
# Validate an IPv4 address.
# ------------------------------------------------------------

function Test-IPv4Address {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Address
    )

    # Require four dotted decimal components.
    if ($Address -notmatch '^\d{1,3}(\.\d{1,3}){3}$') {
        throw "Invalid IPv4 address: $Address"
    }

    $parsed = $null

    $valid = [System.Net.IPAddress]::TryParse(
        $Address,
        [ref]$parsed
    )

    if (
        -not $valid -or
        $parsed.AddressFamily -ne [System.Net.Sockets.AddressFamily]::InterNetwork
    ) {
        throw "Invalid IPv4 address: $Address"
    }
}


# ------------------------------------------------------------
# Check Docker Desktop and the required image.
# ------------------------------------------------------------

function Initialize-Docker {
    # Ensure the shared data directory exists.
    if (-not (Test-Path $DataDir)) {
        New-Item -ItemType Directory -Force -Path $DataDir |
            Out-Null
    }

    $old = $ErrorActionPreference

    try {
        # Docker commands may write errors when Docker is unavailable.
        $ErrorActionPreference = "Continue"

        docker info *> $null

        if ($LASTEXITCODE -ne 0) {
            throw "Docker Desktop is not running."
        }

        docker image inspect $Image *> $null

        if ($LASTEXITCODE -ne 0) {
            throw "Docker image '$Image' is missing. Build it first."
        }
    }
    finally {
        $ErrorActionPreference = $old
    }
}


# ------------------------------------------------------------
# Remove an old container with the same name.
# ------------------------------------------------------------

function Remove-OldContainer {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Name
    )

    $old = $ErrorActionPreference

    try {
        # A missing container is normal on the first run.
        $ErrorActionPreference = "Continue"

        docker rm -f $Name 2>&1 | Out-Null
    }
    finally {
        $ErrorActionPreference = $old
    }
}


# ------------------------------------------------------------
# Start one peer container.
# ------------------------------------------------------------

function Start-PeerContainer {
    param(
        [Parameter(Mandatory = $true)]
        [string]$ContainerName,

        [Parameter(Mandatory = $true)]
        [string]$PeerID,

        [Parameter(Mandatory = $true)]
        [int]$Port,

        [Parameter(Mandatory = $true)]
        [string]$TrackerIP,

        [Parameter(Mandatory = $true)]
        [string]$LanIP,

        [bool]$IsSeeder = $false
    )

    # Validate peer ID because it becomes part of a filesystem path.
    if ($PeerID -notmatch '^[A-Za-z0-9_-]+$') {
        throw "Unsafe peer ID: $PeerID"
    }

    # Validate the listening port.
    if ($Port -lt 1 -or $Port -gt 65535) {
        throw "Invalid peer port: $Port"
    }

    # Create this peer's persistent storage directory on the host.
    # peer.py must configure chunk_store to use the matching
    # container path: /app/data/<peer_id>/chunks
    $peerFolder = Join-Path $DataDir "$PeerID\chunks"

    New-Item -ItemType Directory -Force -Path $peerFolder |
        Out-Null

    # Remove an old container before creating a new one.
    Remove-OldContainer $ContainerName

    # Build Docker arguments.
    $dockerArgs = @(
        "run", "-d", "--init",
        "--name", $ContainerName,
        "-p", "${Port}:${Port}",
        "-e", "TRACKER_HOST=$TrackerIP",
        "-e", "TRACKER_PORT=9000",
        "-e", "PEER_HOST=$LanIP",
        "--mount", "type=bind,source=$DataDir,target=/app/data",
        $Image,
        "python", "-m", "peer.peer",
        "--id", $PeerID,
        "--port", "$Port"
    )

    # Seeder imports the original file.
    # Downloaders start with an empty chunk directory.
    if ($IsSeeder) {
        $dockerArgs += "--seed"
    }
    else {
        $dockerArgs += "--fresh"
    }

    Write-Host "Starting $PeerID on port $Port..." -ForegroundColor Cyan

    & docker @dockerArgs

    if ($LASTEXITCODE -ne 0) {
        throw "Failed to start container '$ContainerName'."
    }
}


# ------------------------------------------------------------
# Print deployment information.
# ------------------------------------------------------------

function Show-DeploymentInfo {
    param(
        [Parameter(Mandatory = $true)]
        [string]$LanIP,

        [Parameter(Mandatory = $true)]
        [string]$TrackerIP,

        [string[]]$PeerDescriptions = @()
    )

    Write-Host "`nDeployment started." -ForegroundColor Green

    Write-Host "This laptop LAN IP: $LanIP"
    Write-Host "Tracker address:    ${TrackerIP}:9000"

    foreach ($description in $PeerDescriptions) {
        Write-Host $description
    }

    Write-Host "`nUseful commands:"
    Write-Host "  Check containers: docker ps"
    Write-Host "  View logs:        docker logs <container-name>"
}
