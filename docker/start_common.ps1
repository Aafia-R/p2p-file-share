
# docker/start_common.ps1
# Shared functions used by all three laptop startup scripts.

$ErrorActionPreference = "Stop"

$Image = "p2p-file-share"
$RepoRoot = Split-Path -Parent $PSScriptRoot
$DataDir = Join-Path $RepoRoot "data"

# Host folder for all logs, bind-mounted into every container at
# /app/logs: peer CSV event logs (<peer_id>.csv) are written there
# directly, and console output is exported there before a container
# is removed (<container>_<timestamp>.log).
$LogDir = Join-Path $RepoRoot "logs"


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

function Initialize-LogDir {
    # A type=bind mount fails if its source folder does not exist.
    if (-not (Test-Path -LiteralPath $LogDir)) {
        New-Item -ItemType Directory -Force -Path $LogDir |
            Out-Null
    }
}


function Initialize-Docker {
    # Ensure the shared data directory exists.
    if (-not (Test-Path $DataDir)) {
        New-Item -ItemType Directory -Force -Path $DataDir |
            Out-Null
    }

    # Ensure the shared logs directory exists (mounted into containers).
    Initialize-LogDir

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
# Save a container's console output before it is removed.
# ------------------------------------------------------------
# Writes "docker logs --timestamps <Name>" to
#   logs/<Name>_<yyyyMMdd-HHmmss-fff>.log
# Docker deletes a container's console output together with the
# container, and the tracker has no other log.
#
# Never throws and never blocks cleanup: any problem is a warning.
# A container that does not exist yet (first run) is skipped quietly,
# and a container with no output produces no file.
#
# PowerShell 5.1 notes:
#   - docker's stderr is merged with 2>&1 while the preference is
#     "Continue", so stderr lines arrive as ErrorRecord objects
#     instead of stopping the script; both kinds are turned into text.
#   - The file is written with .NET as UTF-8 without BOM ("> file"
#     and Out-File would write UTF-16 in Windows PowerShell 5.1).

function Export-ContainerLog {
    param(
        [Parameter(Mandatory = $true)]
        [string]$Name
    )

    $old = $ErrorActionPreference
    $oldEncoding = $null

    try {
        $ErrorActionPreference = "Continue"

        # Container names become part of a file name.
        if ($Name -notmatch '^[A-Za-z0-9][A-Za-z0-9_.-]*$') {
            Write-Warning "Not saving console log of '$Name': unexpected container name."
            return
        }

        # Does the container exist? "No such ..." is the normal first run.
        $inspect = @(& docker container inspect --format "{{.Id}}" $Name 2>&1)

        if ($LASTEXITCODE -ne 0) {
            $reason = ($inspect | ForEach-Object { "$_" }) -join " "

            if ($reason -notmatch 'No such') {
                Write-Warning ("Could not check container '$Name' before removing it, " +
                               "so its console log was not saved: $reason")
            }

            return
        }

        # Decode docker's output as UTF-8 (the console default is the
        # OEM code page). Not possible in every host; then keep default.
        try {
            $oldEncoding = [Console]::OutputEncoding
            [Console]::OutputEncoding = New-Object System.Text.UTF8Encoding($false)
        }
        catch {
            $oldEncoding = $null
        }

        $lines = @(& docker logs --timestamps $Name 2>&1 | ForEach-Object {
            if ($_ -is [System.Management.Automation.ErrorRecord]) {
                $_.Exception.Message
            }
            else {
                "$_"
            }
        })
        $exitCode = $LASTEXITCODE

        if ($exitCode -ne 0) {
            Write-Warning ("Could not read console log of '$Name' (docker exit code $exitCode): " +
                           ($lines -join " "))
            return
        }

        if ($lines.Count -eq 0) {
            return          # container produced no console output
        }

        Initialize-LogDir

        $stamp = Get-Date -Format "yyyyMMdd-HHmmss-fff"
        $path = Join-Path $LogDir "${Name}_$stamp.log"
        $n = 2

        while (Test-Path -LiteralPath $path) {
            $path = Join-Path $LogDir "${Name}_${stamp}_$n.log"
            $n++
        }

        [System.IO.File]::WriteAllLines(
            $path,
            [string[]]$lines,
            (New-Object System.Text.UTF8Encoding($false))
        )

        Write-Host "Saved console log of $Name to $path"
    }
    catch {
        Write-Warning "Could not save console log of '$Name': $($_.Exception.Message)"
    }
    finally {
        if ($null -ne $oldEncoding) {
            try { [Console]::OutputEncoding = $oldEncoding } catch { }
        }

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

    # Save its console output first; this never throws.
    Export-ContainerLog -Name $Name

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
# Delete one downloader's saved progress (deliberate fresh start).
# ------------------------------------------------------------
# Removes exactly what "peer.py --fresh" removes, and nothing else:
#   data/<peer_id>/chunks, data/<peer_id>/manifest.json,
#   data/<peer_id>/testfile.bin
# Done on the host instead of passing --fresh into the container,
# because Docker saves a container's command line: a container
# created with --fresh would wipe itself again on every restart.
#
# Link safety: a junction or symbolic link anywhere in what would be
# deleted could make the deletion reach data OUTSIDE data/<peer_id>
# (some Windows PowerShell 5.1 builds follow junctions during
# Remove-Item -Recurse). So the function works in two phases:
#   1. inspect EVERYTHING that would be deleted (the peer folder,
#      chunks and every entry under it, manifest.json, testfile.bin)
#      and refuse if any of it is a link or has the wrong type;
#   2. only then delete.
# A refusal therefore never leaves a half-cleared peer behind.
# Items are found by listing their parent folder, so broken
# ("dangling") links are detected too (Test-Path reports them as
# missing). Hard links are allowed: deleting one name of a hard-linked
# file never changes the file's other names.

function Clear-PeerData {
    param(
        [Parameter(Mandatory = $true)]
        [string]$PeerID
    )

    # The peer ID becomes a folder name; never let it leave data/.
    if ($PeerID -notmatch '^[A-Za-z0-9_-]+$') {
        throw "Unsafe peer ID: $PeerID"
    }

    $reparse = [System.IO.FileAttributes]::ReparsePoint

    # ---- Phase 1: inspect only. Nothing is deleted in this phase.
    # Every listing uses -ErrorAction Stop: a folder that cannot be read
    # (permissions, I/O error) must abort here, never be skipped, whatever
    # $ErrorActionPreference the caller has set.

    $rootItem = Get-ChildItem -LiteralPath $DataDir -Force -ErrorAction Stop |
        Where-Object { $_.Name -eq $PeerID } |
        Select-Object -First 1

    if (-not $rootItem) {
        return          # nothing saved yet for this peer
    }

    if ($rootItem.Attributes -band $reparse) {
        throw "Refusing to clear $($rootItem.FullName): it is a link (junction or symbolic link)."
    }

    if (-not $rootItem.PSIsContainer) {
        throw "Refusing to clear $($rootItem.FullName): it is not a folder."
    }

    # Direct children of the peer folder, by name (case-insensitive).
    $children = @{}
    foreach ($child in Get-ChildItem -LiteralPath $rootItem.FullName -Force -ErrorAction Stop) {
        $children[$child.Name] = $child
    }

    $toDelete = @()

    $chunks = $children["chunks"]

    if ($chunks) {
        if ($chunks.Attributes -band $reparse) {
            throw "Refusing to clear ${PeerID}: $($chunks.FullName) is a link (junction or symbolic link)."
        }

        if (-not $chunks.PSIsContainer) {
            throw "Refusing to clear ${PeerID}: $($chunks.FullName) is not a folder."
        }

        # Walk the whole chunks tree by hand. A link is reported, never
        # entered, so the walk itself cannot leave the peer folder.
        $pending = New-Object System.Collections.Stack
        $pending.Push($chunks.FullName)

        while ($pending.Count -gt 0) {
            foreach ($entry in Get-ChildItem -LiteralPath $pending.Pop() -Force -ErrorAction Stop) {
                if ($entry.Attributes -band $reparse) {
                    throw "Refusing to clear ${PeerID}: $($entry.FullName) is a link (junction or symbolic link)."
                }

                if ($entry.PSIsContainer) {
                    $pending.Push($entry.FullName)
                }
            }
        }

        $toDelete += @{ Path = $chunks.FullName; Recurse = $true }
    }

    foreach ($name in @("manifest.json", "testfile.bin")) {
        $file = $children[$name]

        if (-not $file) {
            continue
        }

        if ($file.Attributes -band $reparse) {
            throw "Refusing to clear ${PeerID}: $($file.FullName) is a link (junction or symbolic link)."
        }

        if ($file.PSIsContainer) {
            throw "Refusing to clear ${PeerID}: $($file.FullName) is a folder, expected a file."
        }

        $toDelete += @{ Path = $file.FullName; Recurse = $false }
    }

    # ---- Phase 2: every target passed the checks; delete them.

    foreach ($target in $toDelete) {
        Remove-Item -LiteralPath $target.Path -Recurse:$target.Recurse -Force
    }

    Write-Host "Cleared saved chunks and manifest of $PeerID (fresh start)." -ForegroundColor Yellow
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

        [bool]$IsSeeder = $false,

        # Downloaders only: delete saved chunks/manifest first.
        # Default is to keep them, so an interrupted download resumes.
        [switch]$Fresh
    )

    # Validate peer ID because it becomes part of a filesystem path.
    if ($PeerID -notmatch '^[A-Za-z0-9_-]+$') {
        throw "Unsafe peer ID: $PeerID"
    }

    # Validate the listening port.
    if ($Port -lt 1 -or $Port -gt 65535) {
        throw "Invalid peer port: $Port"
    }

    # Remove an old container before creating a new one.
    # (Must happen before Clear-PeerData, so no running peer is
    # still writing to the folder being cleared.)
    Remove-OldContainer $ContainerName

    # Fresh start only when explicitly requested, and never for the
    # seeder (it re-imports and re-verifies its chunks on every start).
    if ($Fresh -and -not $IsSeeder) {
        Clear-PeerData -PeerID $PeerID
    }

    # Create this peer's persistent storage directory on the host.
    # peer.py must configure chunk_store to use the matching
    # container path: /app/data/<peer_id>/chunks
    $peerFolder = Join-Path $DataDir "$PeerID\chunks"

    New-Item -ItemType Directory -Force -Path $peerFolder |
        Out-Null

    # Host logs folder: peer.py writes /app/logs/<peer_id>.csv there.
    Initialize-LogDir

    # Build Docker arguments.
    $dockerArgs = @(
        "run", "-d", "--init",
        "--name", $ContainerName,
        "-p", "${Port}:${Port}",
        "-e", "TRACKER_HOST=$TrackerIP",
        "-e", "TRACKER_PORT=9000",
        "-e", "PEER_HOST=$LanIP",
        "--mount", "type=bind,source=$DataDir,target=/app/data",
        "--mount", "type=bind,source=$LogDir,target=/app/logs",
        $Image,
        "python", "-m", "peer.peer",
        "--id", $PeerID,
        "--port", "$Port"
    )

    # Seeder imports the original file.
    # Downloaders never get --fresh: they keep whatever is in
    # data/<peer_id>/ and resume, also after "docker restart".
    if ($IsSeeder) {
        $dockerArgs += "--seed"
    }

    $mode = if ($IsSeeder) { "seeder" }
            elseif ($Fresh) { "fresh download" }
            else { "resume if data exists" }

    Write-Host "Starting $PeerID on port $Port ($mode)..." -ForegroundColor Cyan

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
