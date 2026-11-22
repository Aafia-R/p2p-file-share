
# docker/stop_all.ps1
# Stop and remove all P2P project containers on this laptop.

$ErrorActionPreference = "Stop"

# Shared helpers (Export-ContainerLog, $LogDir).
. (Join-Path $PSScriptRoot "start_common.ps1")

Write-Host "`nStopping P2P containers..." -ForegroundColor Cyan

$old = $ErrorActionPreference

try {
    # Docker may write to stderr; check exit codes ourselves.
    $ErrorActionPreference = "Continue"

    # Find every container (running or stopped) whose name contains "p2p-".
    $found = docker ps -a --filter "name=p2p-" --format "{{.Names}}" 2>$null

    if ($LASTEXITCODE -ne 0) {
        throw "Could not list containers. Is Docker Desktop running?"
    }

    $names = @($found | Where-Object { $_ -and $_.Trim() })

    if ($names.Count -eq 0) {
        Write-Host "No P2P containers found." -ForegroundColor Green
    }
    else {
        # Save each container's console output (e.g. the tracker's) to
        # logs/ first. A failed export is only a warning: cleanup goes on.
        foreach ($name in $names) {
            Export-ContainerLog -Name $name.Trim()
        }

        docker rm -f @names 2>&1 | Out-Null

        if ($LASTEXITCODE -ne 0) {
            throw "Docker could not remove: $($names -join ', ')"
        }

        Write-Host "Removed: $($names -join ', ')" -ForegroundColor Green
    }
}
finally {
    $ErrorActionPreference = $old
}

Write-Host "Check remaining containers with: docker ps -a"
