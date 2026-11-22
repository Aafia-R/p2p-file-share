# tests/test_start_common.ps1
# Tests for the downloader resume / -Fresh behaviour of the Docker
# startup scripts. Docker is NOT used: a stub "docker" function
# records every call. All files are created in a temporary folder.
#
# Run from the repo root:
#   powershell -NoProfile -ExecutionPolicy Bypass -File tests\test_start_common.ps1
# (also run automatically by: python -m unittest tests.test_docker_scripts)

$ErrorActionPreference = "Stop"

$RepoRootForTest = Split-Path -Parent $PSScriptRoot
. (Join-Path $RepoRootForTest "docker\start_common.ps1")

$script:failures = 0

function Assert-True {
    param([bool]$Condition, [string]$Message)
    if ($Condition) {
        Write-Host "  ok   $Message"
    }
    else {
        Write-Host "  FAIL $Message" -ForegroundColor Red
        $script:failures++
    }
}

# --- docker stub (state in $global: so it also works while stop_all.ps1
#     runs: $script: would mean THAT script's scope). Records calls; for "rm" also notes whether the
#     peer's chunk file still existed at that moment (ordering check).
#     $global:containers simulates existing containers:
#       name -> @{ Out = stdout lines; Err = stderr lines;
#                  Fail = "docker logs" exits 1; Throw = it crashes }
#     $global:inspectFails simulates "Docker Desktop is not running".
$global:calls = @()
$global:watchFile = $null
$global:fileExistedAtRm = $null
$global:containers = @{}
$global:inspectFails = $false

function docker {
    $global:calls += , @($args)
    $global:LASTEXITCODE = 0

    switch ($args[0]) {
        "rm" {
            if ($global:watchFile) {
                $global:fileExistedAtRm = Test-Path -LiteralPath $global:watchFile
            }
        }
        "container" {
            $name = $args[-1]
            if ($global:inspectFails) {
                Write-Error "failed to connect to the docker API"
                $global:LASTEXITCODE = 1
            }
            elseif (-not $global:containers.ContainsKey($name)) {
                Write-Error "Error: No such container: $name"
                $global:LASTEXITCODE = 1
            }
            else {
                "sha256:0123"
            }
        }
        "logs" {
            $c = $global:containers[$args[-1]]
            if ($c.Throw) { throw "simulated crash while reading logs" }
            foreach ($line in $c.Out) { $line }
            foreach ($line in $c.Err) { Write-Error $line }
            if ($c.Fail) { $global:LASTEXITCODE = 1 }
        }
        "ps" {
            $global:containers.Keys | Sort-Object
        }
    }
}

# Index of the first recorded docker call whose first word is $Verb.
function Get-CallIndex {
    param([string]$Verb, [string]$Name = $null)
    for ($i = 0; $i -lt $global:calls.Count; $i++) {
        $c = $global:calls[$i]
        if ($c[0] -eq $Verb -and (-not $Name -or $c -contains $Name)) { return $i }
    }
    return -1
}

function Get-LogFiles {
    param([string]$Dir, [string]$Container)
    @(Get-ChildItem -LiteralPath $Dir -Filter "${Container}_*.log" -ErrorAction SilentlyContinue)
}

function New-TestDataDir {
    $dir = Join-Path ([System.IO.Path]::GetTempPath()) ("p2p_test_" + [guid]::NewGuid().ToString("N"))
    New-Item -ItemType Directory -Path $dir | Out-Null
    # shared seeder files that must never be touched
    Set-Content -LiteralPath (Join-Path $dir "manifest.json") -Value "shared"
    Set-Content -LiteralPath (Join-Path $dir "testfile.bin") -Value "shared"
    return $dir
}

function New-PeerFiles {
    param([string]$Root, [string]$PeerID)
    $peer = Join-Path $Root $PeerID
    New-Item -ItemType Directory -Force -Path (Join-Path $peer "chunks") | Out-Null
    Set-Content -LiteralPath (Join-Path $peer "chunks\chunk_7.bin") -Value "c7"
    Set-Content -LiteralPath (Join-Path $peer "manifest.json") -Value "m"
    Set-Content -LiteralPath (Join-Path $peer "testfile.bin") -Value "f"
    Set-Content -LiteralPath (Join-Path $peer "notes.txt") -Value "keep me"
}

function Get-RunArgs {
    $run = @($global:calls | Where-Object { $_[0] -eq "run" })
    return $run[-1]
}

function Start-TestPeer {
    param([string]$PeerID, [bool]$IsSeeder = $false, [switch]$Fresh)
    $global:calls = @()
    Start-PeerContainer -ContainerName "p2p-$PeerID" -PeerID $PeerID -Port 9102 `
        -TrackerIP "192.168.1.10" -LanIP "192.168.1.20" `
        -IsSeeder $IsSeeder -Fresh:$Fresh *> $null
}

$tempDirs = @()

# Never let a test write into the real repo logs/ folder.
$LogDir = New-TestDataDir; $tempDirs += $LogDir

try {
    # ------------------------------------------------------------------
    Write-Host "1. Default downloader start keeps chunks and manifest (resume)"
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    New-PeerFiles $DataDir "peer2"
    Start-TestPeer "peer2"
    $runArgs = Get-RunArgs
    Assert-True (Test-Path (Join-Path $DataDir "peer2\chunks\chunk_7.bin")) "chunk kept"
    Assert-True (Test-Path (Join-Path $DataDir "peer2\manifest.json")) "saved manifest kept"
    Assert-True (Test-Path (Join-Path $DataDir "peer2\testfile.bin")) "assembled file kept"
    Assert-True ($runArgs -notcontains "--fresh") "container command has no --fresh"
    Assert-True ($runArgs -notcontains "--seed") "container command has no --seed"
    Assert-True (($runArgs -join " ") -match "peer\.peer --id peer2 --port 9102$") "peer id/port unchanged"

    # ------------------------------------------------------------------
    Write-Host "2. -Fresh clears ONLY this downloader's chunks, manifest and file"
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    New-PeerFiles $DataDir "peer2"
    New-PeerFiles $DataDir "peer3"
    $global:watchFile = Join-Path $DataDir "peer2\chunks\chunk_7.bin"
    Start-TestPeer "peer2" -Fresh
    $runArgs = Get-RunArgs
    Assert-True (-not (Test-Path (Join-Path $DataDir "peer2\chunks\chunk_7.bin"))) "chunk deleted"
    Assert-True (Test-Path (Join-Path $DataDir "peer2\chunks")) "empty chunks folder recreated"
    Assert-True (-not (Test-Path (Join-Path $DataDir "peer2\manifest.json"))) "saved manifest deleted"
    Assert-True (-not (Test-Path (Join-Path $DataDir "peer2\testfile.bin"))) "assembled file deleted"
    Assert-True (Test-Path (Join-Path $DataDir "peer2\notes.txt")) "unrelated file in peer folder kept"
    Assert-True (Test-Path (Join-Path $DataDir "peer3\chunks\chunk_7.bin")) "other peer's chunks kept"
    Assert-True (Test-Path (Join-Path $DataDir "manifest.json")) "shared manifest kept"
    Assert-True (Test-Path (Join-Path $DataDir "testfile.bin")) "shared test file kept"
    Assert-True ($global:fileExistedAtRm -eq $true) "old container removed BEFORE files were deleted"
    Assert-True ($runArgs -notcontains "--fresh") "container command still has no --fresh (restart resumes)"
    $global:watchFile = $null

    # ------------------------------------------------------------------
    Write-Host "3. -Fresh never affects the seeder"
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    New-PeerFiles $DataDir "peer1"
    Start-TestPeer "peer1" -IsSeeder $true -Fresh
    $runArgs = Get-RunArgs
    Assert-True (Test-Path (Join-Path $DataDir "peer1\chunks\chunk_7.bin")) "seeder chunks kept"
    Assert-True ($runArgs -contains "--seed") "seeder still started with --seed"
    Assert-True ($runArgs -notcontains "--fresh") "seeder has no --fresh"

    # ------------------------------------------------------------------
    Write-Host "4. Fresh start with no earlier data works"
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    Start-TestPeer "peer5" -Fresh
    Assert-True (Test-Path (Join-Path $DataDir "peer5\chunks")) "chunks folder created"

    # ------------------------------------------------------------------
    Write-Host "5. Clear-PeerData: normal folder, unsafe ids, links at every level"

    # 5a. a normal peer folder is cleared directly
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    New-PeerFiles $DataDir "peer2"
    New-Item -ItemType Directory -Path (Join-Path $DataDir "peer2\chunks\sub") | Out-Null
    Set-Content -LiteralPath (Join-Path $DataDir "peer2\chunks\sub\chunk_8.bin.tmp") -Value "t"
    Clear-PeerData -PeerID "peer2" *> $null
    Assert-True (-not (Test-Path (Join-Path $DataDir "peer2\chunks"))) "5a normal: chunks tree deleted"
    Assert-True (-not (Test-Path (Join-Path $DataDir "peer2\manifest.json"))) "5a normal: manifest deleted"
    Assert-True (-not (Test-Path (Join-Path $DataDir "peer2\testfile.bin"))) "5a normal: testfile deleted"
    Assert-True (Test-Path (Join-Path $DataDir "peer2\notes.txt")) "5a normal: unrelated file kept"
    Clear-PeerData -PeerID "peer2" *> $null
    Assert-True $true "5a normal: clearing an already-clear peer is harmless"
    Clear-PeerData -PeerID "never_started" *> $null
    Assert-True $true "5a normal: clearing a peer with no folder is harmless"

    $threw = $false
    try { Clear-PeerData -PeerID "..\x" } catch { $threw = $true }
    Assert-True $threw "5b unsafe peer id rejected"

    # Each case: build a normal peer2 folder, put a junction at ONE
    # place pointing at a folder outside data/, then check that
    #   - Clear-PeerData refuses,
    #   - NOTHING in peer2 was deleted (no partial deletion),
    #   - the junction target outside data/ is untouched.
    # Junctions are used because, unlike symbolic links, they can be
    # created without administrator rights.
    $linkCases = @(
        @{ Name = "5c linked peer root";            Link = "peer2" },
        @{ Name = "5d linked chunks folder";        Link = "peer2\chunks" },
        @{ Name = "5e link nested inside chunks";   Link = "peer2\chunks\sub\deep" },
        @{ Name = "5f manifest.json is a link";     Link = "peer2\manifest.json" },
        @{ Name = "5g testfile.bin is a link";      Link = "peer2\testfile.bin" }
    )

    foreach ($case in $linkCases) {
        $DataDir = New-TestDataDir; $tempDirs += $DataDir
        $outside = New-TestDataDir; $tempDirs += $outside
        Set-Content -LiteralPath (Join-Path $outside "precious.txt") -Value "outside"

        $linkPath = Join-Path $DataDir $case.Link

        if ($case.Link -eq "peer2") {
            # the peer folder itself is the link; its real files live outside
            New-PeerFiles $outside "victim"
            New-Item -ItemType Junction -Path $linkPath -Target (Join-Path $outside "victim") | Out-Null
            $mustSurvive = @(Join-Path $outside "victim\chunks\chunk_7.bin")
        }
        else {
            New-PeerFiles $DataDir "peer2"
            if (Test-Path -LiteralPath $linkPath) {
                Remove-Item -LiteralPath $linkPath -Recurse -Force   # replace the real item by a link
            }
            New-Item -ItemType Directory -Force -Path (Split-Path -Parent $linkPath) | Out-Null
            New-Item -ItemType Junction -Path $linkPath -Target $outside | Out-Null

            # everything New-PeerFiles created that the link did not replace,
            # plus the link itself (it must not be removed either)
            $mustSurvive = @(@("peer2\chunks\chunk_7.bin", "peer2\manifest.json",
                               "peer2\testfile.bin", "peer2\notes.txt") |
                Where-Object { $_ -ne $case.Link -and -not $_.StartsWith("$($case.Link)\") } |
                ForEach-Object { Join-Path $DataDir $_ })
            $mustSurvive += $linkPath
        }

        $message = $null
        try { Clear-PeerData -PeerID "peer2" *> $null } catch { $message = $_.Exception.Message }

        Assert-True ($null -ne $message -and $message -match "link") "$($case.Name): refused ($message)"
        $missing = @($mustSurvive | Where-Object { -not (Test-Path -LiteralPath $_) })
        Assert-True ($missing.Count -eq 0) "$($case.Name): nothing deleted inside the peer folder $(if ($missing) { "(missing: $($missing -join ', '))" })"
        Assert-True (Test-Path (Join-Path $outside "precious.txt")) "$($case.Name): data outside data/ untouched"
    }

    # 5h. a broken (dangling) link is still detected, even though
    #     Test-Path reports it as missing
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    $gone = New-TestDataDir
    New-PeerFiles $DataDir "peer2"
    Remove-Item -LiteralPath (Join-Path $DataDir "peer2\chunks") -Recurse -Force
    New-Item -ItemType Junction -Path (Join-Path $DataDir "peer2\chunks") -Target $gone | Out-Null
    cmd /c rmdir /s /q "$gone"
    $threw = $false
    try { Clear-PeerData -PeerID "peer2" *> $null } catch { $threw = $_.Exception.Message -match "link" }
    Assert-True $threw "5h dangling junction as chunks: refused"
    Assert-True (Test-Path (Join-Path $DataDir "peer2\manifest.json")) "5h dangling junction: nothing deleted"

    # 5i. wrong item types are refused before anything is deleted
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    New-PeerFiles $DataDir "peer2"
    Remove-Item -LiteralPath (Join-Path $DataDir "peer2\manifest.json") -Force
    New-Item -ItemType Directory -Path (Join-Path $DataDir "peer2\manifest.json") | Out-Null
    $threw = $false
    try { Clear-PeerData -PeerID "peer2" *> $null } catch { $threw = $true }
    Assert-True $threw "5i manifest.json that is a folder: refused"
    Assert-True (Test-Path (Join-Path $DataDir "peer2\chunks\chunk_7.bin")) "5i wrong type: chunks not deleted"

    # 5j. symbolic links (only if this account may create them:
    #     needs administrator rights or Windows Developer Mode)
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    $outside = New-TestDataDir; $tempDirs += $outside
    Set-Content -LiteralPath (Join-Path $outside "precious.txt") -Value "outside"
    New-PeerFiles $DataDir "peer2"
    Remove-Item -LiteralPath (Join-Path $DataDir "peer2\testfile.bin") -Force
    $canSymlink = $true
    try {
        New-Item -ItemType SymbolicLink -Path (Join-Path $DataDir "peer2\testfile.bin") `
            -Target (Join-Path $outside "precious.txt") -ErrorAction Stop | Out-Null
    }
    catch { $canSymlink = $false }

    if ($canSymlink) {
        $threw = $false
        try { Clear-PeerData -PeerID "peer2" *> $null } catch { $threw = $true }
        Assert-True $threw "5j testfile.bin symbolic link: refused"
        Assert-True (Test-Path (Join-Path $DataDir "peer2\chunks\chunk_7.bin")) "5j symlink: nothing deleted"
        Assert-True (Test-Path (Join-Path $outside "precious.txt")) "5j symlink: target untouched"
    }
    else {
        Write-Host "  skip 5j symbolic links (needs administrator rights or Developer Mode)" -ForegroundColor DarkYellow
    }

    # 5k. Start-PeerContainer -Fresh with an unsafe folder never starts a container
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    $outside = New-TestDataDir; $tempDirs += $outside
    New-PeerFiles $DataDir "peer2"
    Remove-Item -LiteralPath (Join-Path $DataDir "peer2\chunks") -Recurse -Force
    New-Item -ItemType Junction -Path (Join-Path $DataDir "peer2\chunks") -Target $outside | Out-Null
    $threw = $false
    try { Start-TestPeer "peer2" -Fresh } catch { $threw = $true }
    Assert-True $threw "5k Start-PeerContainer -Fresh with linked chunks: stops with an error"
    Assert-True (@($global:calls | Where-Object { $_[0] -eq "run" }).Count -eq 0) "5k no container was started"

    # 5l. a folder that cannot be listed aborts BEFORE anything is deleted,
    #     at each of the three inspection levels. The current user is denied
    #     "list folder" (RD) with icacls. The caller's preference is set to
    #     Continue on purpose: the abort must come from Clear-PeerData's own
    #     -ErrorAction Stop, not from this script's default of Stop.
    $sid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $denyCases = @(
        @{ Name = "5l unreadable data folder";        Deny = "" },
        @{ Name = "5l unreadable peer folder";        Deny = "peer2" },
        @{ Name = "5l unreadable folder in chunks";   Deny = "peer2\chunks\sub" }
    )

    foreach ($case in $denyCases) {
        $DataDir = New-TestDataDir; $tempDirs += $DataDir
        New-PeerFiles $DataDir "peer2"
        New-Item -ItemType Directory -Path (Join-Path $DataDir "peer2\chunks\sub") | Out-Null
        Set-Content -LiteralPath (Join-Path $DataDir "peer2\chunks\sub\chunk_9.bin") -Value "c9"
        $denyPath = if ($case.Deny) { Join-Path $DataDir $case.Deny } else { $DataDir }

        icacls "$denyPath" /deny "*${sid}:(RD)" | Out-Null
        try {
            $direct = $null
            $oldPreference = $ErrorActionPreference
            $ErrorActionPreference = "Continue"
            try { Clear-PeerData -PeerID "peer2" *> $null } catch { $direct = $_.Exception.Message }
            finally { $ErrorActionPreference = $oldPreference }

            $viaStart = $false
            try { Start-TestPeer "peer2" -Fresh } catch { $viaStart = $true }
            $runs = @($global:calls | Where-Object { $_[0] -eq "run" }).Count
        }
        finally {
            icacls "$denyPath" /remove:d "*${sid}" | Out-Null
        }

        Assert-True ($null -ne $direct) "$($case.Name): Clear-PeerData aborted ($direct)"
        $kept = @("peer2\chunks\chunk_7.bin", "peer2\chunks\sub\chunk_9.bin",
                  "peer2\manifest.json", "peer2\testfile.bin") |
            Where-Object { Test-Path -LiteralPath (Join-Path $DataDir $_) }
        Assert-True (@($kept).Count -eq 4) "$($case.Name): nothing deleted"
        Assert-True $viaStart "$($case.Name): Start-PeerContainer -Fresh stops with an error"
        Assert-True ($runs -eq 0) "$($case.Name): no container was started"
    }

    # ------------------------------------------------------------------
    Write-Host "6. Laptop scripts: -Fresh switch exists and reaches every downloader"
    $expected = @{ "start_laptop1.ps1" = 1; "start_laptop2.ps1" = 2; "start_laptop3.ps1" = 1 }
    foreach ($name in $expected.Keys) {
        $path = Join-Path $RepoRootForTest "docker\$name"
        $tokens = $null; $errors = $null
        $ast = [System.Management.Automation.Language.Parser]::ParseFile($path, [ref]$tokens, [ref]$errors)
        Assert-True ($errors.Count -eq 0) "$name parses"

        $freshParam = $ast.ParamBlock.Parameters | Where-Object { $_.Name.VariablePath.UserPath -eq "Fresh" }
        Assert-True ($null -ne $freshParam -and $freshParam.StaticType -eq [switch]) "$name has a [switch]`$Fresh parameter"

        $peerCalls = $ast.FindAll({
            param($n)
            $n -is [System.Management.Automation.Language.CommandAst] -and
            $n.GetCommandName() -eq "Start-PeerContainer"
        }, $true)
        $downloaders = @($peerCalls | Where-Object { $_.Extent.Text -notmatch "-IsSeeder" })
        $withFresh = @($downloaders | Where-Object { $_.Extent.Text -match '-Fresh:\$Fresh' })
        Assert-True ($downloaders.Count -eq $expected[$name]) "$name starts $($expected[$name]) downloader(s)"
        Assert-True ($withFresh.Count -eq $downloaders.Count) "$name passes -Fresh:`$Fresh to every downloader"
        Assert-True ((Get-Content -Raw $path) -notmatch '--fresh') "$name never passes --fresh to a container"
    }

    # ==================================================================
    # C4: log persistence
    # ==================================================================
    $utf8 = New-Object System.Text.UTF8Encoding($false)

    # ------------------------------------------------------------------
    Write-Host "7. Every peer container gets the logs bind mount (and keeps the data mount)"
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    $base = New-TestDataDir; $tempDirs += $base
    $LogDir = Join-Path $base "log dir"            # not created yet; has a space
    $global:containers = @{}

    $starts = @(
        @{ Label = "seeder";             Id = "peer1"; Seeder = $true;  Fresh = $false },
        @{ Label = "downloader";         Id = "peer2"; Seeder = $false; Fresh = $false },
        @{ Label = "fresh downloader";   Id = "peer3"; Seeder = $false; Fresh = $true }
    )

    foreach ($s in $starts) {
        if ($s.Fresh) { Start-TestPeer $s.Id -IsSeeder $s.Seeder -Fresh }
        else { Start-TestPeer $s.Id -IsSeeder $s.Seeder }
        $runArgs = @(Get-RunArgs)
        $logMount = "type=bind,source=$LogDir,target=/app/logs"
        $dataMount = "type=bind,source=$DataDir,target=/app/data"
        $li = [array]::IndexOf($runArgs, $logMount)
        $di = [array]::IndexOf($runArgs, $dataMount)
        Assert-True ($li -gt 0 -and $runArgs[$li - 1] -eq "--mount") "7 $($s.Label): --mount $logMount"
        Assert-True ($di -gt 0 -and $runArgs[$di - 1] -eq "--mount") "7 $($s.Label): data mount unchanged"
        Assert-True ($li -lt [array]::IndexOf($runArgs, $Image)) "7 $($s.Label): mounts come before the image name"
    }
    Assert-True (Test-Path -LiteralPath $LogDir -PathType Container) "7 logs folder created on the host when missing"

    # ------------------------------------------------------------------
    Write-Host "8. The tracker container gets the logs bind mount"
    $path = Join-Path $RepoRootForTest "docker\start_laptop1.ps1"
    $tokens = $null; $errors = $null
    $ast = [System.Management.Automation.Language.Parser]::ParseFile($path, [ref]$tokens, [ref]$errors)
    $trackerRun = @($ast.FindAll({
        param($n)
        $n -is [System.Management.Automation.Language.CommandAst] -and
        $n.GetCommandName() -eq "docker" -and
        $n.Extent.Text -match '\brun\b' -and $n.Extent.Text -match 'p2p-tracker'
    }, $true))
    Assert-True ($trackerRun.Count -eq 1) "8 start_laptop1.ps1 has one tracker 'docker run'"
    Assert-True ($trackerRun[0].Extent.Text -match '--mount\s+"type=bind,source=\$LogDir,target=/app/logs"') "8 tracker run mounts `$LogDir at /app/logs"
    $initDocker = $ast.FindAll({ param($n) $n -is [System.Management.Automation.Language.CommandAst] -and $n.GetCommandName() -eq "Initialize-Docker" }, $true) | Select-Object -First 1
    Assert-True ($null -ne $initDocker -and $initDocker.Extent.StartOffset -lt $trackerRun[0].Extent.StartOffset) "8 Initialize-Docker runs before the tracker starts"

    $LogDir = Join-Path (New-TestDataDir) "logs"; $tempDirs += (Split-Path -Parent $LogDir)
    Initialize-Docker *> $null
    Assert-True (Test-Path -LiteralPath $LogDir -PathType Container) "8 Initialize-Docker creates the logs folder"

    # ------------------------------------------------------------------
    Write-Host "9. Console output is exported BEFORE the container is removed"
    $LogDir = New-TestDataDir; $tempDirs += $LogDir
    $global:containers = @{
        "p2p-tracker" = @{
            Out = @("2026-11-22T10:00:00.000000001Z [TRACKER] Listening on TCP port 9000",
                    "2026-11-22T10:00:05.000000001Z [TRACKER] Registered peer1 (caf$([char]0xE9))")
            Err = @("2026-11-22T10:00:06.000000001Z Traceback (most recent call last):")
        }
    }
    $global:calls = @()
    $warnings = @(Remove-OldContainer "p2p-tracker" 3>&1 6>$null)
    $files = @(Get-LogFiles $LogDir "p2p-tracker")
    $firstName = if ($files.Count -gt 0) { $files[0].Name } else { "none" }
    Assert-True ($files.Count -eq 1) "9 one export file logs\p2p-tracker_<timestamp>.log"
    Assert-True ($files.Count -eq 1 -and $firstName -match '^p2p-tracker_\d{8}-\d{6}-\d{3}\.log$') "9 file name has a timestamp ($firstName)"
    Assert-True ($warnings.Count -eq 0) "9 no warning"
    $li = Get-CallIndex "logs"; $ri = Get-CallIndex "rm"
    Assert-True ($li -ge 0 -and $ri -gt $li) "9 'docker logs' ran before 'docker rm'"
    Assert-True ($global:calls[$li] -contains "--timestamps") "9 'docker logs --timestamps' was used"
    if ($files.Count -eq 1) {
        $bytes = [System.IO.File]::ReadAllBytes($files[0].FullName)
        $text = $utf8.GetString($bytes)
        Assert-True ($text -match 'Listening on TCP port 9000' -and $text -match 'Registered peer1') "9 stdout lines saved"
        Assert-True ($text -match 'Traceback') "9 stderr lines saved as plain text"
        Assert-True ($text -notmatch 'ErrorRecord|NativeCommandError|At line:') "9 no PowerShell error-record noise in the file"
        $bom = ($bytes.Length -ge 3 -and $bytes[0] -eq 0xEF -and $bytes[1] -eq 0xBB -and $bytes[2] -eq 0xBF)
        $utf16 = ($bytes.Length -ge 2 -and (($bytes[0] -eq 0xFF -and $bytes[1] -eq 0xFE) -or $bytes[1] -eq 0))
        Assert-True (-not $bom -and -not $utf16) "9 file is UTF-8 without BOM (not UTF-16)"
        Assert-True ($text.Contains("caf$([char]0xE9)")) "9 non-ASCII text survives (UTF-8)"
    }

    # two exports in a row never overwrite each other
    Remove-OldContainer "p2p-tracker" *> $null
    Remove-OldContainer "p2p-tracker" *> $null
    $names = @(Get-LogFiles $LogDir "p2p-tracker" | ForEach-Object { $_.Name })
    Assert-True ($names.Count -eq 3 -and @($names | Sort-Object -Unique).Count -eq 3) "9 repeated exports get unique file names"

    # replacing a peer through Start-PeerContainer: export, then remove, then run
    $DataDir = New-TestDataDir; $tempDirs += $DataDir
    $global:containers = @{ "p2p-peer2" = @{ Out = @("old run output") } }
    New-PeerFiles $DataDir "peer2"
    $global:watchFile = Join-Path $DataDir "peer2\chunks\chunk_7.bin"
    Start-TestPeer "peer2" -Fresh
    $global:watchFile = $null
    $li = Get-CallIndex "logs"; $ri = Get-CallIndex "rm"; $ui = Get-CallIndex "run"
    Assert-True ($li -ge 0 -and $li -lt $ri -and $ri -lt $ui) "9 Start-PeerContainer: logs -> rm -> run"
    Assert-True ((Get-LogFiles $LogDir "p2p-peer2").Count -eq 1) "9 Start-PeerContainer saved the old peer container's output"
    Assert-True ($global:fileExistedAtRm -eq $true) "9 C3 still holds: container removed BEFORE data was deleted"
    Assert-True (-not (Test-Path (Join-Path $DataDir "peer2\chunks\chunk_7.bin"))) "9 C3 still holds: -Fresh cleared the data afterwards"

    # ------------------------------------------------------------------
    Write-Host "10. Missing container or no output: no file, no warning, cleanup continues"
    $LogDir = New-TestDataDir; $tempDirs += $LogDir
    $global:containers = @{ "p2p-quiet" = @{ Out = @() } }
    foreach ($name in @("p2p-missing", "p2p-quiet")) {
        $global:calls = @()
        $threw = $false
        try { $warnings = @(Remove-OldContainer $name 3>&1 6>$null) } catch { $threw = $true }
        Assert-True (-not $threw) "10 ${name}: no error"
        Assert-True ($warnings.Count -eq 0) "10 ${name}: no warning"
        Assert-True ((Get-LogFiles $LogDir $name).Count -eq 0) "10 ${name}: no log file"
        Assert-True ((Get-CallIndex "rm") -ge 0) "10 ${name}: 'docker rm' still called"
    }

    # ------------------------------------------------------------------
    Write-Host "11. Export failures are warnings and never block cleanup"
    $sid = [System.Security.Principal.WindowsIdentity]::GetCurrent().User.Value
    $failCases = @(
        @{ Label = "docker logs exits 1";    Setup = { $global:containers = @{ "p2p-x" = @{ Out = @("partial"); Fail = $true } } } },
        @{ Label = "docker logs crashes";    Setup = { $global:containers = @{ "p2p-x" = @{ Throw = $true } } } },
        @{ Label = "docker not reachable";   Setup = { $global:containers = @{ "p2p-x" = @{ Out = @("x") } }; $global:inspectFails = $true } },
        @{ Label = "logs folder not writable"; Setup = { $global:containers = @{ "p2p-x" = @{ Out = @("x") } } }; Deny = $true }
    )

    foreach ($case in $failCases) {
        $LogDir = New-TestDataDir; $tempDirs += $LogDir
        $global:inspectFails = $false
        & $case.Setup
        $global:calls = @()
        if ($case.Deny) { icacls "$LogDir" /deny "*${sid}:(WD,AD)" | Out-Null }
        $threw = $false
        try {
            try { $warnings = @(Remove-OldContainer "p2p-x" 3>&1 6>$null) } catch { $threw = $true }
        }
        finally {
            if ($case.Deny) { icacls "$LogDir" /remove:d "*${sid}" | Out-Null }
            $global:inspectFails = $false
        }
        Assert-True (-not $threw) "11 $($case.Label): Remove-OldContainer did not fail"
        Assert-True ($warnings.Count -ge 1) "11 $($case.Label): warning shown ($(($warnings | Select-Object -First 1)))"
        Assert-True ((Get-CallIndex "rm") -ge 0) "11 $($case.Label): 'docker rm' still called"
        Assert-True ((Get-LogFiles $LogDir "p2p-x").Count -eq 0) "11 $($case.Label): no broken log file left"
    }

    # ------------------------------------------------------------------
    Write-Host "12. stop_all.ps1 exports every container before removing them"
    # Run a copy of the real scripts from a temporary repo root (with a
    # space in its path), so its logs/ folder is a temporary one too.
    $root = Join-Path (New-TestDataDir) "repo copy"; $tempDirs += (Split-Path -Parent $root)
    New-Item -ItemType Directory -Path (Join-Path $root "docker") | Out-Null
    foreach ($f in @("start_common.ps1", "stop_all.ps1")) {
        Copy-Item -LiteralPath (Join-Path $RepoRootForTest "docker\$f") -Destination (Join-Path $root "docker\$f")
    }
    $global:containers = @{
        "p2p-tracker" = @{ Out = @("tracker line") }
        "p2p-peer1"   = @{ Throw = $true }                 # its export fails
        "p2p-peer2"   = @{ Out = @("peer2 line") }
    }
    $global:calls = @()
    $threw = $false
    try { $warnings = @(& (Join-Path $root "docker\stop_all.ps1") 3>&1 6>$null) } catch { $threw = $_.Exception.Message }
    $stopLogs = Join-Path $root "logs"
    $rmCall = $global:calls | Where-Object { $_[0] -eq "rm" } | Select-Object -First 1
    Assert-True ($threw -eq $false) "12 stop_all.ps1 finished without error$(if ($threw) { ": $threw" })"
    Assert-True ((Get-LogFiles $stopLogs "p2p-tracker").Count -eq 1) "12 tracker console log saved to logs\"
    Assert-True ((Get-LogFiles $stopLogs "p2p-peer2").Count -eq 1) "12 peer console log saved to logs\"
    Assert-True (@($warnings | Where-Object { "$_" -match 'p2p-peer1' }).Count -ge 1) "12 failed export of p2p-peer1 is a warning"
    Assert-True ($null -ne $rmCall -and ($rmCall -contains "p2p-tracker") -and ($rmCall -contains "p2p-peer1") -and ($rmCall -contains "p2p-peer2")) "12 all containers still removed, including the one whose export failed"
    $lastLogs = -1
    for ($i = 0; $i -lt $global:calls.Count; $i++) { if ($global:calls[$i][0] -eq "logs") { $lastLogs = $i } }
    Assert-True ($lastLogs -ge 0 -and $lastLogs -lt (Get-CallIndex "rm")) "12 every export happened before 'docker rm'"
}
finally {
    foreach ($dir in $tempDirs) {
        if (Test-Path -LiteralPath $dir) {
            # "rmdir /s" removes junctions and symbolic links themselves
            # and never deletes through them into their targets.
            cmd /c rmdir /s /q "$dir"
        }
    }
}

if ($script:failures -gt 0) {
    Write-Host "`n$script:failures check(s) FAILED" -ForegroundColor Red
    exit 1
}

Write-Host "`nALL START SCRIPT TESTS PASSED" -ForegroundColor Green
exit 0
