# A real installation on Windows: the scheduled task removes a build folder it
# was allowed to remove in advance, and uninstalling leaves nothing behind.
# Changes the current user's cargo configuration and scheduled tasks, and puts
# both back. Needs `build-disk` on the PATH (cargo install --path .).
$ErrorActionPreference = 'Stop'

if (Get-ScheduledTask -TaskName build-disk -ErrorAction SilentlyContinue) {
    throw 'build-disk is already installed here; this test would remove it'
}
$cargoHome = if ($env:CARGO_HOME) { $env:CARGO_HOME } else { Join-Path $HOME '.cargo' }
$config = Join-Path $cargoHome 'config.toml'
$state = Join-Path $cargoHome 'build-disk'
$before = if (Test-Path $config) { Get-Content -Raw $config } else { $null }

function Assert($condition, $what) {
    if ($condition) { Write-Host "ok: $what"; return }
    Write-Host "clean.log:"
    Get-Content (Join-Path $state 'clean.log') -ErrorAction SilentlyContinue | Write-Host
    Get-ScheduledTask -TaskName build-disk -ErrorAction SilentlyContinue |
        Get-ScheduledTaskInfo | Out-String | Write-Host
    schtasks /Query /TN build-disk /V /FO LIST | Write-Host
    throw "failed: $what"
}

# A space in the path, as in many Windows project folders.
$root = Join-Path ([IO.Path]::GetTempPath()) "build disk $PID"
$project = Join-Path $root 'project'
New-Item -ItemType Directory $root | Out-Null
try {
    cargo init --quiet --vcs none --name bait $project
    cargo build --quiet --manifest-path (Join-Path $project 'Cargo.toml')
    $debug = Join-Path $project 'target\debug'
    Assert (Test-Path (Join-Path $debug 'bait.exe')) 'there is build output to remove'

    build-disk install --yes --unattended --root $root --max-folder-gb 0 --idle-minutes 0
    Assert ($LASTEXITCODE -eq 0) 'install succeeds'
    Assert ((Get-Content -Raw $config) -match 'line-tables-only') 'the cargo settings are there'
    $task = Get-ScheduledTask -TaskName build-disk
    Assert ($task.Triggers[0].Repetition.Interval -eq 'PT3H') 'the task repeats every 3 hours'

    Start-ScheduledTask -TaskName build-disk
    for ($i = 0; $i -lt 60 -and (Test-Path $debug); $i++) { Start-Sleep 1 }
    Assert (-not (Test-Path $debug)) 'the scheduled run removes the build output'
    Assert (Test-Path (Join-Path $project 'src\main.rs')) 'the sources are still there'
    for ($i = 0; $i -lt 30 -and (Get-ScheduledTask -TaskName build-disk).State -eq 'Running'; $i++) {
        Start-Sleep 1
    }
    $result = (Get-ScheduledTask -TaskName build-disk | Get-ScheduledTaskInfo).LastTaskResult
    Assert ($result -eq 0) "the scheduled run reports success ($result)"
    Get-Content (Join-Path $state 'clean.log') | Write-Host
}
finally {
    build-disk uninstall --yes
    $uninstalled = $LASTEXITCODE
    Remove-Item -Recurse -Force $root
}
Assert ($uninstalled -eq 0) 'uninstall succeeds'
Assert (-not (Get-ScheduledTask -TaskName build-disk -ErrorAction SilentlyContinue)) 'the task is gone'
Assert (-not (Test-Path $state)) 'the settings and log are gone'
$after = if (Test-Path $config) { Get-Content -Raw $config } else { $null }
Assert ($after -ceq $before) 'the cargo configuration is as it was'
