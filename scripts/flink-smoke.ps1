$ErrorActionPreference = 'Stop'
$project = 'gamepulse-flink-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
Push-Location (Join-Path $PSScriptRoot '..')

function Dc {
    & docker compose -f compose.yaml -f compose.flink.yaml -p $project @args
    if ($LASTEXITCODE -ne 0) { throw "docker compose failed ($LASTEXITCODE)" }
}

function Sql([string]$stmt) {
    Dc exec -T postgres psql -U gamepulse -d gamepulse -v ON_ERROR_STOP=1 -Atc $stmt
}

function Wait-Value([string]$sql, [string]$expected) {
    $until = [DateTime]::UtcNow.AddSeconds(100)
    do {
        $actual = (Sql $sql | Out-String).Trim()
        if ($actual -eq $expected) { return }
        if (!(Dc ps --status running -q flink-jobmanager)) { throw 'Flink JobManager stopped before producing expected results' }
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $until)
    throw "Expected '$expected', got '$actual' for $sql"
}

try {
    Write-Output "Testing isolated Compose project $project"
    Dc build worker flink-jobmanager
    Dc up -d --wait kafka postgres
    # SQL explicitly applied, so the same migration works on an existing DB too.
    Get-Content -Raw -LiteralPath 'db/live.sql' | & docker compose -f compose.yaml -f compose.flink.yaml -p $project exec -T postgres psql -U gamepulse -d gamepulse -v ON_ERROR_STOP=1 -f -
    if ($LASTEXITCODE -ne 0) { throw 'Live schema migration failed' }
    # Write fixtures before the job starts; Flink reads from earliest when no commits exist.
    Dc run --rm --no-deps --entrypoint python worker -m gamepulse.flink_fixture normal
    Dc up -d --no-build flink-jobmanager flink-taskmanager
    Wait-Value 'SELECT count(*) FROM live.tutorial_cohorts' '12'
    $android = (Sql "SELECT string_agg(completed || '/' || started, ',' ORDER BY cohort_minute_utc,app_version) FROM live.tutorial_cohorts WHERE device_family='android_low_end'" | Out-String).Trim()
    if ($android -ne '102/120,30/120,102/120,30/120') { throw "Unexpected Android values: $android" }
    $alerts = (Sql "SELECT string_agg(device_family || ':' || status, ',' ORDER BY device_family,cohort_minute_utc) FROM live.release_alerts" | Out-String).Trim()
    if ($alerts -ne 'android_low_end:watch,android_low_end:alert,android_mid:insufficient_sample,android_mid:insufficient_sample,ios:normal,ios:normal') { throw "Unexpected alert states: $alerts" }
    Dc run --rm --no-deps --entrypoint python worker -m gamepulse.flink_fixture late
    Wait-Value 'SELECT count(*) FROM live.late_tutorial_events' '6'
    $count = (Sql "SELECT sum(completed) FROM live.tutorial_cohorts WHERE device_family='android_low_end' AND app_version='2.0.0'" | Out-String).Trim()
    if ($count -ne '60') { throw "Late events changed closed cohorts: $count" }
    # Verify actual checkpoint metadata, not just that checkpointing is configured.
    $until = [DateTime]::UtcNow.AddSeconds(35)
    do {
        $checkpoint = Dc exec -T flink-jobmanager sh -c 'find /opt/flink/checkpoints -name _metadata -print -quit'
        if ($checkpoint) { break }
        Start-Sleep -Seconds 2
    } while ([DateTime]::UtcNow -lt $until)
    if (!$checkpoint) { throw 'No completed checkpoint found' }
    Write-Output "PASS: 12 cohorts; Android $android; $alerts; 6 unique late events; checkpoint written"
} catch {
    try { Dc logs --tail 65 flink-jobmanager flink-taskmanager } catch {}
    throw
} finally {
    Write-Output "Isolated test: $project (volumes retained)"
    try { Dc stop flink-taskmanager flink-jobmanager kafka postgres } finally { Pop-Location }
}
