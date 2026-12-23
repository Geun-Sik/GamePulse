$ErrorActionPreference = 'Stop'
$project = 'gamepulse-smoke-' + [Guid]::NewGuid().ToString('N').Substring(0,8)
Push-Location (Join-Path $PSScriptRoot '..')
function Dc {
    & docker compose -p $project @args
    if ($LASTEXITCODE -ne 0) { throw "docker compose failed ($LASTEXITCODE)" }
}
try {
    Dc build worker
    Dc up -d --wait kafka postgres
    Dc run --rm --no-deps worker send
    & docker compose -p $project run --rm --no-deps worker archive --crash-offset 2
    if ($LASTEXITCODE -ne 42) { throw "Expected crash after DB commit (exit 42), got $LASTEXITCODE" }
    $replay = Dc run --rm --no-deps worker archive --count 1
    if (($replay -join "`n") -notmatch 'db_committed offset=2 inserted=0') { throw "Offset 2 was not replayed: $replay" }
    $before = Dc exec -T postgres psql -U gamepulse -d gamepulse -Atc 'SELECT count(*) FROM raw.game_events'
    if (("$before").Trim() -ne '3') { throw "Expected 3 raw rows after replay, got $before" }
    Dc run --rm --no-deps worker send --duplicate-completion
    Dc run --rm --no-deps worker archive --count 1
    $after = Dc exec -T postgres psql -U gamepulse -d gamepulse -Atc "SELECT count(*) || '/' || count(DISTINCT event_id) FROM raw.game_events"
    if (("$after").Trim() -ne '4/3') { throw "Expected 4 raw / 3 logical events, got $after" }
    Write-Output 'PASS: replay offset 2; 3 rows after replay; 4 raw / 3 logical after new-offset duplicate'
} finally {
    Write-Output "Test containers/volumes are isolated under $project. Clean up with:"
    Write-Output "docker compose -p $project down --volumes"
    Pop-Location
}
