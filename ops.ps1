<#
Operate the live shopper-activity pipeline from Windows PowerShell 5.1.

    .\ops.ps1 start                 start the streaming job (if it is not running)
    .\ops.ps1 stop                  stop it; a batch in flight rolls back, nothing half-stored
    .\ops.ps1 status                job, last commit, files waiting, today's totals
    .\ops.ps1 monitor [-Minutes 0]  freshness alert by mail to Mailpit (0 = run until Ctrl+C)
    .\ops.ps1 reconcile             re-read every landed file and store whatever is missing
    .\ops.ps1 carts                 cart-to-purchase rate per category, last 15 min vs 3 h (ADR 0008)
    .\ops.ps1 start -Kafka          the same job reading the shopper-events topic instead (ADR 0009)

Freshness: a file is waiting from the moment it lands until its batch commits.
The alert fires when the oldest waiting file is older than -ThresholdSeconds
(default 30). A quiet feed (no new files) is not stale: nothing is waiting.
One mail when it starts, a reminder every -RepeatMinutes while it lasts, one
when it recovers. Mail goes to Mailpit (docker compose --profile alerts up -d).

Reconcile: every file in landing\live and landing\archive is read again with a
separate, temporary checkpoint. Events already stored are skipped (dedupe on
event_id), so it is safe at any time, also while the job runs; the new events
it reports are what the live job had missed (data_findings.md problem 16).
#>
param(
    [Parameter(Mandatory = $true)][ValidateSet('start', 'stop', 'status', 'monitor', 'reconcile', 'carts')][string]$Command,
    [switch]$Kafka,
    [int]$ThresholdSeconds = 30,
    [int]$IntervalSeconds = 5,
    [int]$RepeatMinutes = 10,
    [double]$Minutes = 0
)
Set-Location $PSScriptRoot
$db = '-U $POSTGRES_USER -d ${POSTGRES_DB:-$POSTGRES_USER}'
function Sql([string]$q) { $q | docker compose exec -T db sh -c "psql -q -At -v ON_ERROR_STOP=1 $db" }
function Setting([string]$name, [string]$default) {
    $line = Get-Content .env -ErrorAction SilentlyContinue | Where-Object { $_ -match "^$name=" } | Select-Object -First 1
    if ($line) { ($line -replace "^$name=", '').Trim().Trim('"') } else { $default }
}
function JobPids {
    $find = 'for p in /proc/[0-9]*; do grep -qs ''stream_event[s]\.py'' $p/cmdline && echo ${p#/proc/}; done'
    @(docker compose exec -T spark sh -c $find | Where-Object { $_ -match '^\d+$' })
}
function Waiting {
    # files in landing\live whose batch has not committed (committed ones wait there only until the next trigger archives them)
    $files = @(Get-ChildItem landing\live -Filter 'events_*.csv' -ErrorAction SilentlyContinue | Where-Object { $_.Name -match '^events_[0-9A-Za-z_]+\.csv$' })
    if (-not $files) { return @() }
    $names = ($files | ForEach-Object { "'" + $_.Name + "'" }) -join ','
    $done = @(Sql "SELECT file_name FROM ingest_ledger WHERE file_name IN ($names);")
    @($files | Where-Object { $done -notcontains $_.Name } | Sort-Object LastWriteTimeUtc)
}
function Starts {
    # how many times the job has reported 'reading' in its log (0 before the first start)
    if (Test-Path checkpoints\stream_events.log) { @(Select-String checkpoints\stream_events.log -Pattern '^reading').Count } else { 0 }
}
function Send-Alert([string]$subject, [string]$body) {
    try {
        Send-MailMessage -SmtpServer localhost -Port ([int](Setting 'MAILPIT_SMTP_PORT' '1025')) -From 'pipeline-monitor@kloudkart.local' `
            -To 'data-oncall@kloudkart.local' -Subject $subject -Body $body -WarningAction SilentlyContinue -ErrorAction Stop
        "  mail sent: $subject"
    } catch { "  MAIL NOT SENT ($($_.Exception.Message)): $subject" }
}

switch ($Command) {
    'start' {
        docker compose up -d db spark 2>$null
        if (JobPids) { 'already running'; break }
        $before = Starts
        if ($Kafka) { docker compose --profile kafka up -d --wait redpanda 2>$null }
        $mode = if ($Kafka) { ' --kafka' } else { '' }
        docker compose exec -d -e PYTHONPATH=/opt/kloudkart/jobs spark sh -c "spark-submit /opt/kloudkart/jobs/stream_events.py$mode >> /opt/kloudkart/checkpoints/stream_events.log 2>&1"
        foreach ($i in 1..45) {
            Start-Sleep 2
            if ((Starts) -gt $before) { 'started'; return }
        }
        'did not start within 90 s; last lines of checkpoints\stream_events.log:'
        Get-Content checkpoints\stream_events.log -Tail 20
    }
    'stop' {
        $pids = JobPids
        if (-not $pids) { 'not running'; break }
        docker compose exec -T spark kill -TERM @pids 2>$null
        foreach ($i in 1..15) { Start-Sleep 2; if (-not (JobPids)) { 'stopped'; return } }
        docker compose exec -T spark kill -KILL @(JobPids) 2>$null
        'stopped (forced after 30 s)'
    }
    'status' {
        $pids = JobPids
        if ($pids) { 'job          : running' } else { 'job          : NOT running' }
        $waiting = Waiting
        if ($waiting) {
            $age = [int]((Get-Date).ToUniversalTime() - $waiting[0].LastWriteTimeUtc).TotalSeconds
            "waiting      : $($waiting.Count) file(s), oldest $age s ($($waiting[0].Name))"
        } else { 'waiting      : nothing' }
        'archived     : ' + @(Get-ChildItem landing\archive -Recurse -Filter 'events_*.csv' -ErrorAction SilentlyContinue).Count + ' file(s)'
        $last = Sql "SELECT coalesce(to_char(max(committed_at), 'YYYY-MM-DD HH24:MI:SS') || ' UTC, ' || round(extract(epoch FROM now() - max(committed_at))) || ' s ago', 'never') FROM ingest_ledger;"
        "last commit  : $last"
        $today = Sql "SELECT count(*) || ' events, ' || count(*) FILTER (WHERE event_type = 'purchase') || ' purchases' FROM event WHERE event_time >= date_trunc('day', now());"
        "today (UTC)  : $today"
        $p = Get-Content checkpoints\stream_events.log -Tail 200 -ErrorAction SilentlyContinue | Where-Object { $_ -like '{"progress"*' } | Select-Object -Last 1
        if ($p) { "last batch   : $p" }
    }
    'reconcile' {
        docker compose up -d db spark 2>$null
        $run = '/opt/kloudkart/state/reconcile_' + (Get-Date).ToUniversalTime().ToString('yyyyMMddTHHmmss')
        $ids = @()
        foreach ($src in 'landing/live', 'landing/archive/opt/kloudkart/landing/live') {
            $ckpt = "$run" + '_' + ($src -split '/')[1]
            docker compose exec -T -e PYTHONPATH=/opt/kloudkart/jobs spark spark-submit /opt/kloudkart/jobs/stream_events.py --once --source "/opt/kloudkart/$src" --checkpoint $ckpt 2>$null | Out-Null
            if ($LASTEXITCODE -ne 0) { "reconcile FAILED reading $src (exit $LASTEXITCODE)"; return }
            $meta = docker compose exec -T spark cat "$ckpt/metadata" 2>$null
            if ($meta) { $ids += "'" + ($meta | ConvertFrom-Json).id + "'" }
            docker compose exec -T spark rm -rf $ckpt
        }
        if (-not $ids) { 'reconcile: no files to read'; break }
        Sql ("SELECT 'reconcile: ' || count(DISTINCT file_name) || ' files re-read, ' || coalesce(sum(data_lines), 0) || ' lines, ' || " +
             "coalesce(sum(events_new), 0) || ' events were missing and are now stored' FROM ingest_ledger WHERE query_id IN (" + ($ids -join ',') + ');')
    }
    'carts' {
        'Carts and purchases per category: the last 15 whole minutes against the 3 hours before (ADR 0008)'
        'SELECT * FROM cart_signal();' | docker compose exec -T db sh -c "psql -q $db"
    }
    'monitor' {
        $ui = Setting 'MAILPIT_UI_PORT' '8025'
        "monitoring: alert when a file waits over $ThresholdSeconds s; check every $IntervalSeconds s; inbox http://localhost:$ui"
        $alerting = $false; $lastSent = [datetime]::MinValue; $since = $null
        $stopAt = if ($Minutes -gt 0) { (Get-Date).AddMinutes($Minutes) } else { [datetime]::MaxValue }
        while ((Get-Date) -lt $stopAt) {
            $now = (Get-Date).ToUniversalTime()
            $waiting = Waiting
            $age = if ($waiting) { [int]($now - $waiting[0].LastWriteTimeUtc).TotalSeconds } else { 0 }
            $stale = $age -gt $ThresholdSeconds
            '{0:HH:mm:ss} waiting {1,3} file(s), oldest {2,4} s' -f $now, $waiting.Count, $age
            if ($stale -and (-not $alerting -or (Get-Date) -ge $lastSent.AddMinutes($RepeatMinutes))) {
                $job = if (JobPids) { 'The streaming job is running but not keeping up.' } else { 'The streaming job is NOT running: start it with .\ops.ps1 start' }
                $body = @(
                    "Live shopper data is $age seconds behind (limit $ThresholdSeconds s).", '',
                    "$($waiting.Count) file(s) have landed but are not yet in the database; the oldest is",
                    "$($waiting[0].Name), landed $($waiting[0].LastWriteTimeUtc.ToString('HH:mm:ss')) UTC.", '', $job, '',
                    'Nothing is lost: waiting files are counted as soon as the job catches up,',
                    'and no number is counted twice. Until then the dashboard is behind.',
                    'Check: .\ops.ps1 status    Job log: checkpoints\stream_events.log') -join "`r`n"
                if ($alerting) { $subject = "[KloudKart] STILL STALE: live shopper data $age s behind" }
                else { $subject = "[KloudKart] STALE: live shopper data $age s behind"; $since = $waiting[0].LastWriteTimeUtc }
                Send-Alert $subject $body
                $alerting = $true; $lastSent = Get-Date
            } elseif (-not $stale -and $alerting) {
                $body = "Live shopper data is fresh again (oldest waiting file: $age s).`r`nStale since $($since.ToString('HH:mm:ss')) UTC, recovered $($now.ToString('HH:mm:ss')) UTC."
                Send-Alert '[KloudKart] RECOVERED: live shopper data is fresh' $body
                $alerting = $false
            }
            Start-Sleep $IntervalSeconds
        }
    }
}
