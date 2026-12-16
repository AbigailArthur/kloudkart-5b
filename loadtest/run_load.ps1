<#
Load test (README stage 6): for each rate, a clean pipeline, the generator paced
with --rate for -Minutes, then what the pipeline did with it.

    .\loadtest\run_load.ps1                         the standard steps below
    .\loadtest\run_load.ps1 -Runs '78' -Minutes 1   one quick run

A run is 'R' (events/s) or 'flash:R' (flash sale paced to R). Normal traffic
is about 26 events/s (evidence/stream/live_normal_volume.csv: 15,639 rows in
600 s). Each run empties the event tables and the checkpoint: the cohort's
content repeats, so a second run on the same tables would find only repeats.
Results: loadtest/results/load_test.csv (one row per run) and, per run, the
generator's record and Spark's trigger log.

Steps go up until one breaks, then stop (-KeepGoing runs them all). A step
breaks when freshness breaks (95th percentile over 30 s, or the pipeline not
caught up -CatchUpSeconds after the feed ends), when the pipeline falls behind
(it absorbs less than 95% of what the generator delivered, so the backlog and
the delay keep growing beyond a short run), or when the generator itself
cannot keep up (it achieves less than 90% of the rate asked).
#>
param(
    [string[]]$Runs = @('26', '78', 'flash:156', '260', '780', '2600', '7800', '26000'),
    [double]$Minutes = 3,
    [int]$CatchUpSeconds = 300,
    [switch]$KeepGoing
)
Set-Location (Split-Path $PSScriptRoot -Parent)
$utf8 = New-Object System.Text.UTF8Encoding $false
$db = '-U $POSTGRES_USER -d ${POSTGRES_DB:-$POSTGRES_USER}'
function Sql([string]$q) { $q | docker compose exec -T db sh -c "psql -q -At -v ON_ERROR_STOP=1 $db" }
function Landed { @(Get-ChildItem landing\live, landing\archive -Recurse -Filter 'events_*.csv' -ErrorAction SilentlyContinue).Count }
function Median($values) { $s = @($values | Sort-Object); if ($s.Count) { $s[[math]::Floor($s.Count / 2)] } else { '' } }
New-Item -ItemType Directory -Force -Path loadtest\results | Out-Null
$csv = 'loadtest\results\load_test.csv'
$header = 'run,rate_asked_events_s,generator_achieved_events_s,rows_written,files,rows_per_file,pipeline_absorbed_events_s,' +
          'caught_up_seconds_after_feed,freshness_median_s,freshness_p95_s,freshness_max_s,files_over_30_s,median_s_first_half,median_s_second_half,' +
          'batches,rows_per_batch_median,trigger_ms_median,addbatch_ms_median,latestoffset_ms_median,falling_behind_warnings,' +
          'ledger_lines,events_new,repeats,quarantined,reconciles,spark_cpu_pct_avg,spark_cpu_pct_max,spark_mem_mib_max,db_cpu_pct_avg,cpus,memory_gb,verdict'
if (-not (Test-Path $csv)) { [IO.File]::WriteAllText((Join-Path (Get-Location) $csv), $header + "`n", $utf8) }
$id = docker compose ps -q spark
$nano, $mem = (docker inspect -f '{{.HostConfig.NanoCpus}} {{.HostConfig.Memory}}' $id).Split(' ')

foreach ($run in $Runs) {
    $flash = $run -like 'flash:*'
    $rate = [double]($run -replace '^flash:', '')
    $tag = $run -replace ':', '_'
    "=== run $run : $rate events/s for $Minutes min$(if ($flash) { ' (flash sale)' })"

    # clean pipeline
    .\ops.ps1 stop | Out-Null
    'TRUNCATE event, quarantine, ingest_ledger, minute_activity, minute_activity_v2;' | docker compose exec -T db sh -c "psql -q -v ON_ERROR_STOP=1 $db"
    Remove-Item checkpoints\stream_events.log, landing\live, landing\archive -Recurse -Force -ErrorAction SilentlyContinue
    docker compose exec -T spark rm -rf /opt/kloudkart/state/stream_events
    .\ops.ps1 start | Out-Null

    # CPU and memory every 5 s while the run lasts
    $stats = Start-Job { while ($true) { docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}'; Start-Sleep 5 } }

    $genArgs = @('event_generator.py', '--cohort', 'cohort_1', '--out', 'landing\live', '--rate', $rate, '--minutes', $Minutes,
                 '--emit-truth', "loadtest\results\truth_$tag.json")
    if ($flash) { $genArgs += '--flash-sale' }
    $gen = @(python @genArgs)
    $feedEnded = (Get-Date).ToUniversalTime()
    $achieved = ($gen | Select-String 'achieved ([\d,]+) events/s' | ForEach-Object { $_.Matches[0].Groups[1].Value -replace ',', '' }) | Select-Object -Last 1
    $truth = Get-Content "loadtest\results\truth_$tag.json" -Raw | ConvertFrom-Json

    # wait for the pipeline to catch up (every landed file in the ledger)
    $caught = $null
    foreach ($i in 1..($CatchUpSeconds / 2)) {
        if ([int](Sql 'SELECT count(DISTINCT file_name) FROM ingest_ledger;') -ge (Landed)) {
            $caught = [math]::Round(((Get-Date).ToUniversalTime() - $feedEnded).TotalSeconds); break }
        Start-Sleep 2
    }
    if ($null -eq $caught) { $caught = "not within $CatchUpSeconds" }
    Stop-Job $stats; $samples = @(Receive-Job $stats); Remove-Job $stats
    Copy-Item checkpoints\stream_events.log "loadtest\results\job_log_$tag.txt"

    # what the pipeline did
    $m = (Sql @"
SELECT round(sum(data_lines) / greatest(extract(epoch FROM max(committed_at) - min(landed_at)), 1)) || ',' ||
       round(percentile_cont(0.5) WITHIN GROUP (ORDER BY s)::numeric, 2) || ',' ||
       round(percentile_cont(0.95) WITHIN GROUP (ORDER BY s)::numeric, 2) || ',' ||
       round(max(s)::numeric, 2) || ',' || count(*) FILTER (WHERE s > 30) || ',' ||
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY s) FILTER (WHERE half = 1))::numeric, 2) || ',' ||
       round((percentile_cont(0.5) WITHIN GROUP (ORDER BY s) FILTER (WHERE half = 2))::numeric, 2) || ',' ||
       sum(data_lines) || ',' || sum(events_new) || ',' || sum(repeats) || ',' || sum(quarantined)
FROM (SELECT file_name, sum(data_lines) AS data_lines, sum(events_new) AS events_new, sum(repeats) AS repeats,
             sum(quarantined) AS quarantined, min(landed_at) AS landed_at, min(committed_at) AS committed_at,
             extract(epoch FROM min(committed_at) - min(landed_at)) AS s,
             ntile(2) OVER (ORDER BY min(landed_at)) AS half
      FROM ingest_ledger GROUP BY file_name) AS f;
"@).Split(',')
    $log = Get-Content "loadtest\results\job_log_$tag.txt"
    $p = @($log | Where-Object { $_ -like '{"progress"*' } | ForEach-Object { $_ | ConvertFrom-Json })
    $sparkCpu = @($samples | Where-Object { $_ -like '*spark*' } | ForEach-Object { [double]($_.Split(',')[1] -replace '%', '') })
    $sparkMem = @($samples | Where-Object { $_ -like '*spark*' } | ForEach-Object {
        $u = ($_.Split(',')[2] -split ' / ')[0]
        if ($u -like '*GiB') { [double]($u -replace 'GiB', '') * 1024 } else { [double]($u -replace 'MiB', '') } })
    $dbCpu = @($samples | Where-Object { $_ -like '*analytics*' } | ForEach-Object { [double]($_.Split(',')[1] -replace '%', '') })
    $reconciles = ([int64]$m[7] -eq [int64]$truth.rows) -and ([int64]$m[7] -eq [int64]$m[8] + [int64]$m[9] + [int64]$m[10])
    $row = @($run, $rate, $achieved, $truth.rows, $truth.batches, [math]::Round($truth.rows / [math]::Max($truth.batches, 1)), $m[0],
             $caught, $m[1], $m[2], $m[3], $m[4], $m[5], $m[6],
             $p.Count, (Median ($p | ForEach-Object { $_.rows })), (Median ($p | ForEach-Object { $_.ms.triggerExecution })),
             (Median ($p | ForEach-Object { $_.ms.addBatch })), (Median ($p | ForEach-Object { $_.ms.latestOffset })),
             @($log | Select-String 'falling behind').Count,
             $m[7], $m[8], $m[9], $m[10], $reconciles,
             $(if ($sparkCpu) { [math]::Round(($sparkCpu | Measure-Object -Average).Average) }), $(if ($sparkCpu) { ($sparkCpu | Measure-Object -Maximum).Maximum }),
             $(if ($sparkMem) { [math]::Round(($sparkMem | Measure-Object -Maximum).Maximum) }),
             $(if ($dbCpu) { [math]::Round(($dbCpu | Measure-Object -Average).Average) }),
             ([double]$nano / 1e9), [math]::Round([double]$mem / 1GB, 2))
    $broke = @()
    if ($caught -is [string] -or [double]$m[2] -gt 30) { $broke += 'freshness broke' }
    if ($achieved -and [double]$m[0] -lt 0.95 * [double]$achieved) { $broke += 'pipeline falling behind' }
    if (-not $achieved -or [double]$achieved -lt 0.9 * $rate) { $broke += 'generator could not keep up' }
    $verdict = if ($broke) { $broke -join ' and ' } else { 'ok' }
    [IO.File]::AppendAllText((Join-Path (Get-Location) $csv), (($row + $verdict) -join ',') + "`n", $utf8)
    "    achieved $achieved events/s, absorbed $($m[0]) events/s, freshness median $($m[1]) s / p95 $($m[2]) s / max $($m[3]) s, caught up $caught s after the feed, reconciles $reconciles : $verdict"
    if ($broke -and -not $KeepGoing) { "    stopping: this step broke"; break }
}
.\ops.ps1 stop | Out-Null
'load test finished; the streaming job is stopped. Results: loadtest\results\load_test.csv'
