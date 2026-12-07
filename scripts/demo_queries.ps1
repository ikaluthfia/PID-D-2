$ErrorActionPreference = "Stop"

$repoRoot = Split-Path -Parent $PSScriptRoot
$envPath = Join-Path $repoRoot ".env"

if (-not (Test-Path $envPath)) {
    throw "File .env tidak ditemukan di root repositori."
}

$passwordLine = Get-Content $envPath |
    Where-Object { $_ -match '^\s*MYSQL_ROOT_PASSWORD\s*=' } |
    Select-Object -First 1

if (-not $passwordLine) {
    throw "MYSQL_ROOT_PASSWORD tidak ditemukan di .env."
}

$mysqlPassword = ($passwordLine -split "=", 2)[1].Trim()
$mysqlPassword = $mysqlPassword.Trim('"').Trim("'")
if (-not $mysqlPassword) {
    throw "MYSQL_ROOT_PASSWORD di .env kosong."
}

$mysqlQuery = @"
SELECT 'fact_trip' AS tabel, COUNT(*) AS jumlah_baris FROM fleet_dw.fact_trip
UNION ALL
SELECT 'fact_driver_daily', COUNT(*) FROM fleet_dw.fact_driver_daily
UNION ALL
SELECT 'fact_driving_event', COUNT(*) FROM fleet_dw.fact_driving_event
UNION ALL
SELECT 'fact_alert', COUNT(*) FROM fleet_dw.fact_alert;

SELECT fact.`date` AS tanggal, driver.driver_id, driver.name AS nama,
       fact.driver_score AS skor
FROM fleet_dw.fact_driver_daily AS fact
JOIN fleet_dw.dim_driver AS driver
  ON driver.driver_key = fact.driver_key
ORDER BY fact.driver_score ASC, fact.`date` DESC, driver.driver_id ASC
LIMIT 5;
"@

Write-Host "=== Jumlah baris tabel fakta fleet_dw ==="
$mysqlOutput = & docker compose exec -T --env "MYSQL_PWD=$mysqlPassword" mysql `
    mysql --user=root --table --execute $mysqlQuery 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "Query MySQL gagal: $($mysqlOutput -join [Environment]::NewLine)"
}
$mysqlOutput | ForEach-Object { Write-Host $_ }

Write-Host ""
Write-Host "=== Jumlah alert FUEL_DROP di fleet.alerts ==="
$mongoOutput = & docker compose exec -T mongodb mongosh fleet --quiet --eval `
    "db.alerts.countDocuments({ alert_type: 'FUEL_DROP' })" 2>&1
if ($LASTEXITCODE -ne 0) {
    throw "Query MongoDB gagal: $($mongoOutput -join [Environment]::NewLine)"
}
$mongoOutput | ForEach-Object { Write-Host $_ }
