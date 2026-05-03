$DB = "airflow"
$USER = "airflow"
$DB_HOST = "localhost"
$PORT = "5434"          # ← 5434 из docker-compose!

$date = Get-Date -Format "yyyy-MM-dd_HH-mm"
$backupDir = "C:\Users\dimon\storage\rdv_backup_$date"
New-Item -ItemType Directory -Path $backupDir -Force
cd $backupDir

Write-Host "Backup started in: $backupDir"

$tables = @("trading_platform", "tickers", "src", "stocks", "dividends", "bonds", "tickers_bonds")

foreach ($table in $tables) {
    $csvFile = "rdv_$table.csv"
    Write-Host "Exporting rdv.$table to $csvFile"

    psql -h $DB_HOST -p $PORT -U $USER -d $DB -c "\COPY rdv.$table TO '$csvFile' WITH CSV HEADER"

    if (Test-Path $csvFile) {
        $size = [math]::Round((Get-Item $csvFile).Length/1MB,2)
        Write-Host "OK: $csvFile ($size MB)"
    } else {
        Write-Host "ERROR: $table failed"
    }
}

Compress-Archive "*.csv" "backup_$date.zip" -Force
Write-Host "DONE: backup_$date.zip created in $backupDir"