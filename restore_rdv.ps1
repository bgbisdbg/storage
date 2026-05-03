$DB = "airflow"
$USER = "airflow"
$DB_HOST = "localhost"
$PORT = "5434"

# Перейдите в папку бэкапа
$date = "2026-04-07_18-56"  # ← замените на вашу дату
cd "C:\Users\dimon\storage\rdv_backup_$date"

Write-Host "Restoring data from: $(Get-Location)"

# ПОРЯДОК КРИТИЧЕН! (Foreign Keys)
$tables = @("trading_platform", "tickers", "src", "stocks", "dividends", "bonds", "tickers_bonds")

foreach ($table in $tables) {
    $csvFile = "rdv_$table.csv"
    Write-Host "Importing $csvFile into rdv.$table"

    if (Test-Path $csvFile) {
        psql -h $DB_HOST -p $PORT -U $USER -d $DB -c "\COPY rdv.$table FROM '$csvFile' WITH CSV HEADER"
        Write-Host "OK: rdv.$table restored"
    } else {
        Write-Host "ERROR: $csvFile not found"
    }
}

Write-Host "RESTORE COMPLETE!"