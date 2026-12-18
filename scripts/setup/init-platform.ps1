$ErrorActionPreference = "Stop"
$body = Get-Content "ingestion/cdc/postgres-connector.json" -Raw
Invoke-RestMethod -Method Post -Uri "http://localhost:8083/connectors" -ContentType "application/json" -Body $body
