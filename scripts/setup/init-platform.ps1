$ErrorActionPreference = "Stop"
$connector = Get-Content "ingestion/cdc/postgres-connector.json" -Raw | ConvertFrom-Json
$connectorUri = "http://localhost:8083/connectors/$($connector.name)"

try {
    Invoke-RestMethod -Method Get -Uri $connectorUri | Out-Null
    $exists = $true
}
catch {
    if ($_.Exception.Response -and $_.Exception.Response.StatusCode -eq [System.Net.HttpStatusCode]::NotFound) {
        $exists = $false
    }
    else {
        throw
    }
}

if ($exists) {
    $config = $connector.config | ConvertTo-Json -Depth 100
    Invoke-RestMethod -Method Put -Uri "$connectorUri/config" -ContentType "application/json" -Body $config
}
else {
    $body = $connector | ConvertTo-Json -Depth 100
    Invoke-RestMethod -Method Post -Uri "http://localhost:8083/connectors" -ContentType "application/json" -Body $body
}
