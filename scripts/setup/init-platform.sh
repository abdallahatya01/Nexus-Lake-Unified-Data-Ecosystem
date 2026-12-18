#!/usr/bin/env bash
set -euo pipefail

connector_file=ingestion/cdc/postgres-connector.json
connector_url=http://localhost:8083/connectors/financial-postgres-connector

if curl --silent --fail "$connector_url" >/dev/null; then
  config=$(python3 -c 'import json,sys; print(json.dumps(json.load(sys.stdin)["config"]))' < "$connector_file")
  curl --fail -X PUT "$connector_url/config" -H 'Content-Type: application/json' --data "$config"
else
  curl --fail -X POST http://localhost:8083/connectors -H 'Content-Type: application/json' --data @"$connector_file"
fi
