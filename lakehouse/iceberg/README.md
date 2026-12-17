# Iceberg
Nessie catalog is configured in Compose. Spark creates `lake.bronze` and writes raw Kafka payloads to `lake.bronze.crypto_trades_raw`. Create the `warehouse` bucket in SeaweedFS before writing; bucket provisioning is intentionally left as an explicit setup step.
