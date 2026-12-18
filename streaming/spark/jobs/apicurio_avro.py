"""Decode Apicurio Avro records using the Confluent-compatible wire format."""
import base64
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
from io import BytesIO
import json
from urllib.request import urlopen


def decode_avro_to_json(value, registry_url):
    """Return a JSON representation of an Avro Kafka key/value."""
    if value is None:
        return None

    data = bytes(value)
    if data.lstrip().startswith(b"{"):
        return data.decode("utf-8")
    if len(data) < 5 or data[0] != 0:
        raise ValueError("Kafka record is neither legacy JSON nor Confluent-framed Avro")

    schema_id = int.from_bytes(data[1:5], byteorder="big", signed=False)
    schema = _get_schema(registry_url.rstrip("/"), schema_id)

    from fastavro import schemaless_reader

    record = schemaless_reader(BytesIO(data[5:]), schema)
    return json.dumps(record, default=_json_value)


@lru_cache(maxsize=256)
def _get_schema(registry_url, schema_id):
    request = urlopen(
        f"{registry_url}/ids/globalIds/{schema_id}",
        timeout=10,
    )
    with request:
        response = json.loads(request.read().decode("utf-8"))

    content = response.get("content")
    if not isinstance(content, str):
        raise ValueError(f"Apicurio returned no schema content for global ID {schema_id}")
    from fastavro import parse_schema

    return parse_schema(json.loads(content))


def _json_value(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    raise TypeError(f"Cannot encode Avro value of type {type(value).__name__} as JSON")
