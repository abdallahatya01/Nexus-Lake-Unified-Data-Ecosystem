import importlib.util
import json
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parents[2]
MODULE_PATH = ROOT / "streaming" / "spark" / "jobs" / "apicurio_avro.py"
SPEC = importlib.util.spec_from_file_location("apicurio_avro", MODULE_PATH)
apicurio_avro = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = apicurio_avro
SPEC.loader.exec_module(apicurio_avro)
decode_avro_to_json = apicurio_avro.decode_avro_to_json


def test_decode_avro_to_json_preserves_legacy_json():
    payload = b'{"payload":{"op":"c"}}'

    assert decode_avro_to_json(payload, "http://apicurio:8080/apis/registry/v2") == payload.decode()


def test_decode_avro_to_json_rejects_unrecognized_wire_format():
    with pytest.raises(ValueError, match="neither legacy JSON nor Confluent-framed Avro"):
        decode_avro_to_json(b"not-avro", "http://apicurio:8080/apis/registry/v2")


@pytest.mark.parametrize("wrapped", [True, False])
def test_decode_avro_to_json_fetches_schema_and_decodes_confluent_frame(monkeypatch, wrapped):
    schema = {"type": "record", "name": "Trade", "fields": [{"name": "id", "type": "long"}]}
    response = {"content": json.dumps(schema)} if wrapped else schema
    response_data = json.dumps(response).encode()
    schema_id = 17 if wrapped else 18
    parsed_schema = {"parsed": schema}

    def schemaless_reader(stream, received_schema):
        assert stream.read() == b"encoded"
        assert received_schema == parsed_schema
        return {"id": 42}

    monkeypatch.setitem(
        sys.modules,
        "fastavro",
        SimpleNamespace(
            parse_schema=lambda received_schema, **_kwargs: parsed_schema,
            schemaless_reader=schemaless_reader,
        ),
    )

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self):
            return response_data

    monkeypatch.setattr("apicurio_avro.urlopen", lambda *_args, **_kwargs: Response())
    payload = b"\x00" + schema_id.to_bytes(4, "big") + b"encoded"

    assert json.loads(decode_avro_to_json(payload, "http://apicurio:8080/apis/registry/v2")) == {"id": 42}


def test_decode_resolves_external_avro_named_schemas(monkeypatch):
    source_schema = {
        "type": "record",
        "name": "Source",
        "namespace": "io.debezium.connector.postgresql",
        "fields": [],
    }
    source_name = "io.debezium.connector.postgresql.Source"
    envelope_schema = {
        "type": "record",
        "name": "Envelope",
        "namespace": "pg_financial.public.users",
        "fields": [{"name": "source", "type": source_name}],
    }
    parsed_names = set()

    def parse_schema(schema, named_schemas=None):
        named_schemas = named_schemas if named_schemas is not None else {}
        name = schema["namespace"] + "." + schema["name"]
        if name == source_name:
            named_schemas[name] = schema
        else:
            assert source_name in named_schemas
            parsed_names.update(named_schemas)
        return schema

    monkeypatch.setitem(sys.modules, "fastavro", SimpleNamespace(parse_schema=parse_schema))

    class Response:
        def __init__(self, schema):
            self.data = json.dumps(schema).encode()

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self):
            return self.data

    def urlopen(url, **_kwargs):
        if url.endswith("/ids/globalIds/19"):
            return Response(envelope_schema)
        if url.endswith("/groups/default/artifacts/" + source_name):
            return Response(source_schema)
        raise AssertionError(f"Unexpected schema URL: {url}")

    monkeypatch.setattr("apicurio_avro.urlopen", urlopen)
    apicurio_avro._get_schema.cache_clear()
    apicurio_avro._get_referenced_schema.cache_clear()
    try:
        assert apicurio_avro._get_schema(
            "http://apicurio:8080/apis/registry/v2", 19
        ) == envelope_schema
    finally:
        apicurio_avro._get_schema.cache_clear()
        apicurio_avro._get_referenced_schema.cache_clear()

    assert source_name in parsed_names
