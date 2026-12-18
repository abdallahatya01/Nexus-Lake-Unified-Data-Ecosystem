import importlib.util
import json
from pathlib import Path
import sys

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


def test_decode_avro_to_json_fetches_schema_and_decodes_confluent_frame(monkeypatch):
    fastavro = pytest.importorskip("fastavro")
    schema = {"type": "record", "name": "Trade", "fields": [{"name": "id", "type": "long"}]}
    response_data = json.dumps({"content": json.dumps(schema)}).encode()

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def read(self):
            return response_data

    monkeypatch.setattr("apicurio_avro.urlopen", lambda *_args, **_kwargs: Response())
    encoded_record = fastavro.schemaless_writer
    from io import BytesIO

    record_bytes = BytesIO()
    encoded_record(record_bytes, schema, {"id": 42})
    payload = b"\x00" + (17).to_bytes(4, "big") + record_bytes.getvalue()

    assert json.loads(decode_avro_to_json(payload, "http://apicurio:8080/apis/registry/v2")) == {"id": 42}
