"""Decode Apicurio Avro records using the Confluent-compatible wire format."""
import base64
from datetime import date, datetime
from decimal import Decimal
from functools import lru_cache
from io import BytesIO
import json
from urllib.request import urlopen
from urllib.parse import quote

AVRO_PRIMITIVE_TYPES = {
    "null",
    "boolean",
    "int",
    "long",
    "float",
    "double",
    "bytes",
    "string",
}
AVRO_STRUCTURAL_TYPES = {"record", "enum", "fixed", "array", "map", "error"}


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

    schema = _extract_schema(response, f"global ID {schema_id}")
    from fastavro import parse_schema

    named_schemas = {}
    for reference in _schema_references(schema):
        referenced_schema = _get_referenced_schema(registry_url, reference)
        parse_schema(referenced_schema, named_schemas=named_schemas)
    return parse_schema(schema, named_schemas=named_schemas)


@lru_cache(maxsize=256)
def _get_referenced_schema(registry_url, reference):
    request = urlopen(
        f"{registry_url}/groups/default/artifacts/{quote(reference, safe='')}",
        timeout=10,
    )
    with request:
        response = json.loads(request.read().decode("utf-8"))
    return _extract_schema(response, f"reference {reference}")


def _extract_schema(response, identifier):
    if isinstance(response, dict) and "content" in response:
        content = response["content"]
        if not isinstance(content, str):
            raise ValueError(f"Apicurio returned invalid schema content for {identifier}")
        return json.loads(content)
    return response


def _schema_references(schema):
    definitions = set()
    references = set()

    def full_name(name, namespace):
        if "." in name or not namespace:
            return name
        return f"{namespace}.{name}"

    def visit(node, namespace=None):
        if isinstance(node, list):
            for item in node:
                visit(item, namespace)
            return
        if isinstance(node, str):
            if node not in AVRO_PRIMITIVE_TYPES | AVRO_STRUCTURAL_TYPES:
                references.add(full_name(node, namespace))
            return
        if not isinstance(node, dict):
            return

        current_namespace = node.get("namespace", namespace)
        node_type = node.get("type")
        name = node.get("name")
        if (
            isinstance(node_type, str)
            and node_type in {"record", "enum", "fixed", "error"}
            and isinstance(name, str)
        ):
            definition = full_name(name, current_namespace)
            definitions.add(definition)
            if "." in definition:
                current_namespace = definition.rpartition(".")[0]

        visit(node_type, current_namespace)
        for field in node.get("fields", []):
            visit(field.get("type"), current_namespace)
        visit(node.get("items"), current_namespace)
        visit(node.get("values"), current_namespace)

    visit(schema)
    return references - definitions


def _json_value(value):
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, bytes):
        return base64.b64encode(value).decode("ascii")
    raise TypeError(f"Cannot encode Avro value of type {type(value).__name__} as JSON")
