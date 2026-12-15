#!/usr/bin/env python3
"""Embed sample Lab 4 policy chunks with Flink and upsert them into MongoDB Atlas."""

from __future__ import annotations

import argparse
import json
import logging
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus, urlsplit, urlunsplit

from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import dotenv_values
from pymongo import MongoClient
from pymongo.errors import CollectionInvalid
from pymongo.operations import SearchIndexModel

from scripts.common.terraform import (
    extract_kafka_credentials,
    get_project_root,
    run_terraform_output,
)
from scripts.common.test_mongodb_credentials import WORKSHOP_MONGODB

LOGGER = logging.getLogger("lab4_ingest_sample_policies")
DEFAULT_SAMPLE_PATH = Path("assets/lab4/data/sample_fema_policy_chunks.jsonl")
MONGODB_DATABASE = "vector_search"
MONGODB_COLLECTION = "documents_lab4"
VECTOR_INDEX = "vector_index"
DOCUMENT_FIELDS = (
    "document_id",
    "chunk",
    "pages",
    "section_reference",
    "title",
    "fraud_categories",
    "policy_keywords",
    "char_count",
)
ARRAY_FIELDS = ("fraud_categories", "policy_keywords")
STRING_FIELDS = (
    "document_id",
    "chunk",
    "pages",
    "section_reference",
    "title",
)


def _read_documents(path: Path) -> list[dict[str, Any]]:
    documents: list[dict[str, Any]] = []
    chunk_counts: dict[str, int] = {}

    with path.open(encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                document = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"{path}:{line_number}: invalid JSON: {exc}") from exc
            if not isinstance(document, dict):
                raise TypeError(f"{path}:{line_number}: expected a JSON object")

            missing = [
                field
                for field in DOCUMENT_FIELDS
                if field != "char_count" and field not in document
            ]
            if missing:
                raise ValueError(
                    f"{path}:{line_number}: missing required fields: {', '.join(missing)}"
                )

            for field in STRING_FIELDS:
                if not isinstance(document[field], str) or not document[field].strip():
                    raise ValueError(
                        f"{path}:{line_number}: {field} must be a non-empty string"
                    )
            for field in ARRAY_FIELDS:
                values = document[field]
                if not isinstance(values, list) or not all(
                    isinstance(value, str) and value.strip() for value in values
                ):
                    raise ValueError(
                        f"{path}:{line_number}: {field} must be an array of non-empty strings"
                    )

            char_count = document.get("char_count", len(document["chunk"]))
            if type(char_count) is not int or char_count != len(document["chunk"]):
                raise ValueError(
                    f"{path}:{line_number}: char_count must equal the chunk length"
                )

            source_document_id = document["document_id"]
            chunk_number = chunk_counts.get(source_document_id, 0) + 1
            chunk_counts[source_document_id] = chunk_number
            documents.append(
                {
                    **document,
                    "document_id": f"{source_document_id}#chunk-{chunk_number:04d}",
                    "char_count": char_count,
                }
            )

    if not documents:
        raise ValueError(f"No documents found in {path}")
    return documents


def _avro_schema(table_name: str) -> dict[str, Any]:
    fields: list[dict[str, Any]] = []
    for field in DOCUMENT_FIELDS:
        if field in ARRAY_FIELDS:
            field_type: Any = {
                "type": "array",
                "items": ["null", "string"],
            }
        elif field == "char_count":
            field_type = "int"
        else:
            field_type = "string"
        fields.append(
            {
                "name": field,
                "type": ["null", field_type],
                "default": None,
            }
        )
    return {
        "type": "record",
        "name": f"{table_name}_value",
        "namespace": "org.apache.flink.avro.generated.record",
        "fields": fields,
    }


def _redact_command(command: list[str]) -> str:
    redacted: list[str] = []
    redact_next = False
    for part in command:
        if redact_next:
            redacted.append("<redacted>")
            redact_next = False
        else:
            redacted.append(part)
            if part in {"--api-secret", "--schema-registry-api-secret"}:
                redact_next = True
    return " ".join(redacted)


def _run(command: list[str], input_text: str | None = None, timeout: int = 120) -> str:
    result = subprocess.run(
        command,
        input=input_text,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(
            f"Command failed: {_redact_command(command)}\n"
            f"STDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result.stdout


def _flink_statement_args(
    credentials: dict[str, str], cloud_provider: str, region: str
) -> list[str]:
    return [
        "--environment",
        credentials["environment_id"],
        "--compute-pool",
        credentials["compute_pool_id"],
        "--service-account",
        credentials["service_account_id"],
        "--cloud",
        cloud_provider,
        "--region",
        region,
        "--database",
        credentials["cluster_id"],
        "--property",
        (
            "sql.current-catalog="
            f"{credentials['environment_name']},sql.current-database={credentials['cluster_name']}"
        ),
    ]


def _create_statement(
    name: str,
    sql: str,
    credentials: dict[str, str],
    cloud_provider: str,
    region: str,
    wait: bool = True,
) -> None:
    command = ["confluent", "flink", "statement", "create", name]
    command.extend(_flink_statement_args(credentials, cloud_provider, region))
    if wait:
        command.append("--wait")
    command.extend(["--sql", sql])
    _run(command, timeout=180)


def _stop_delete_statement(
    name: str, credentials: dict[str, str], cloud_provider: str, region: str
) -> None:
    common = [
        "--environment",
        credentials["environment_id"],
        "--cloud",
        cloud_provider,
        "--region",
        region,
    ]
    try:
        _run(
            ["confluent", "flink", "statement", "stop", name, *common],
            timeout=60,
        )
    except (RuntimeError, FileNotFoundError, subprocess.TimeoutExpired) as exc:
        LOGGER.warning("Could not stop temporary statement %s: %s", name, exc)
    try:
        _run(
            [
                "confluent",
                "flink",
                "statement",
                "delete",
                name,
                *common,
                "--force",
            ],
            timeout=60,
        )
    except (RuntimeError, FileNotFoundError, subprocess.TimeoutExpired) as exc:
        LOGGER.warning("Could not delete temporary statement %s: %s", name, exc)


def _write_schema_file(table_name: str) -> Path:
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".avsc", delete=False, prefix="lab4_policy_schema_"
    ) as schema_file:
        json.dump(_avro_schema(table_name), schema_file)
        return Path(schema_file.name)


def _avro_value(document: dict[str, Any]) -> dict[str, Any]:
    value: dict[str, Any] = {}
    for field in DOCUMENT_FIELDS:
        item = document[field]
        if field in ARRAY_FIELDS:
            value[field] = (
                {"array": [{"string": element} for element in item]} if item else None
            )
        else:
            value[field] = {("int" if field == "char_count" else "string"): item}
    return value


def _produce_documents(
    documents: list[dict[str, Any]], credentials: dict[str, str], topic: str
) -> None:
    schema_path = _write_schema_file(topic)
    try:
        command = [
            "confluent",
            "kafka",
            "topic",
            "produce",
            topic,
            "--value-format",
            "avro",
            "--schema",
            str(schema_path),
            "--parse-key",
            "--delimiter",
            "\t",
            "--bootstrap",
            credentials["bootstrap_servers"],
            "--api-key",
            credentials["kafka_api_key"],
            "--api-secret",
            credentials["kafka_api_secret"],
            "--schema-registry-endpoint",
            credentials["schema_registry_url"],
            "--schema-registry-api-key",
            credentials["schema_registry_api_key"],
            "--schema-registry-api-secret",
            credentials["schema_registry_api_secret"],
            "--environment",
            credentials["environment_id"],
            "--cluster",
            credentials["cluster_id"],
        ]
        payload = "".join(
            f"{document['document_id']}\t{json.dumps(_avro_value(document))}\n"
            for document in documents
        )
        _run(command, input_text=payload, timeout=120)
    finally:
        schema_path.unlink(missing_ok=True)


def _consume_embeddings(
    expected_ids: set[str],
    credentials: dict[str, str],
    topic: str,
    timeout_seconds: int,
) -> list[dict[str, Any]]:
    schema_registry = SchemaRegistryClient(
        {
            "url": credentials["schema_registry_url"],
            "basic.auth.user.info": (
                f"{credentials['schema_registry_api_key']}:"
                f"{credentials['schema_registry_api_secret']}"
            ),
        }
    )
    deserializer = AvroDeserializer(schema_registry)
    consumer = Consumer(
        {
            "bootstrap.servers": credentials["bootstrap_servers"].replace(
                "SASL_SSL://", ""
            ),
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": credentials["kafka_api_key"],
            "sasl.password": credentials["kafka_api_secret"],
            "group.id": f"lab4-policy-loader-{uuid.uuid4().hex}",
            "auto.offset.reset": "earliest",
        }
    )

    try:
        metadata = consumer.list_topics(topic, timeout=20)
        topic_metadata = metadata.topics.get(topic)
        if topic_metadata is None or topic_metadata.error is not None:
            raise RuntimeError(f"Could not read Flink output topic {topic!r}")
        partitions = [
            TopicPartition(topic, partition_id, 0)
            for partition_id in sorted(topic_metadata.partitions)
        ]
        if not partitions:
            raise RuntimeError(f"Flink output topic {topic!r} has no partitions")
        consumer.assign(partitions)

        found: dict[str, dict[str, Any]] = {}
        deadline = time.monotonic() + timeout_seconds
        while time.monotonic() < deadline and expected_ids - found.keys():
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                if message.error().code() == KafkaError._PARTITION_EOF:
                    continue
                raise RuntimeError(f"Kafka consume failed: {message.error()}")
            record = deserializer(
                message.value(), SerializationContext(topic, MessageField.VALUE)
            )
            if record and record.get("document_id") in expected_ids:
                found[record["document_id"]] = record

        missing = expected_ids - found.keys()
        if missing:
            raise TimeoutError(
                f"Timed out waiting for {len(missing)} embedded policy chunks: "
                f"{sorted(missing)}"
            )
        return [found[document_id] for document_id in sorted(expected_ids)]
    finally:
        consumer.close()


def _mongodb_collection(
    root: Path, database: str, collection: str, cloud_provider: str
):
    credentials = dotenv_values(root / "credentials.env")
    connection_string = str(
        credentials.get("TF_VAR_mongodb_connection_string")
        or credentials.get("mongodb_connection_string")
        or ""
    ).strip()
    username = str(
        credentials.get("TF_VAR_mongodb_username")
        or credentials.get("mongodb_username")
        or ""
    ).strip()
    password = str(
        credentials.get("TF_VAR_mongodb_password")
        or credentials.get("mongodb_password")
        or ""
    ).strip()
    configured = (connection_string, username, password)
    if any(configured) and not all(configured):
        raise ValueError(
            "credentials.env must define TF_VAR_mongodb_connection_string, "
            "TF_VAR_mongodb_username, and TF_VAR_mongodb_password together"
        )
    if not all(configured):
        workshop_credentials = WORKSHOP_MONGODB.get("lab4", {}).get(cloud_provider)
        if not workshop_credentials:
            raise ValueError(
                f"No Lab 4 MongoDB Atlas configuration for {cloud_provider!r}"
            )
        connection_string = workshop_credentials["connection_string"]
        username = workshop_credentials["username"]
        password = workshop_credentials["password"]

    parsed = urlsplit(connection_string)
    if parsed.scheme not in {"mongodb", "mongodb+srv"} or not parsed.hostname:
        raise ValueError(
            "TF_VAR_mongodb_connection_string must be a MongoDB URI with a hostname"
        )
    if parsed.username or parsed.password:
        raise ValueError(
            "Provide the MongoDB URI without embedded credentials; the loader "
            "uses the separate username/password settings."
        )
    authority = f"{quote_plus(username)}:{quote_plus(password)}@{parsed.hostname}"
    if parsed.port:
        authority += f":{parsed.port}"
    uri = urlunsplit(
        (parsed.scheme, authority, parsed.path, parsed.query, parsed.fragment)
    )
    client = MongoClient(uri, serverSelectionTimeoutMS=8000)
    client.admin.command("ping")
    return client, client[database][collection]


def _ensure_collection_exists(collection) -> None:
    try:
        collection.database.create_collection(collection.name)
    except CollectionInvalid:
        if collection.name not in collection.database.list_collection_names():
            raise


def _ensure_vector_index(
    collection, index_name: str, dimensions: int, timeout_seconds: int
) -> None:
    indexes = list(collection.list_search_indexes())
    existing = next(
        (index for index in indexes if index.get("name") == index_name), None
    )
    if existing:
        if existing.get("type") != "vectorSearch":
            raise ValueError(
                f"Atlas index {index_name!r} exists but is not a vectorSearch index"
            )
        fields = existing.get("latestDefinition", {}).get("fields", [])
        vector_field = next(
            (
                field
                for field in fields
                if field.get("type") == "vector" and field.get("path") == "embedding"
            ),
            None,
        )
        if (
            vector_field is None
            or vector_field.get("numDimensions") != dimensions
            or vector_field.get("similarity") != "cosine"
        ):
            raise ValueError(
                f"Atlas index {index_name!r} must index embedding with "
                f"{dimensions} dimensions and cosine similarity"
            )
    else:
        collection.create_search_index(
            SearchIndexModel(
                definition={
                    "fields": [
                        {
                            "type": "vector",
                            "path": "embedding",
                            "numDimensions": dimensions,
                            "similarity": "cosine",
                        }
                    ]
                },
                name=index_name,
                type="vectorSearch",
            )
        )

    deadline = time.monotonic() + timeout_seconds
    while time.monotonic() < deadline:
        indexes = list(collection.list_search_indexes())
        ready_index = next(
            (index for index in indexes if index.get("name") == index_name), None
        )
        if ready_index and ready_index.get("status") == "READY":
            return
        if ready_index and ready_index.get("status") == "FAILED":
            raise RuntimeError(f"Atlas vector index {index_name!r} failed to build")
        time.sleep(2)
    raise TimeoutError(
        f"Atlas vector index {index_name!r} was not READY after "
        f"{timeout_seconds} seconds"
    )


def _credentials(root: Path) -> tuple[dict[str, str], str, str]:
    core_state = root / "terraform" / "core" / "terraform.tfstate"
    if not core_state.exists():
        raise FileNotFoundError(
            f"Terraform core state not found at {core_state}; deploy Lab 4 first."
        )
    outputs = run_terraform_output(core_state)
    cloud_provider = outputs.get("cloud_provider")
    region = outputs.get("cloud_region")
    if cloud_provider not in {"aws", "azure"}:
        raise ValueError(
            "Terraform core state must contain cloud_provider set to 'aws' or 'azure'"
        )
    if not isinstance(region, str) or not region:
        raise KeyError("Terraform core state does not contain cloud_region")
    return extract_kafka_credentials(cloud_provider, root), cloud_provider, region


def _cleanup(
    insert_statement: str,
    input_table: str,
    output_table: str,
    credentials: dict[str, str],
    cloud_provider: str,
    region: str,
) -> None:
    _stop_delete_statement(insert_statement, credentials, cloud_provider, region)
    for table in (output_table, input_table):
        try:
            _create_statement(
                f"lab4-policy-drop-{table.removeprefix('lab4_policy_').replace('_', '-')}",
                f"DROP TABLE IF EXISTS {table};",
                credentials,
                cloud_provider,
                region,
            )
        except (RuntimeError, FileNotFoundError, subprocess.TimeoutExpired) as exc:
            LOGGER.warning("Could not drop temporary Flink table %s: %s", table, exc)


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Embed bundled sample Lab 4 policy chunks with the deployed Flink "
            "embedding model and upsert them into MongoDB Atlas."
        )
    )
    parser.add_argument(
        "--input",
        type=Path,
        help=f"JSONL corpus file (default: {DEFAULT_SAMPLE_PATH})",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=300,
        help="Maximum time to wait for Flink embeddings (default: 300)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and summarize input without connecting to Confluent or MongoDB",
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")

    if args.timeout_seconds < 1:
        parser.error("--timeout-seconds must be at least 1")

    root = get_project_root()
    corpus_path = args.input or root / DEFAULT_SAMPLE_PATH
    documents = _read_documents(corpus_path)
    if args.dry_run:
        print(f"Validated {len(documents)} sample policy chunks from {corpus_path}:")
        for document in documents:
            print(
                f"- {document['document_id']}: {document['title']} "
                f"({document['char_count']} chars)"
            )
        return 0

    credentials, cloud_provider, region = _credentials(root)
    suffix = uuid.uuid4().hex[:12]
    input_table = f"lab4_policy_input_{suffix}"
    output_table = f"lab4_policy_embed_{suffix}"
    insert_statement = f"lab4-policy-embed-{suffix}"
    embedded: list[dict[str, Any]] = []
    try:
        input_fields = ", ".join(
            f"{field} "
            + (
                "ARRAY<STRING>"
                if field in ARRAY_FIELDS
                else "INT"
                if field == "char_count"
                else "STRING"
            )
            for field in DOCUMENT_FIELDS
        )
        output_fields = f"{input_fields}, embedding ARRAY<FLOAT>"
        _create_statement(
            f"lab4-policy-create-input-{suffix}",
            f"CREATE TABLE {input_table} ({input_fields});",
            credentials,
            cloud_provider,
            region,
        )
        _create_statement(
            f"lab4-policy-create-output-{suffix}",
            f"CREATE TABLE {output_table} ({output_fields});",
            credentials,
            cloud_provider,
            region,
        )
        projected_fields = ", ".join(f"source.{field}" for field in DOCUMENT_FIELDS)
        _create_statement(
            insert_statement,
            f"INSERT INTO {output_table} "
            f"SELECT {projected_fields}, prediction.embedding "
            f"FROM {input_table} AS source, "
            "LATERAL TABLE(ML_PREDICT('llm_embedding_model', source.chunk)) "
            "AS prediction;",
            credentials,
            cloud_provider,
            region,
        )
        _produce_documents(documents, credentials, input_table)
        embedded = _consume_embeddings(
            {document["document_id"] for document in documents},
            credentials,
            output_table,
            args.timeout_seconds,
        )
    finally:
        _cleanup(
            insert_statement,
            input_table,
            output_table,
            credentials,
            cloud_provider,
            region,
        )

    dimensions = len(embedded[0].get("embedding") or [])
    if not dimensions:
        raise RuntimeError("Flink returned an empty embedding")
    if any(len(document.get("embedding") or []) != dimensions for document in embedded):
        raise RuntimeError("Flink returned embeddings with inconsistent dimensions")

    client, collection = _mongodb_collection(
        root, MONGODB_DATABASE, MONGODB_COLLECTION, cloud_provider
    )
    try:
        _ensure_collection_exists(collection)
        _ensure_vector_index(collection, VECTOR_INDEX, dimensions, args.timeout_seconds)
        for document in embedded:
            collection.replace_one(
                {"document_id": document["document_id"]},
                {field: document[field] for field in DOCUMENT_FIELDS}
                | {"embedding": document["embedding"]},
                upsert=True,
            )
    finally:
        client.close()

    print(
        f"Upserted {len(embedded)} policy chunks into "
        f"{MONGODB_DATABASE}.{MONGODB_COLLECTION}; Atlas index "
        f"{VECTOR_INDEX!r} uses {dimensions} dimensions."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
