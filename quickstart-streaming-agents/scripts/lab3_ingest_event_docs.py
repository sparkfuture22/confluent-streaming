#!/usr/bin/env python3
"""Embed Lab 3 event documents with Flink and upsert them into MongoDB Atlas."""

from __future__ import annotations

import json
import logging
import subprocess
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from pymongo import MongoClient

from scripts.common.terraform import run_terraform_output

LOGGER = logging.getLogger("lab3_ingest_event_docs")
DOCUMENT_FIELDS = ("document_id", "chunk")
EMBEDDING_DIMENSIONS = 1536
VECTOR_INDEX = "vector_index"


def _avro_schema(table_name: str) -> dict[str, Any]:
    return {
        "type": "record",
        "name": f"{table_name}_value",
        "namespace": "org.apache.flink.avro.generated.record",
        "fields": [
            {
                "name": field,
                "type": ["null", "string"],
                "default": None,
            }
            for field in DOCUMENT_FIELDS
        ],
    }


def _avro_value(document: dict[str, str]) -> dict[str, dict[str, str]]:
    return {field: {"string": document[field]} for field in DOCUMENT_FIELDS}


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
        redacted = []
        redact_next = False
        for part in command:
            if redact_next:
                redacted.append("<redacted>")
                redact_next = False
            else:
                redacted.append(part)
                if part in {"--api-secret", "--schema-registry-api-secret"}:
                    redact_next = True
        raise RuntimeError(
            f"Command failed: {' '.join(redacted)}\n"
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
) -> None:
    command = ["confluent", "flink", "statement", "create", name]
    command.extend(_flink_statement_args(credentials, cloud_provider, region))
    command.extend(["--wait", "--sql", sql])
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
    for action in ("stop", "delete"):
        command = ["confluent", "flink", "statement", action, name, *common]
        if action == "delete":
            command.append("--force")
        try:
            _run(command, timeout=60)
        except (RuntimeError, FileNotFoundError, subprocess.TimeoutExpired) as exc:
            LOGGER.warning("Could not %s temporary statement %s: %s", action, name, exc)


def _write_schema_file(table_name: str) -> Path:
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".avsc", delete=False, prefix="lab3_event_schema_"
    ) as schema_file:
        json.dump(_avro_schema(table_name), schema_file)
        return Path(schema_file.name)


def _produce_documents(
    documents: list[dict[str, str]], credentials: dict[str, str], topic: str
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
            "group.id": f"lab3-event-loader-{uuid.uuid4().hex}",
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
                f"Timed out waiting for {len(missing)} embedded event documents: "
                f"{sorted(missing)}"
            )
        return [found[document_id] for document_id in sorted(expected_ids)]
    finally:
        consumer.close()


def _upsert_documents(
    documents: list[dict[str, Any]], mongodb_credentials: dict[str, str]
) -> None:
    client = MongoClient(
        mongodb_credentials["connection_string"],
        username=mongodb_credentials["username"],
        password=mongodb_credentials["password"],
        serverSelectionTimeoutMS=8000,
    )
    try:
        collection = client[mongodb_credentials["database"]][
            mongodb_credentials["collection"]
        ]
        for document in documents:
            collection.replace_one(
                {"document_id": document["document_id"]},
                {
                    "document_id": document["document_id"],
                    "chunk": document["chunk"],
                    "embedding": document["embedding"],
                },
                upsert=True,
            )
    finally:
        client.close()


def ingest_event_documents(
    documents: list[dict[str, Any]],
    credentials: dict[str, str],
    mongodb_credentials: dict[str, str],
    project_root: Path,
    cloud_provider: str,
    timeout_seconds: int = 300,
) -> None:
    """Embed documents with the deployed Flink model, then upsert their vectors."""
    if timeout_seconds < 1:
        raise ValueError("timeout_seconds must be at least 1")
    if not documents:
        raise ValueError("No Lab 3 event documents were provided for ingestion")
    normalized: list[dict[str, str]] = []
    for document in documents:
        document_id = document.get("document_id")
        chunk = document.get("document_text")
        if not isinstance(document_id, str) or not document_id.strip():
            raise ValueError("Lab 3 event document IDs must be non-empty strings")
        if not isinstance(chunk, str) or not chunk.strip():
            raise ValueError("Lab 3 event document text must not be empty")
        normalized.append({"document_id": document_id, "chunk": chunk})

    ids = [document["document_id"] for document in normalized]
    if len(set(ids)) != len(ids):
        raise ValueError("Lab 3 event documents must have unique non-empty IDs")

    state_path = project_root / "terraform" / "core" / "terraform.tfstate"
    outputs = run_terraform_output(state_path)
    region = outputs.get("cloud_region")
    if not isinstance(region, str) or not region:
        raise KeyError("Terraform core state does not contain cloud_region")

    suffix = uuid.uuid4().hex[:12]
    input_table = f"lab3_event_input_{suffix}"
    output_table = f"lab3_event_embed_{suffix}"
    insert_statement = f"lab3-event-embed-{suffix}"
    expected_ids = set(ids)
    try:
        _create_statement(
            f"lab3-event-create-input-{suffix}",
            f"CREATE TABLE {input_table} (document_id STRING, chunk STRING);",
            credentials,
            cloud_provider,
            region,
        )
        _create_statement(
            f"lab3-event-create-output-{suffix}",
            f"CREATE TABLE {output_table} "
            "(document_id STRING, chunk STRING, embedding ARRAY<FLOAT>);",
            credentials,
            cloud_provider,
            region,
        )
        _create_statement(
            insert_statement,
            f"INSERT INTO {output_table} "
            "SELECT source.document_id, source.chunk, prediction.embedding "
            f"FROM {input_table} AS source, "
            "LATERAL TABLE(ML_PREDICT('llm_embedding_model', source.chunk)) "
            "AS prediction;",
            credentials,
            cloud_provider,
            region,
        )
        _produce_documents(normalized, credentials, input_table)
        embedded = _consume_embeddings(
            expected_ids, credentials, output_table, timeout_seconds
        )
    finally:
        _stop_delete_statement(insert_statement, credentials, cloud_provider, region)
        for table in (output_table, input_table):
            try:
                _create_statement(
                    f"lab3-event-drop-{table.removeprefix('lab3_event_')}-{suffix}",
                    f"DROP TABLE IF EXISTS {table};",
                    credentials,
                    cloud_provider,
                    region,
                )
            except (RuntimeError, FileNotFoundError, subprocess.TimeoutExpired) as exc:
                LOGGER.warning(
                    "Could not drop temporary Flink table %s: %s", table, exc
                )

    if any(
        len(document.get("embedding") or []) != EMBEDDING_DIMENSIONS
        for document in embedded
    ):
        raise RuntimeError(
            f"Flink returned an embedding that was not "
            f"{EMBEDDING_DIMENSIONS} dimensions"
        )
    _upsert_documents(embedded, mongodb_credentials)
    LOGGER.info(
        "Upserted %s embedded event documents into %s.%s using Atlas index %r",
        len(embedded),
        mongodb_credentials["database"],
        mongodb_credentials["collection"],
        VECTOR_INDEX,
    )
