#!/usr/bin/env python3
"""Create MongoDB document embeddings using Confluent Cloud for Apache Flink.

This script sends raw document chunks to a temporary Confluent Kafka/Flink table,
uses the deployed Flink model `llm_embedding_model` to create embeddings, then
writes `{document_id, chunk, embedding}` records into MongoDB Atlas.

Example:
    uv run python create_mongodb_embedding.py \
      --text "Apache Flink supports stateful stream processing." \
      --document-id flink-note-1

    uv run python create_mongodb_embedding.py \
      --input ./my-document.md \
      --document-id my-document
"""

from __future__ import annotations

import argparse
import json
import logging
import re
import subprocess
import sys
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
from pymongo.errors import CollectionInvalid
from pymongo.operations import SearchIndexModel

from scripts.common.clear_mongodb import extract_mongodb_credentials
from scripts.common.terraform import (
    extract_kafka_credentials,
    get_project_root,
    run_terraform_output,
)

LOGGER = logging.getLogger(__name__)


def _input_schema(table_name: str) -> dict[str, Any]:
    return {
        "type": "record",
        "name": f"{table_name}_value",
        "namespace": "org.apache.flink.avro.generated.record",
        "fields": [
            {"name": "document_id", "type": ["null", "string"], "default": None},
            {"name": "chunk", "type": ["null", "string"], "default": None},
        ],
    }


def _redact_command(command: list[str]) -> str:
    redacted: list[str] = []
    redact_next = False
    secret_flags = {
        "--api-secret",
        "--schema-registry-api-secret",
        "--password",
    }
    for part in command:
        if redact_next:
            redacted.append("<redacted>")
            redact_next = False
            continue
        redacted.append(part)
        if part in secret_flags:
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
    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed: {_redact_command(command)}\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result.stdout


def _statement_args(
    credentials: dict[str, str],
    table_database: str,
    cloud_provider: str,
    region: str,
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
        f"sql.current-catalog={credentials['environment_name']},sql.current-database={table_database}",
    ]


def _create_statement(
    name: str,
    sql: str,
    credentials: dict[str, str],
    table_database: str,
    cloud_provider: str,
    region: str,
    wait: bool = True,
) -> None:
    command = ["confluent", "flink", "statement", "create", name]
    command.extend(_statement_args(credentials, table_database, cloud_provider, region))
    if wait:
        command.append("--wait")
    command.extend(["--sql", sql])
    _run(command, timeout=180)


def _stop_delete_statement(
    name: str,
    credentials: dict[str, str],
    cloud_provider: str,
    region: str,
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


def _load_text(args: argparse.Namespace) -> str:
    if args.text:
        return args.text
    if args.input:
        return args.input.read_text(encoding="utf-8")
    raise ValueError("Provide --text or --input")


def _chunk_text(text: str, chunk_size: int, overlap: int) -> list[str]:
    clean = re.sub(r"\s+", " ", text).strip()
    if not clean:
        return []
    if chunk_size < 1:
        raise ValueError("--chunk-size must be at least 1")
    if overlap < 0 or overlap >= chunk_size:
        raise ValueError(
            "--chunk-overlap must be non-negative and smaller than --chunk-size"
        )

    chunks: list[str] = []
    start = 0
    while start < len(clean):
        end = min(len(clean), start + chunk_size)
        chunks.append(clean[start:end])
        if end == len(clean):
            break
        start = end - overlap
    return chunks


def _write_schema_file(table_name: str) -> Path:
    with tempfile.NamedTemporaryFile(
        mode="w", suffix=".avsc", delete=False, prefix="raw_documents_schema_"
    ) as schema_file:
        json.dump(_input_schema(table_name), schema_file)
        return Path(schema_file.name)


def _produce_chunks(
    chunks: list[dict[str, str]], credentials: dict[str, str], topic: str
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
            f"{chunk['kafka_key']}\t"
            + json.dumps(
                {
                    "document_id": {"string": chunk["document_id"]},
                    "chunk": {"string": chunk["chunk"]},
                }
            )
            + "\n"
            for chunk in chunks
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
            "basic.auth.user.info": f"{credentials['schema_registry_api_key']}:{credentials['schema_registry_api_secret']}",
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
            "group.id": f"raw-doc-embedding-loader-{uuid.uuid4().hex}",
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
            value = deserializer(
                message.value(), SerializationContext(topic, MessageField.VALUE)
            )
            if not value:
                continue
            document_id = value.get("document_id")
            if document_id in expected_ids:
                found[document_id] = value

        missing = expected_ids - found.keys()
        if missing:
            raise TimeoutError(
                f"Timed out waiting for {len(missing)} embedded chunks: {sorted(missing)[:5]}"
            )
        return [found[document_id] for document_id in sorted(expected_ids)]
    finally:
        consumer.close()


def _mongodb_collection(credentials: dict[str, str], database: str, collection: str):
    client = MongoClient(
        credentials["connection_string"],
        username=credentials["username"],
        password=credentials["password"],
        serverSelectionTimeoutMS=8000,
    )
    client.admin.command("ping")
    return client, client[database][collection]


def _load_deployment(
    root: Path, requested_cloud: str | None
) -> tuple[dict[str, str], dict[str, str], str, str]:
    outputs = run_terraform_output(root / "terraform" / "core" / "terraform.tfstate")
    cloud_provider = outputs.get("cloud_provider")
    region = outputs.get("cloud_region")
    if cloud_provider not in {"aws", "azure"}:
        raise ValueError(
            "Terraform core state must contain cloud_provider set to 'aws' or 'azure'"
        )
    if not isinstance(region, str) or not region:
        raise ValueError("Terraform core state does not contain cloud_region")
    if requested_cloud and requested_cloud != cloud_provider:
        raise ValueError(
            f"Requested cloud {requested_cloud!r} does not match the deployed "
            f"cloud {cloud_provider!r}"
        )

    kafka_credentials = extract_kafka_credentials(cloud_provider, root)
    mongodb_credentials = extract_mongodb_credentials(cloud_provider, root, lab=2)
    return kafka_credentials, mongodb_credentials, cloud_provider, region


def _ensure_collection_exists(collection) -> None:
    try:
        collection.database.create_collection(collection.name)
    except CollectionInvalid:
        if collection.name not in collection.database.list_collection_names():
            raise


def _ensure_vector_index(
    collection, index_name: str, dimensions: int, timeout_seconds: int = 300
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
        model = SearchIndexModel(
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
        collection.create_search_index(model)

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


def _statement_name(prefix: str, suffix: str) -> str:
    safe_suffix = re.sub(r"[^a-z0-9-]", "-", suffix.lower()).strip("-")
    return f"{prefix}-{safe_suffix}"[:100].strip("-")


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Generate embeddings with Confluent Flink and store them in MongoDB Atlas."
    )
    parser.add_argument("--input", type=Path, help="Raw text/markdown file to embed")
    parser.add_argument("--text", help="Raw text to embed")
    parser.add_argument("--document-id", required=True, help="Base document ID")
    parser.add_argument(
        "--cloud",
        choices=["azure", "aws"],
        help="Validate against the deployed cloud (auto-detected by default).",
    )
    parser.add_argument("--database")
    parser.add_argument("--collection")
    parser.add_argument("--index-name", default="vector_index")
    parser.add_argument("--chunk-size", type=int, default=3000)
    parser.add_argument("--chunk-overlap", type=int, default=300)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and preview chunks without contacting Confluent or MongoDB.",
    )
    parser.add_argument(
        "--kafka-key-mode",
        choices=["document-id", "document-chunk-id"],
        default="document-id",
        help="Kafka record key strategy: base document ID or per-chunk document ID.",
    )
    parser.add_argument("--timeout-seconds", type=int, default=300)
    parser.add_argument(
        "--keep-flink-artifacts",
        action="store_true",
        help="Leave temporary Flink statements/tables in place for debugging.",
    )
    args = parser.parse_args()
    if args.chunk_size < 1:
        parser.error("--chunk-size must be at least 1")
    if args.chunk_overlap < 0 or args.chunk_overlap >= args.chunk_size:
        parser.error(
            "--chunk-overlap must be non-negative and smaller than --chunk-size"
        )
    if args.timeout_seconds < 1:
        parser.error("--timeout-seconds must be at least 1")

    root = get_project_root()
    text = _load_text(args)
    chunks = _chunk_text(text, args.chunk_size, args.chunk_overlap)
    if not chunks:
        print("No text content to embed.", file=sys.stderr)
        return 1

    chunk_records = [
        {
            "kafka_key": args.document_id
            if args.kafka_key_mode == "document-id"
            else f"{args.document_id}#chunk-{index:04d}",
            "document_id": f"{args.document_id}#chunk-{index:04d}",
            "chunk": chunk,
        }
        for index, chunk in enumerate(chunks, start=1)
    ]
    if args.dry_run:
        database = args.database or "vector_search"
        collection = args.collection or "documents_lab2"
        print(
            f"Dry run: validated {len(chunk_records)} chunk(s) for "
            f"{database}.{collection} with index {args.index_name}."
        )
        for record in chunk_records:
            print(f"  {record['document_id']}: {len(record['chunk'])} characters")
        print("No Confluent or MongoDB requests were made.")
        return 0

    credentials, mongodb_credentials, cloud_provider, region = _load_deployment(
        root, args.cloud
    )
    database = args.database or mongodb_credentials["database"]
    collection_name = args.collection or mongodb_credentials["collection"]
    suffix = uuid.uuid4().hex
    statement_suffix = suffix.replace("_", "-")
    input_table = f"raw_documents_{suffix}"
    output_table = f"raw_documents_embed_{suffix}"
    insert_statement = _statement_name("embed-raw-documents", statement_suffix)
    table_database = credentials["cluster_name"]

    print(f"Creating {len(chunk_records)} embedding(s) with Confluent Flink...")
    try:
        _create_statement(
            _statement_name("create", input_table.replace("_", "-")),
            f"CREATE TABLE {input_table} (document_id STRING, chunk STRING);",
            credentials,
            table_database,
            cloud_provider,
            region,
        )
        _create_statement(
            _statement_name("create", output_table.replace("_", "-")),
            f"CREATE TABLE {output_table} (document_id STRING, chunk STRING, embedding ARRAY<FLOAT>);",
            credentials,
            table_database,
            cloud_provider,
            region,
        )

        _create_statement(
            insert_statement,
            f"INSERT INTO {output_table} "
            f"SELECT document_id, chunk, embedding FROM {input_table}, "
            "LATERAL TABLE(ML_PREDICT('llm_embedding_model', chunk));",
            credentials,
            table_database,
            cloud_provider,
            region,
            wait=True,
        )

        _produce_chunks(chunk_records, credentials, input_table)
        embedded = _consume_embeddings(
            {record["document_id"] for record in chunk_records},
            credentials,
            output_table,
            args.timeout_seconds,
        )

        client, collection = _mongodb_collection(
            mongodb_credentials, database, collection_name
        )
        try:
            dimensions = len(embedded[0].get("embedding") or [])
            if not dimensions:
                raise RuntimeError("Flink returned an empty embedding")
            if any(
                len(record.get("embedding") or []) != dimensions for record in embedded
            ):
                raise RuntimeError(
                    "Flink returned embeddings with inconsistent dimensions"
                )
            _ensure_collection_exists(collection)
            _ensure_vector_index(
                collection, args.index_name, dimensions, args.timeout_seconds
            )
            for record in embedded:
                collection.replace_one(
                    {"document_id": record["document_id"]},
                    {
                        "document_id": record["document_id"],
                        "chunk": record["chunk"],
                        "embedding": record["embedding"],
                    },
                    upsert=True,
                )
        finally:
            client.close()

        print(
            f"Stored {len(embedded)} embedded chunk(s) in "
            f"{database}.{collection_name} and ensured index {args.index_name}."
        )
        return 0
    finally:
        if not args.keep_flink_artifacts:
            _stop_delete_statement(
                insert_statement, credentials, cloud_provider, region
            )
            try:
                _create_statement(
                    _statement_name("drop", output_table.replace("_", "-")),
                    f"DROP TABLE IF EXISTS {output_table};",
                    credentials,
                    table_database,
                    cloud_provider,
                    region,
                )
                _create_statement(
                    _statement_name("drop", input_table.replace("_", "-")),
                    f"DROP TABLE IF EXISTS {input_table};",
                    credentials,
                    table_database,
                    cloud_provider,
                    region,
                )
            except (RuntimeError, FileNotFoundError, subprocess.TimeoutExpired) as exc:
                print(f"Warning: failed to clean up temporary Flink tables: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())
