#!/usr/bin/env python3
"""Create MongoDB document embeddings using Confluent Cloud for Apache Flink.

This script sends raw document chunks to a temporary Confluent Kafka/Flink table,
uses the deployed Flink model `llm_embedding_model` to create embeddings, then
writes `{document_id, chunk, embedding}` records into the Lab 2 MongoDB Atlas
external table `documents_vectordb_lab2`.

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
import re
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any
from urllib.parse import quote_plus

from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from dotenv import dotenv_values
from pymongo import MongoClient
from pymongo.operations import SearchIndexModel

from scripts.common.terraform import extract_kafka_credentials, get_project_root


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
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"Command failed: {_redact_command(command)}\nSTDOUT:\n{result.stdout}\nSTDERR:\n{result.stderr}"
        )
    return result.stdout


def _statement_args(credentials: dict[str, str], table_database: str) -> list[str]:
    return [
        "--environment",
        credentials["environment_id"],
        "--compute-pool",
        credentials["compute_pool_id"],
        "--service-account",
        credentials["service_account_id"],
        "--cloud",
        "azure",
        "--region",
        "eastus2",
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
    wait: bool = True,
) -> None:
    command = ["confluent", "flink", "statement", "create", name]
    command.extend(_statement_args(credentials, table_database))
    if wait:
        command.append("--wait")
    command.extend(["--sql", sql])
    _run(command, timeout=180)


def _stop_delete_statement(name: str, credentials: dict[str, str]) -> None:
    common = [
        "--environment",
        credentials["environment_id"],
        "--cloud",
        "azure",
        "--region",
        "eastus2",
    ]
    subprocess.run(
        ["confluent", "flink", "statement", "stop", name, *common],
        capture_output=True,
        text=True,
        timeout=60,
    )
    subprocess.run(
        ["confluent", "flink", "statement", "delete", name, *common, "--force"],
        capture_output=True,
        text=True,
        timeout=60,
    )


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
    if overlap >= chunk_size:
        raise ValueError("--chunk-overlap must be smaller than --chunk-size")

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
    schema_file = tempfile.NamedTemporaryFile(
        mode="w", suffix=".avsc", delete=False, prefix="raw_documents_schema_"
    )
    json.dump(_input_schema(table_name), schema_file)
    schema_file.close()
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
    expected_ids: set[str], credentials: dict[str, str], topic: str, timeout_seconds: int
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
            "group.id": f"raw-doc-embedding-loader-{int(time.time())}",
            "auto.offset.reset": "earliest",
        }
    )

    try:
        metadata = consumer.list_topics(topic, timeout=20)
        partitions = [
            TopicPartition(topic, partition_id, 0)
            for partition_id in sorted(metadata.topics[topic].partitions)
        ]
        consumer.assign(partitions)

        found: dict[str, dict[str, Any]] = {}
        deadline = time.time() + timeout_seconds
        while time.time() < deadline and expected_ids - found.keys():
            message = consumer.poll(1.0)
            if message is None or message.error():
                continue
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


def _mongodb_collection(root: Path, database: str, collection: str):
    creds = dotenv_values(root / "credentials.env")
    connection_string = creds.get("TF_VAR_mongodb_connection_string", "").strip()
    username = creds.get("TF_VAR_mongodb_username", "").strip()
    password = creds.get("TF_VAR_mongodb_password", "").strip()
    if not (connection_string and username and password):
        raise ValueError(
            "credentials.env must contain TF_VAR_mongodb_connection_string, "
            "TF_VAR_mongodb_username, and TF_VAR_mongodb_password"
        )

    encoded_user = quote_plus(username)
    encoded_password = quote_plus(password)
    uri = connection_string.replace(
        "mongodb+srv://", f"mongodb+srv://{encoded_user}:{encoded_password}@"
    )
    client = MongoClient(uri, serverSelectionTimeoutMS=8000)
    return client, client[database][collection]


def _ensure_vector_index(collection, index_name: str, dimensions: int) -> None:
    existing = [index.get("name") for index in collection.list_search_indexes()]
    if index_name in existing:
        return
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
    parser.add_argument("--cloud", choices=["azure", "aws"], default="azure")
    parser.add_argument("--database", default="vector_search")
    parser.add_argument("--collection", default="documents")
    parser.add_argument("--index-name", default="vector_index")
    parser.add_argument("--target-table", default="documents_vectordb_lab2")
    parser.add_argument(
        "--write-mode",
        choices=["flink-external-table", "python-mongodb"],
        default="flink-external-table",
        help="Write embeddings through the Flink external table or directly with pymongo.",
    )
    parser.add_argument("--chunk-size", type=int, default=3000)
    parser.add_argument("--chunk-overlap", type=int, default=300)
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

    root = get_project_root()
    credentials = extract_kafka_credentials(args.cloud, root)
    text = _load_text(args)
    chunks = _chunk_text(text, args.chunk_size, args.chunk_overlap)
    if not chunks:
        print("No text content to embed.", file=sys.stderr)
        return 1

    suffix = re.sub(r"[^a-z0-9_]", "_", f"{args.document_id}_{int(time.time())}".lower())
    statement_suffix = suffix.replace("_", "-")
    input_table = f"raw_documents_{suffix}"
    insert_statement = _statement_name("embed-raw-documents", statement_suffix)
    table_database = credentials["cluster_name"]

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

    print(f"Creating {len(chunk_records)} embedding(s) with Confluent Flink...")
    try:
        _create_statement(
            _statement_name("create", input_table.replace("_", "-")),
            f"CREATE TABLE {input_table} (document_id STRING, chunk STRING);",
            credentials,
            table_database,
        )
        if args.write_mode == "python-mongodb":
            output_table = f"raw_documents_embed_{suffix}"
            _create_statement(
                _statement_name("create", output_table.replace("_", "-")),
                f"CREATE TABLE {output_table} (document_id STRING, chunk STRING, embedding ARRAY<FLOAT>);",
                credentials,
                table_database,
            )
        else:
            output_table = args.target_table

        _create_statement(
            insert_statement,
            f"INSERT INTO {output_table} "
            f"SELECT document_id, chunk, embedding FROM {input_table}, "
            "LATERAL TABLE(ML_PREDICT('llm_embedding_model', chunk));",
            credentials,
            table_database,
            wait=True,
        )

        _produce_chunks(chunk_records, credentials, input_table)

        if args.write_mode == "python-mongodb":
            embedded = _consume_embeddings(
                {record["document_id"] for record in chunk_records},
                credentials,
                output_table,
                args.timeout_seconds,
            )

            client, collection = _mongodb_collection(root, args.database, args.collection)
            try:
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
                dimensions = len(embedded[0]["embedding"])
                _ensure_vector_index(collection, args.index_name, dimensions)
            finally:
                client.close()

            print(
                f"Stored {len(embedded)} embedded chunk(s) in "
                f"{args.database}.{args.collection} and ensured index {args.index_name}."
            )
            return 0

        print(
            f"Submitted {len(chunk_records)} embedded chunk(s) to Flink external table "
            f"{args.target_table}."
        )
        return 0
    finally:
        if not args.keep_flink_artifacts:
            _stop_delete_statement(insert_statement, credentials)
            try:
                if args.write_mode == "python-mongodb":
                    _create_statement(
                        _statement_name("drop", output_table.replace("_", "-")),
                        f"DROP TABLE IF EXISTS {output_table};",
                        credentials,
                        table_database,
                    )
                _create_statement(
                    _statement_name("drop", input_table.replace("_", "-")),
                    f"DROP TABLE IF EXISTS {input_table};",
                    credentials,
                    table_database,
                )
            except Exception as exc:
                print(f"Warning: failed to clean up temporary Flink tables: {exc}")


if __name__ == "__main__":
    raise SystemExit(main())