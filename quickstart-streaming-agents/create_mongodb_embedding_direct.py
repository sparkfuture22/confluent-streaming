#!/usr/bin/env python3
"""Create MongoDB document embeddings directly with Azure OpenAI.

This script chunks raw text, calls the Azure OpenAI embeddings endpoint directly,
then writes `{document_id, chunk, embedding}` records into MongoDB Atlas. It does
not use Confluent, Kafka, Flink, or Terraform state.

Example:
    uv run python create_mongodb_embedding_direct.py \
      --text "Apache Flink supports stateful stream processing." \
      --document-id flink-note-1

    uv run python create_mongodb_embedding_direct.py \
      --input ./my-document.md \
      --document-id my-document
"""

from __future__ import annotations

import argparse
import re
import sys
import time
from pathlib import Path
from typing import Any

import requests
from dotenv import dotenv_values
from pymongo import MongoClient
from pymongo.errors import CollectionInvalid
from pymongo.operations import SearchIndexModel

from scripts.common.clear_mongodb import extract_mongodb_credentials

AZURE_OPENAI_API_VERSION = "2024-08-01-preview"
DEFAULT_EMBEDDING_DEPLOYMENT = "text-embedding-3-small"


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


def _project_root() -> Path:
    cwd = Path.cwd().resolve()
    for parent in [cwd] + list(cwd.parents):
        if (parent / "pyproject.toml").exists():
            return parent

    current = Path(__file__).resolve()
    for parent in [current] + list(current.parents):
        if (parent / "pyproject.toml").exists():
            return parent

    raise FileNotFoundError("Could not find project root with pyproject.toml")


def _load_credentials(root: Path) -> dict[str, str]:
    creds = dotenv_values(root / "credentials.env")
    values = {
        "azure_endpoint": creds.get("TF_VAR_azure_openai_endpoint_raw", "").strip(),
        "azure_api_key": creds.get("TF_VAR_azure_openai_api_key", "").strip(),
    }

    missing = [name for name, value in values.items() if not value]
    if missing:
        raise ValueError(
            "credentials.env is missing required values: " + ", ".join(missing)
        )

    mongodb_credentials = extract_mongodb_credentials("azure", root, lab=2)
    return values | mongodb_credentials


def _azure_embeddings_url(endpoint: str, deployment: str, api_version: str) -> str:
    endpoint = endpoint.rstrip("/")
    return (
        f"{endpoint}/openai/deployments/{deployment}/embeddings"
        f"?api-version={api_version}"
    )


def _create_embeddings(
    chunks: list[str],
    endpoint: str,
    api_key: str,
    deployment: str,
    api_version: str,
    batch_size: int,
    max_retries: int,
) -> list[list[float]]:
    url = _azure_embeddings_url(endpoint, deployment, api_version)
    headers = {"api-key": api_key, "Content-Type": "application/json"}
    embeddings: list[list[float]] = []

    for start in range(0, len(chunks), batch_size):
        batch = chunks[start : start + batch_size]
        payload = {"input": batch}

        for attempt in range(max_retries):
            response = requests.post(url, json=payload, headers=headers, timeout=60)
            if response.status_code == 200:
                data = response.json()["data"]
                ordered = sorted(data, key=lambda item: item["index"])
                embeddings.extend(item["embedding"] for item in ordered)
                break

            if (
                response.status_code in (429, 500, 502, 503, 504)
                and attempt < max_retries - 1
            ):
                time.sleep(2**attempt)
                continue

            raise RuntimeError(
                f"Azure OpenAI embeddings request failed "
                f"(HTTP {response.status_code}): {response.text}"
            )

    return embeddings


def _mongodb_collection(credentials: dict[str, str], database: str, collection: str):
    client = MongoClient(
        credentials["connection_string"],
        username=credentials["username"],
        password=credentials["password"],
        serverSelectionTimeoutMS=8000,
    )
    client.admin.command("ping")
    return client, client[database][collection]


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


def _documents(
    document_id: str, chunks: list[str], embeddings: list[list[float]]
) -> list[dict[str, Any]]:
    return [
        {
            "document_id": f"{document_id}#chunk-{index:04d}",
            "chunk": chunk,
            "embedding": embedding,
        }
        for index, (chunk, embedding) in enumerate(zip(chunks, embeddings), start=1)
    ]


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Generate embeddings directly with Azure OpenAI and store them in MongoDB Atlas."
    )
    parser.add_argument("--input", type=Path, help="Raw text/markdown file to embed")
    parser.add_argument("--text", help="Raw text to embed")
    parser.add_argument("--document-id", required=True, help="Base document ID")
    parser.add_argument("--database")
    parser.add_argument("--collection")
    parser.add_argument("--index-name", default="vector_index")
    parser.add_argument("--deployment", default=DEFAULT_EMBEDDING_DEPLOYMENT)
    parser.add_argument("--api-version", default=AZURE_OPENAI_API_VERSION)
    parser.add_argument("--batch-size", type=int, default=16)
    parser.add_argument("--chunk-size", type=int, default=3000)
    parser.add_argument("--chunk-overlap", type=int, default=300)
    parser.add_argument("--max-retries", type=int, default=4)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate and preview chunks without contacting Azure OpenAI or MongoDB.",
    )
    args = parser.parse_args()

    if args.batch_size < 1:
        parser.error("--batch-size must be at least 1")
    if args.max_retries < 1:
        parser.error("--max-retries must be at least 1")
    if args.chunk_size < 1:
        parser.error("--chunk-size must be at least 1")
    if args.chunk_overlap < 0 or args.chunk_overlap >= args.chunk_size:
        parser.error(
            "--chunk-overlap must be non-negative and smaller than --chunk-size"
        )

    root = _project_root()
    chunks = _chunk_text(_load_text(args), args.chunk_size, args.chunk_overlap)
    if not chunks:
        print("No text content to embed.", file=sys.stderr)
        return 1

    if args.dry_run:
        database = args.database or "vector_search"
        collection_name = args.collection or "documents_lab2"
        print(
            f"Dry run: validated {len(chunks)} chunk(s) for "
            f"{database}.{collection_name} with index {args.index_name}."
        )
        for index, chunk in enumerate(chunks, start=1):
            print(f"  {args.document_id}#chunk-{index:04d}: {len(chunk)} characters")
        print("No Azure OpenAI or MongoDB requests were made.")
        return 0

    credentials = _load_credentials(root)
    database = args.database or credentials["database"]
    collection_name = args.collection or credentials["collection"]
    print(f"Creating {len(chunks)} embedding(s) directly with Azure OpenAI...")
    embeddings = _create_embeddings(
        chunks,
        credentials["azure_endpoint"],
        credentials["azure_api_key"],
        args.deployment,
        args.api_version,
        args.batch_size,
        args.max_retries,
    )
    if len(embeddings) != len(chunks):
        raise RuntimeError(
            f"Expected {len(chunks)} embeddings but received {len(embeddings)}"
        )

    docs = _documents(args.document_id, chunks, embeddings)
    client, collection = _mongodb_collection(credentials, database, collection_name)
    try:
        _ensure_collection_exists(collection)
        _ensure_vector_index(collection, args.index_name, len(embeddings[0]))
        for doc in docs:
            collection.replace_one(
                {"document_id": doc["document_id"]}, doc, upsert=True
            )
    finally:
        client.close()

    print(
        f"Stored {len(docs)} embedded chunk(s) in "
        f"{database}.{collection_name} and ensured index {args.index_name}."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
