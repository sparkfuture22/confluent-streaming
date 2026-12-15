from pathlib import Path
from unittest.mock import Mock

import pytest

import scripts.lab3_ingest_event_docs as ingestion
import scripts.publish_docs as publisher_cli

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DOCUMENT = {
    "document_id": "synthetic-event-01",
    "document_text": "A fictional event causes a short demand surge.",
}
FLINK_CREDENTIALS = {
    "environment_id": "env-test",
    "compute_pool_id": "pool-test",
    "service_account_id": "sa-test",
    "cluster_id": "lkc-test",
    "environment_name": "test-environment",
    "cluster_name": "test-cluster",
    "bootstrap_servers": "SASL_SSL://broker.example:9092",
    "kafka_api_key": "kafka-key",
    "kafka_api_secret": "kafka-secret",
    "schema_registry_url": "https://schema.example",
    "schema_registry_api_key": "schema-key",
    "schema_registry_api_secret": "schema-secret",
}
MONGODB_CREDENTIALS = {
    "connection_string": "mongodb+srv://cluster.example/",
    "username": "mongo-user",
    "password": "mongo-password",
    "database": "vector_search",
    "collection": "documents_lab3",
}


def test_event_document_avro_record_contains_id_and_chunk():
    schema = ingestion._avro_schema("lab3_event_input")
    encoded = ingestion._avro_value(
        {"document_id": "event-01", "chunk": "event description"}
    )

    assert [field["name"] for field in schema["fields"]] == [
        "document_id",
        "chunk",
    ]
    assert encoded == {
        "document_id": {"string": "event-01"},
        "chunk": {"string": "event description"},
    }


def test_ingest_embeds_with_flink_model_and_upserts_vectors(monkeypatch):
    created_statements = []
    produced = {}
    written = {}
    embedding = [0.25] * ingestion.EMBEDDING_DIMENSIONS
    monkeypatch.setattr(
        ingestion,
        "run_terraform_output",
        lambda _: {"cloud_region": "eastus2"},
    )
    monkeypatch.setattr(
        ingestion,
        "_create_statement",
        lambda name, sql, *_args: created_statements.append((name, sql)),
    )
    monkeypatch.setattr(
        ingestion,
        "_stop_delete_statement",
        lambda *_args: None,
    )
    monkeypatch.setattr(
        ingestion,
        "_produce_documents",
        lambda documents, _credentials, topic: produced.update(
            documents=documents, topic=topic
        ),
    )
    monkeypatch.setattr(
        ingestion,
        "_consume_embeddings",
        lambda ids, *_args: [
            {
                "document_id": document_id,
                "chunk": DOCUMENT["document_text"],
                "embedding": embedding,
            }
            for document_id in sorted(ids)
        ],
    )
    monkeypatch.setattr(
        ingestion,
        "_upsert_documents",
        lambda documents, credentials: written.update(
            documents=documents, credentials=credentials
        ),
    )

    ingestion.ingest_event_documents(
        [DOCUMENT],
        FLINK_CREDENTIALS,
        MONGODB_CREDENTIALS,
        PROJECT_ROOT,
        "azure",
    )

    insert_sql = next(sql for _, sql in created_statements if sql.startswith("INSERT"))
    assert "ML_PREDICT('llm_embedding_model', source.chunk)" in insert_sql
    assert produced["documents"] == [
        {
            "document_id": DOCUMENT["document_id"],
            "chunk": DOCUMENT["document_text"],
        }
    ]
    assert produced["topic"].startswith("lab3_event_input_")
    assert written["credentials"] == MONGODB_CREDENTIALS
    assert written["documents"] == [
        {
            "document_id": DOCUMENT["document_id"],
            "chunk": DOCUMENT["document_text"],
            "embedding": embedding,
        }
    ]


@pytest.mark.parametrize(
    "documents, message",
    [
        ([], "No Lab 3 event documents"),
        ([DOCUMENT, DOCUMENT], "unique non-empty IDs"),
        ([{**DOCUMENT, "document_id": None}], "IDs must be non-empty strings"),
        ([{**DOCUMENT, "document_text": None}], "text must not be empty"),
        ([{**DOCUMENT, "document_text": " "}], "must not be empty"),
    ],
)
def test_ingest_rejects_invalid_documents(documents, message):
    with pytest.raises(ValueError, match=message):
        ingestion.ingest_event_documents(
            documents,
            FLINK_CREDENTIALS,
            MONGODB_CREDENTIALS,
            PROJECT_ROOT,
            "azure",
        )


def test_upsert_writes_only_external_table_fields(monkeypatch):
    class FakeCollection:
        def __init__(self):
            self.replacements = []

        def replace_one(self, query, replacement, upsert):
            self.replacements.append((query, replacement, upsert))

    class FakeDatabase:
        def __init__(self):
            self.collection = FakeCollection()

        def __getitem__(self, _name):
            return self.collection

    class FakeMongoClient:
        def __init__(self, connection_string, **kwargs):
            self.connection_string = connection_string
            self.kwargs = kwargs
            self.database = FakeDatabase()
            self.closed = False

        def __getitem__(self, _name):
            return self.database

        def close(self):
            self.closed = True

    clients = []

    def make_client(connection_string, **kwargs):
        client = FakeMongoClient(connection_string, **kwargs)
        clients.append(client)
        return client

    monkeypatch.setattr(ingestion, "MongoClient", make_client)
    vector = {
        "document_id": DOCUMENT["document_id"],
        "chunk": DOCUMENT["document_text"],
        "embedding": [0.1] * ingestion.EMBEDDING_DIMENSIONS,
    }

    ingestion._upsert_documents([vector], MONGODB_CREDENTIALS)

    client = clients[0]
    assert client.connection_string == MONGODB_CREDENTIALS["connection_string"]
    assert client.kwargs["username"] == MONGODB_CREDENTIALS["username"]
    assert client.kwargs["password"] == MONGODB_CREDENTIALS["password"]
    assert client.closed
    assert client.database.collection.replacements == [
        (
            {"document_id": DOCUMENT["document_id"]},
            vector,
            True,
        )
    ]


def test_ingest_rejects_embedding_with_wrong_dimensions(monkeypatch):
    monkeypatch.setattr(
        ingestion,
        "run_terraform_output",
        lambda _: {"cloud_region": "eastus2"},
    )
    monkeypatch.setattr(ingestion, "_create_statement", lambda *_args: None)
    monkeypatch.setattr(ingestion, "_stop_delete_statement", lambda *_args: None)
    monkeypatch.setattr(ingestion, "_produce_documents", lambda *_args: None)
    monkeypatch.setattr(
        ingestion,
        "_consume_embeddings",
        lambda ids, *_args: [
            {"document_id": document_id, "chunk": "text", "embedding": [0.1]}
            for document_id in ids
        ],
    )
    monkeypatch.setattr(
        ingestion,
        "_upsert_documents",
        lambda *_args: pytest.fail("invalid vector must not be persisted"),
    )

    with pytest.raises(RuntimeError, match="1536 dimensions"):
        ingestion.ingest_event_documents(
            [DOCUMENT],
            FLINK_CREDENTIALS,
            MONGODB_CREDENTIALS,
            PROJECT_ROOT,
            "azure",
        )


def test_publish_docs_lab3_runs_vector_ingestion(monkeypatch, tmp_path):
    class FakePublisher:
        def __init__(self, **_kwargs):
            self.closed = False

        def publish_directory(self, _docs_dir, _topic):
            return {"total": 1, "success": 1, "failed": 0}

        def parse_markdown_file(self, _path):
            return DOCUMENT

        def close(self):
            self.closed = True

    docs_dir = tmp_path / "nola_events_docs"
    docs_dir.mkdir()
    (docs_dir / "event.md").write_text("event", encoding="utf-8")
    mongodb_credentials = dict(MONGODB_CREDENTIALS)
    kafka_credentials = {
        "bootstrap_servers": "broker",
        "kafka_api_key": "key",
        "kafka_api_secret": "secret",
        "schema_registry_url": "schema",
        "schema_registry_api_key": "schema-key",
        "schema_registry_api_secret": "schema-secret",
    }
    ingest = Mock()

    monkeypatch.setattr("sys.argv", ["publish_docs", "--lab3"])
    monkeypatch.setattr(publisher_cli, "ensure_confluent_login", lambda: None)
    monkeypatch.setattr(publisher_cli, "auto_detect_cloud_provider", lambda: "azure")
    monkeypatch.setattr(publisher_cli, "validate_cloud_provider", lambda _: True)
    monkeypatch.setattr(publisher_cli, "get_project_root", lambda: tmp_path)
    monkeypatch.setattr(publisher_cli, "find_docs_directory", lambda *_args: docs_dir)
    monkeypatch.setattr(publisher_cli, "validate_terraform_state", lambda *_args: True)
    monkeypatch.setattr(
        publisher_cli, "extract_kafka_credentials", lambda *_args: kafka_credentials
    )
    monkeypatch.setattr(
        publisher_cli,
        "extract_mongodb_credentials",
        lambda *_args, **_kwargs: mongodb_credentials,
    )
    monkeypatch.setattr(publisher_cli, "ensure_vector_store", lambda **_kwargs: None)
    monkeypatch.setattr(publisher_cli, "prompt_clear_mongodb", lambda *_args: True)
    monkeypatch.setattr(publisher_cli, "FlinkDocsPublisherCLI", FakePublisher)
    monkeypatch.setattr(publisher_cli, "ingest_event_documents", ingest)

    assert publisher_cli.main() == 0
    ingest.assert_called_once_with(
        documents=[DOCUMENT],
        credentials=kafka_credentials,
        mongodb_credentials=mongodb_credentials,
        project_root=tmp_path,
        cloud_provider="azure",
    )
