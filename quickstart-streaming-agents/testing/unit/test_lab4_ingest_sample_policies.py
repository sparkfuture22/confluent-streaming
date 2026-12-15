import json
from pathlib import Path

import pytest
from pymongo.errors import CollectionInvalid

import scripts.lab4_ingest_sample_policies as ingestion
from scripts.lab4_ingest_sample_policies import (
    DEFAULT_SAMPLE_PATH,
    DOCUMENT_FIELDS,
    _avro_schema,
    _avro_value,
    _flink_statement_args,
    _read_documents,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

FLINK_CREDENTIALS = {
    "environment_id": "env-test",
    "compute_pool_id": "pool-test",
    "service_account_id": "sa-test",
    "cluster_id": "lkc-test",
    "environment_name": "test-environment",
    "cluster_name": "test-cluster",
}


def test_flink_arguments_use_aws_cloud_and_deployed_region():
    args = _flink_statement_args(FLINK_CREDENTIALS, "aws", "us-east-1")

    assert args[args.index("--cloud") + 1] == "aws"
    assert args[args.index("--region") + 1] == "us-east-1"


def test_flink_arguments_use_azure_cloud_and_deployed_region():
    args = _flink_statement_args(FLINK_CREDENTIALS, "azure", "eastus2")

    assert args[args.index("--cloud") + 1] == "azure"
    assert args[args.index("--region") + 1] == "eastus2"


def test_bundled_sample_records_match_lab4_schema():
    documents = _read_documents(PROJECT_ROOT / DEFAULT_SAMPLE_PATH)

    assert len(documents) == 30
    assert [document["document_id"] for document in documents] == [
        *(f"lab4-sample-fema-iappg#chunk-{index:04d}" for index in range(1, 31)),
    ]
    for document in documents:
        assert set(document) == set(DOCUMENT_FIELDS)
        assert document["char_count"] == len(document["chunk"])
        assert "DEMO SAMPLE ONLY — NOT OFFICIAL FEMA POLICY" not in document["chunk"]
        assert document["title"].startswith("Lab 4 exercise:")

    all_keywords = {
        keyword for document in documents for keyword in document["policy_keywords"]
    }
    assert {
        "claim_amount",
        "damage_assessed",
        "insurance_amount",
        "is_primary_residence",
        "assessment_source",
        "previous_claims_count",
        "shared_account",
        "shared_phone",
        "claim_narrative",
        "human review",
        "timezone",
        "duplicate ingestion",
        "policy citation",
        "JSON",
    } <= all_keywords


def test_sample_documents_encode_for_nullable_avro_fields():
    document = _read_documents(PROJECT_ROOT / DEFAULT_SAMPLE_PATH)[0]
    encoded = _avro_value(document)
    schema = _avro_schema("sample_policy")
    fields = {field["name"]: field["type"] for field in schema["fields"]}

    assert encoded["document_id"] == {"string": document["document_id"]}
    assert encoded["char_count"] == {"int": document["char_count"]}
    assert encoded["fraud_categories"] == {"array": [{"string": "residency"}]}
    assert fields["fraud_categories"][1]["type"] == "array"
    assert set(fields) == set(DOCUMENT_FIELDS)


def test_read_documents_assigns_distinct_chunk_ids_for_same_source_document(tmp_path):
    record = {
        "document_id": "source-policy",
        "chunk": "sample policy chunk",
        "pages": "sample",
        "section_reference": "SAMPLE",
        "title": "Sample",
        "fraud_categories": [],
        "policy_keywords": [],
    }
    second_record = {**record, "chunk": "another sample policy chunk"}
    path = tmp_path / "multiple-chunks.jsonl"
    path.write_text(
        f"{json.dumps(record)}\n{json.dumps(second_record)}\n",
        encoding="utf-8",
    )

    first_run = _read_documents(path)
    second_run = _read_documents(path)

    assert [document["document_id"] for document in first_run] == [
        "source-policy#chunk-0001",
        "source-policy#chunk-0002",
    ]
    assert [document["document_id"] for document in second_run] == [
        "source-policy#chunk-0001",
        "source-policy#chunk-0002",
    ]


def test_mongodb_collection_uses_atlas_workshop_config_for_either_cloud(
    monkeypatch,
):
    class FakeMongoClient:
        def __init__(self, uri, **_kwargs):
            self.uri = uri
            self.options = _kwargs
            self.accessed_names = []
            self.admin = self

        def command(self, command_name):
            self.command_name = command_name

        def __getitem__(self, name):
            self.accessed_names.append(name)
            return self

    for cloud in ("aws", "azure"):
        monkeypatch.setattr(ingestion, "dotenv_values", lambda _: {})
        monkeypatch.setattr(ingestion, "MongoClient", FakeMongoClient)

        client, collection = ingestion._mongodb_collection(
            PROJECT_ROOT, "database", "collection", cloud
        )

        assert client is collection
        assert client.command_name == "ping"
        assert client.options == {"serverSelectionTimeoutMS": 8000}
        assert client.accessed_names == ["database", "collection"]
        assert "cluster0.rgtlalv.mongodb.net" in client.uri
        assert "workshop-user" in client.uri


def test_mongodb_collection_rejects_partial_custom_credentials(monkeypatch, tmp_path):
    monkeypatch.setattr(
        ingestion,
        "dotenv_values",
        lambda _: {"TF_VAR_mongodb_username": "custom-user"},
    )

    with pytest.raises(ValueError, match="must define"):
        ingestion._mongodb_collection(tmp_path, "database", "collection", "aws")


def test_ensure_collection_exists_creates_new_collection():
    class FakeDatabase:
        def __init__(self):
            self.created = []

        def create_collection(self, name):
            self.created.append(name)

    class FakeCollection:
        name = "documents"
        database = FakeDatabase()

    collection = FakeCollection()
    ingestion._ensure_collection_exists(collection)

    assert collection.database.created == ["documents"]


def test_ensure_collection_exists_accepts_existing_collection():
    class FakeDatabase:
        def create_collection(self, name):
            raise CollectionInvalid(f"{name} already exists")

        def list_collection_names(self):
            return ["documents"]

    class FakeCollection:
        name = "documents"
        database = FakeDatabase()

    ingestion._ensure_collection_exists(FakeCollection())


def test_ensure_collection_exists_reraises_unrelated_collection_error():
    class FakeDatabase:
        def create_collection(self, name):
            raise CollectionInvalid(f"{name}: invalid collection options")

        def list_collection_names(self):
            return []

    class FakeCollection:
        name = "documents"
        database = FakeDatabase()

    with pytest.raises(
        CollectionInvalid, match="documents: invalid collection options"
    ):
        ingestion._ensure_collection_exists(FakeCollection())
