import sys

import pytest
from pymongo.errors import CollectionInvalid

import create_mongodb_embedding as embedding_script


def test_ensure_collection_exists_creates_missing_collection():
    class FakeDatabase:
        def __init__(self):
            self.created = []

        def create_collection(self, name):
            self.created.append(name)

    class FakeCollection:
        name = "documents"
        database = FakeDatabase()

    collection = FakeCollection()
    embedding_script._ensure_collection_exists(collection)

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

    embedding_script._ensure_collection_exists(FakeCollection())


def test_ensure_collection_exists_reraises_unrelated_error():
    class FakeDatabase:
        def create_collection(self, name):
            raise CollectionInvalid(f"{name}: invalid collection options")

        def list_collection_names(self):
            return []

    class FakeCollection:
        name = "documents"
        database = FakeDatabase()

    with pytest.raises(CollectionInvalid, match="invalid collection options"):
        embedding_script._ensure_collection_exists(FakeCollection())


def test_ensure_vector_index_creates_and_waits_for_ready_index(monkeypatch):
    class FakeCollection:
        def __init__(self):
            self.indexes = []
            self.created_index = None

        def list_search_indexes(self):
            return self.indexes

        def create_search_index(self, model):
            self.created_index = model
            self.indexes = [
                {
                    "name": "vector_index",
                    "type": "vectorSearch",
                    "status": "READY",
                    "latestDefinition": {
                        "fields": [
                            {
                                "type": "vector",
                                "path": "embedding",
                                "numDimensions": 1536,
                                "similarity": "cosine",
                            }
                        ]
                    },
                }
            ]

    monkeypatch.setattr(embedding_script.time, "sleep", lambda _: None)
    collection = FakeCollection()

    embedding_script._ensure_vector_index(collection, "vector_index", 1536)

    assert collection.created_index is not None


def test_ensure_vector_index_rejects_wrong_embedding_dimensions():
    class FakeCollection:
        def list_search_indexes(self):
            return [
                {
                    "name": "vector_index",
                    "type": "vectorSearch",
                    "latestDefinition": {
                        "fields": [
                            {
                                "type": "vector",
                                "path": "embedding",
                                "numDimensions": 3072,
                                "similarity": "cosine",
                            }
                        ]
                    },
                }
            ]

    with pytest.raises(ValueError, match="1536 dimensions"):
        embedding_script._ensure_vector_index(FakeCollection(), "vector_index", 1536)


@pytest.mark.parametrize(
    ("cloud_provider", "region"),
    [("aws", "us-east-1"), ("azure", "eastus2")],
)
def test_statement_args_use_deployed_cloud_and_region(cloud_provider, region):
    args = embedding_script._statement_args(
        {
            "environment_id": "env-test",
            "compute_pool_id": "pool-test",
            "service_account_id": "sa-test",
            "cluster_id": "lkc-test",
            "environment_name": "test-environment",
            "cluster_name": "test-cluster",
        },
        "test-cluster",
        cloud_provider,
        region,
    )

    assert args[args.index("--cloud") + 1] == cloud_provider
    assert args[args.index("--region") + 1] == region


def test_load_deployment_uses_terraform_cloud_and_lab2_mongodb_credentials(
    monkeypatch, tmp_path
):
    kafka_credentials = {"cluster_name": "test-cluster"}
    mongodb_credentials = {
        "connection_string": "mongodb+srv://cluster.example/",
        "username": "mongo-user",
        "password": "mongo-password",
        "database": "vector_search",
        "collection": "documents_lab2",
    }
    monkeypatch.setattr(
        embedding_script,
        "run_terraform_output",
        lambda path: {
            "cloud_provider": "aws",
            "cloud_region": "us-east-1",
        },
    )
    monkeypatch.setattr(
        embedding_script,
        "extract_kafka_credentials",
        lambda cloud, root: (
            kafka_credentials
            if cloud == "aws" and root == tmp_path
            else pytest.fail("unexpected Kafka credential lookup")
        ),
    )
    monkeypatch.setattr(
        embedding_script,
        "extract_mongodb_credentials",
        lambda cloud, root, lab: (
            mongodb_credentials
            if cloud == "aws" and root == tmp_path and lab == 2
            else pytest.fail("unexpected MongoDB credential lookup")
        ),
    )

    assert embedding_script._load_deployment(tmp_path, None) == (
        kafka_credentials,
        mongodb_credentials,
        "aws",
        "us-east-1",
    )


def test_load_deployment_rejects_cloud_mismatch(monkeypatch, tmp_path):
    monkeypatch.setattr(
        embedding_script,
        "run_terraform_output",
        lambda _: {"cloud_provider": "aws", "cloud_region": "us-east-1"},
    )
    monkeypatch.setattr(
        embedding_script,
        "extract_kafka_credentials",
        lambda *_args: pytest.fail("must reject mismatch before credential lookup"),
    )

    with pytest.raises(ValueError, match="does not match the deployed cloud"):
        embedding_script._load_deployment(tmp_path, "azure")


@pytest.mark.parametrize(
    ("chunk_size", "overlap"),
    [(0, 0), (-1, 0), (10, -1), (10, 10)],
)
def test_chunk_text_rejects_invalid_sizes(chunk_size, overlap):
    with pytest.raises(ValueError):
        embedding_script._chunk_text("some text", chunk_size, overlap)


def test_main_dry_run_previews_chunks_without_loading_credentials(monkeypatch, capsys):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "create_mongodb_embedding.py",
            "--text",
            "abcdefghijkl",
            "--document-id",
            "dry-run-doc",
            "--chunk-size",
            "5",
            "--chunk-overlap",
            "1",
            "--dry-run",
        ],
    )
    monkeypatch.setattr(embedding_script, "get_project_root", lambda: None)

    def fail_if_credentials_are_loaded(*_args, **_kwargs):
        pytest.fail("dry run must not load Confluent credentials")

    monkeypatch.setattr(
        embedding_script, "extract_kafka_credentials", fail_if_credentials_are_loaded
    )

    assert embedding_script.main() == 0
    output = capsys.readouterr().out
    assert "validated 3 chunk(s)" in output
    assert "vector_search.documents_lab2" in output
    assert "dry-run-doc#chunk-0003" in output
    assert "No Confluent or MongoDB requests were made." in output
