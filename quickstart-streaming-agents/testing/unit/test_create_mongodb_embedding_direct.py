import sys

import pytest
from pymongo.errors import CollectionInvalid

import create_mongodb_embedding_direct as embedding_script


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
            "create_mongodb_embedding_direct.py",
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
    monkeypatch.setattr(embedding_script, "_project_root", lambda: None)

    def fail_if_credentials_are_loaded(*_args, **_kwargs):
        pytest.fail("dry run must not load Azure OpenAI credentials")

    monkeypatch.setattr(
        embedding_script, "_load_credentials", fail_if_credentials_are_loaded
    )

    assert embedding_script.main() == 0
    output = capsys.readouterr().out
    assert "validated 3 chunk(s)" in output
    assert "vector_search.documents_lab2" in output
    assert "dry-run-doc#chunk-0003" in output
    assert "No Azure OpenAI or MongoDB requests were made." in output
