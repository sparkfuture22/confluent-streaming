import pytest
from pymongo.errors import CollectionInvalid

from scripts.common import mongodb_vector_store


class FakeCollection:
    name = "documents_lab3"

    def __init__(self, indexes=None):
        self.indexes = indexes or []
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


class FakeDatabase:
    def __init__(self, collection):
        self.collection = collection
        self.created = []

    def create_collection(self, name):
        if name in self.created:
            raise CollectionInvalid(f"{name} already exists")
        self.created.append(name)

    def list_collection_names(self):
        return self.created

    def __getitem__(self, name):
        assert name == self.collection.name
        return self.collection


class FakeMongoClient:
    def __init__(self, _uri, **kwargs):
        self.kwargs = kwargs
        self.closed = False
        self.admin = self

    def command(self, command):
        assert command == "ping"

    def __getitem__(self, _name):
        return self.database

    def close(self):
        self.closed = True


def _mock_mongo_client(monkeypatch, collection):
    client = FakeMongoClient("mongodb+srv://example.mongodb.net/")
    client.database = FakeDatabase(collection)
    monkeypatch.setattr(
        mongodb_vector_store,
        "MongoClient",
        lambda uri, **kwargs: _client_with_options(client, uri, kwargs),
    )
    monkeypatch.setattr(mongodb_vector_store.time, "sleep", lambda _seconds: None)
    return client


def _client_with_options(client, _uri, kwargs):
    client.kwargs = kwargs
    return client


def test_ensure_vector_store_creates_collection_and_index(monkeypatch):
    collection = FakeCollection()
    client = _mock_mongo_client(monkeypatch, collection)

    mongodb_vector_store.ensure_vector_store(
        "mongodb+srv://example.mongodb.net/",
        "test-user",
        "test-password",
        "vector_search",
        "documents_lab3",
    )

    assert client.database.created == ["documents_lab3"]
    assert collection.created_index is not None
    assert client.kwargs == {
        "username": "test-user",
        "password": "test-password",
        "serverSelectionTimeoutMS": 8000,
    }
    assert client.closed


def test_ensure_vector_store_accepts_existing_ready_index(monkeypatch):
    collection = FakeCollection(
        [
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
    )
    client = _mock_mongo_client(monkeypatch, collection)
    client.database.created.append("documents_lab3")

    mongodb_vector_store.ensure_vector_store(
        "mongodb+srv://example.mongodb.net/",
        "test-user",
        "test-password",
        "vector_search",
        "documents_lab3",
    )

    assert collection.created_index is None
    assert client.closed


def test_ensure_vector_store_rejects_existing_index_with_wrong_dimensions(
    monkeypatch,
):
    collection = FakeCollection(
        [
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
    )
    client = _mock_mongo_client(monkeypatch, collection)
    client.database.created.append("documents_lab3")

    with pytest.raises(ValueError, match="1536 dimensions"):
        mongodb_vector_store.ensure_vector_store(
            "mongodb+srv://example.mongodb.net/",
            "test-user",
            "test-password",
            "vector_search",
            "documents_lab3",
        )

    assert client.closed


def test_ensure_vector_store_propagates_collection_creation_permission_errors(
    monkeypatch,
):
    collection = FakeCollection()
    client = _mock_mongo_client(monkeypatch, collection)
    client.database.create_collection = lambda _name: (_ for _ in ()).throw(
        PermissionError("not authorized to create collection")
    )

    with pytest.raises(PermissionError, match="not authorized"):
        mongodb_vector_store.ensure_vector_store(
            "mongodb+srv://example.mongodb.net/",
            "test-user",
            "test-password",
            "vector_search",
            "documents_lab3",
        )

    assert client.closed
