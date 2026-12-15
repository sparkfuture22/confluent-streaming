"""MongoDB Atlas collection and vector-index setup helpers."""

import time

from pymongo import MongoClient
from pymongo.errors import CollectionInvalid
from pymongo.operations import SearchIndexModel


def ensure_vector_store(
    connection_string: str,
    username: str,
    password: str,
    database_name: str,
    collection_name: str,
    index_name: str = "vector_index",
    dimensions: int = 1536,
    timeout_seconds: int = 300,
) -> None:
    """Create the collection and its Atlas vector index when they are missing."""
    client = MongoClient(
        connection_string,
        username=username,
        password=password,
        serverSelectionTimeoutMS=8000,
    )
    try:
        client.admin.command("ping")
        database = client[database_name]
        try:
            database.create_collection(collection_name)
        except CollectionInvalid:
            if collection_name not in database.list_collection_names():
                raise

        collection = database[collection_name]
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
                    if field.get("type") == "vector"
                    and field.get("path") == "embedding"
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
    finally:
        client.close()
