from pymongo import MongoClient
from pymongo.operations import SearchIndexModel
from urllib.parse import quote_plus

source_client = MongoClient(
    "mongodb+srv://public_readonly_user:<password>@cluster0.xhgx1kr.mongodb.net/"
)

target_client = MongoClient(
    "mongodb+srv://sparkfuture21_db_user:<password>@streaming-agents-vector.nrwln5u.mongodb.net/"
)

src = source_client["vector_search"]["documents"]
tgt = target_client["vector_search"]["documents"]

docs = list(src.find({}))

tgt.delete_many({})
tgt.insert_many(docs, ordered=False)

model = SearchIndexModel(
    definition={
        "fields": [
            {
                "type": "vector",
                "path": "embedding",
                "numDimensions": 1536,
                "similarity": "cosine",
            }
        ]
    },
    name="vector_index",
    type="vectorSearch",
)

tgt.create_search_index(model)