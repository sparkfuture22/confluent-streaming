from pathlib import Path

from scripts.publish_docs import FlinkDocsPublisherCLI, find_docs_directory


PROJECT_ROOT = Path(__file__).resolve().parents[2]


def test_lab3_publisher_finds_nola_events_documents():
    docs_dir = find_docs_directory(PROJECT_ROOT, 3, "azure")

    assert docs_dir == PROJECT_ROOT / "assets" / "lab3" / "nola_events_docs"
    assert docs_dir.is_dir()


def test_nola_event_documents_have_searchable_metadata():
    docs_dir = PROJECT_ROOT / "assets" / "lab3" / "nola_events_docs"
    publisher = FlinkDocsPublisherCLI(
        bootstrap_servers="",
        kafka_api_key="",
        kafka_api_secret="",
        schema_registry_url="",
        schema_registry_api_key="",
        schema_registry_api_secret="",
        dry_run=True,
    )
    try:
        documents = [
            publisher.parse_markdown_file(path)
            for path in sorted(docs_dir.glob("*.md"))
        ]
    finally:
        publisher.close()

    assert len(documents) == 30
    assert all(document is not None for document in documents)
    assert all(
        document["title"].startswith("Fictional event:") for document in documents
    )
    assert all(
        "Synthetic Lab 3 scenario" in document["document_text"]
        for document in documents
    )
    assert all(
        document["section_reference"].startswith("SYNTHETIC-EVENT-")
        for document in documents
    )
    assert len({document["document_id"] for document in documents}) == 30

    all_keywords = {
        keyword for document in documents for keyword in document["policy_keywords"]
    }
    assert {"French Quarter", "Marigny", "CBD", "Warehouse District", "Uptown"} <= all_keywords
