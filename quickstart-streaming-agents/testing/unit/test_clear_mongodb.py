from pathlib import Path

import pytest

from scripts.common.clear_mongodb import (
    LAB_COLLECTIONS,
    extract_mongodb_credentials,
)


def _write_tfvars(root: Path, module: str, content: str) -> None:
    module_dir = root / "terraform" / module
    module_dir.mkdir(parents=True)
    (module_dir / "terraform.tfvars").write_text(content, encoding="utf-8")


@pytest.mark.parametrize(
    ("lab", "module", "credential_variables", "collection"),
    [
        (
            2,
            "lab2-vector-search",
            ("mongodb_connection_string", "mongodb_username", "mongodb_password"),
            "documents_lab2",
        ),
        (
            3,
            "lab3-agentic-fleet-management",
            (
                "mongodb_connection_string_lab3",
                "mongodb_username_lab3",
                "mongodb_password_lab3",
            ),
            "documents_lab3",
        ),
        (
            4,
            "lab4-pubsec-fraud-agents",
            ("mongodb_connection_string", "mongodb_username", "mongodb_password"),
            "documents_lab4",
        ),
    ],
)
def test_extract_mongodb_credentials_uses_lab_collection_and_tfvars(
    tmp_path, lab, module, credential_variables, collection
):
    connection_key, username_key, password_key = credential_variables
    _write_tfvars(
        tmp_path,
        module,
        f'{connection_key} = "mongodb+srv://example.mongodb.net/"\n'
        f'{username_key} = "test-user"\n'
        f'{password_key} = "test-password"\n',
    )

    credentials = extract_mongodb_credentials("aws", tmp_path, lab)

    assert credentials["database"] == "vector_search"
    assert credentials["collection"] == collection
    assert credentials["connection_string"] == "mongodb+srv://example.mongodb.net/"


def test_extract_mongodb_credentials_honors_lab2_collection_override(tmp_path):
    _write_tfvars(
        tmp_path,
        "lab2-vector-search",
        'mongodb_connection_string = "mongodb+srv://example.mongodb.net/"\n'
        'mongodb_username = "test-user"\n'
        'mongodb_password = "test-password"\n'
        'MONGODB_COLLECTION = "custom_lab2_collection"\n',
    )

    credentials = extract_mongodb_credentials("aws", tmp_path, 2)

    assert credentials["collection"] == "custom_lab2_collection"


def test_lab_collection_names_are_unique():
    assert LAB_COLLECTIONS == {
        2: "documents_lab2",
        3: "documents_lab3",
        4: "documents_lab4",
    }


@pytest.mark.parametrize("lab", (2, 3, 4))
def test_extract_mongodb_credentials_uses_workshop_config_when_tfvars_absent(
    tmp_path, lab
):
    credentials = extract_mongodb_credentials("azure", tmp_path, lab)

    assert credentials["database"] == "vector_search"
    assert credentials["collection"] == f"documents_lab{lab}"
    assert credentials["connection_string"].startswith("mongodb+srv://")


def test_extract_mongodb_credentials_rejects_partial_custom_credentials(tmp_path):
    _write_tfvars(
        tmp_path,
        "lab3-agentic-fleet-management",
        'mongodb_connection_string_lab3 = "mongodb+srv://example.mongodb.net/"\n',
    )

    with pytest.raises(ValueError, match="must include connection string"):
        extract_mongodb_credentials("aws", tmp_path, 3)
