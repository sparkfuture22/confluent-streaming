from pathlib import Path

import pytest

from scripts.common.test_mongodb_credentials import WORKSHOP_MONGODB
from scripts.common.tfvars import write_tfvars_for_deployment


@pytest.mark.parametrize("cloud", ["aws", "azure"])
def test_lab4_tfvars_use_atlas_workshop_configuration(tmp_path: Path, cloud: str):
    write_tfvars_for_deployment(
        tmp_path, cloud, "test-region", {}, ["lab4-pubsec-fraud-agents"]
    )

    tfvars = (
        tmp_path
        / "terraform"
        / "lab4-pubsec-fraud-agents"
        / "terraform.tfvars"
    ).read_text(encoding="utf-8")
    atlas = WORKSHOP_MONGODB["lab4"][cloud]

    assert f'mongodb_connection_string = "{atlas["connection_string"]}"' in tfvars
    assert f'mongodb_username = "{atlas["username"]}"' in tfvars
    assert f'mongodb_password = "{atlas["password"]}"' in tfvars


def test_lab4_tfvars_prefer_custom_atlas_credentials(tmp_path: Path):
    custom = {
        "TF_VAR_mongodb_connection_string": "mongodb+srv://custom.example/",
        "TF_VAR_mongodb_username": "custom-user",
        "TF_VAR_mongodb_password": "custom-password",
    }
    write_tfvars_for_deployment(
        tmp_path, "azure", "test-region", custom, ["lab4-pubsec-fraud-agents"]
    )

    tfvars = (
        tmp_path
        / "terraform"
        / "lab4-pubsec-fraud-agents"
        / "terraform.tfvars"
    ).read_text(encoding="utf-8")

    assert 'mongodb_connection_string = "mongodb+srv://custom.example/"' in tfvars
    assert 'mongodb_username = "custom-user"' in tfvars
    assert 'mongodb_password = "custom-password"' in tfvars


def test_lab4_tfvars_reject_partial_custom_atlas_credentials(tmp_path: Path):
    with pytest.raises(ValueError, match="must include connection string"):
        write_tfvars_for_deployment(
            tmp_path,
            "aws",
            "test-region",
            {"TF_VAR_mongodb_username": "custom-user"},
            ["lab4-pubsec-fraud-agents"],
        )
