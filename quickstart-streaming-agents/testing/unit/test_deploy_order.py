"""Tests for Azure MCP environment ordering."""

import os
import sys
from unittest.mock import patch

import pytest

import deploy


def test_azure_mcp_server_is_not_added_by_default():
    environments = ["core", "lab1-tool-calling", "lab3-agentic-fleet-management"]

    assert (
        deploy._order_environments(environments, deploy_azure_mcp=False) == environments
    )


def test_azure_mcp_server_precedes_lab1_and_lab3_when_enabled():
    environments = [
        "core",
        "lab1-tool-calling",
        "lab2-vector-search",
        "lab3-agentic-fleet-management",
        "lab4-pubsec-fraud-agents",
    ]

    assert deploy._order_environments(environments, deploy_azure_mcp=True) == [
        "core",
        "lab2-vector-search",
        "lab4-pubsec-fraud-agents",
        "azure-mcp-server",
        "lab1-tool-calling",
        "lab3-agentic-fleet-management",
    ]


def test_azure_mcp_server_is_inserted_for_a_single_lab():
    assert deploy._order_environments(
        ["core", "lab3-agentic-fleet-management"], deploy_azure_mcp=True
    ) == ["core", "azure-mcp-server", "lab3-agentic-fleet-management"]


@pytest.mark.parametrize(
    ("flag", "expected"),
    [
        (
            [],
            [
                "core",
                "lab1-tool-calling",
                "lab2-vector-search",
                "lab3-agentic-fleet-management",
                "lab4-pubsec-fraud-agents",
            ],
        ),
        (
            ["--no-azure-mcp-server-deploy"],
            [
                "core",
                "lab1-tool-calling",
                "lab2-vector-search",
                "lab3-agentic-fleet-management",
                "lab4-pubsec-fraud-agents",
            ],
        ),
        (
            ["--azure-mcp-server-deploy"],
            [
                "core",
                "lab2-vector-search",
                "lab4-pubsec-fraud-agents",
                "azure-mcp-server",
                "lab1-tool-calling",
                "lab3-agentic-fleet-management",
            ],
        ),
    ],
)
def test_automated_deploy_flag_controls_azure_mcp_server(tmp_path, flag, expected):
    credentials = {
        "TF_VAR_confluent_cloud_api_key": "test-key",
        "TF_VAR_confluent_cloud_api_secret": "test-secret",
        "TF_VAR_cloud_provider": "azure",
        "TF_VAR_cloud_region": "eastus2",
        "TF_VAR_azure_openai_endpoint_raw": "https://example.openai.azure.com/",
        "TF_VAR_azure_openai_api_key": "test-openai-key",
        "TF_VAR_mcp_backend": "azure-mcp",
        "TF_VAR_custom_mcp_token": "test-token",
        "TF_VAR_custom_mcp_endpoint": "https://existing.example/mcp",
        "AZURE_RESOURCE_GROUP": "test-rg",
    }
    credentials_file = tmp_path / "credentials.env"
    credentials_file.write_text(
        "".join(f"{key}={value}\n" for key, value in credentials.items()),
        encoding="utf-8",
    )
    for environment in (
        "core",
        "lab1-tool-calling",
        "lab2-vector-search",
        "lab3-agentic-fleet-management",
        "lab4-pubsec-fraud-agents",
        "azure-mcp-server",
    ):
        (tmp_path / "terraform" / environment).mkdir(parents=True)

    deployed = []
    with (
        patch.object(deploy, "get_project_root", return_value=tmp_path),
        patch.object(deploy, "ensure_confluent_login"),
        patch.object(deploy, "write_tfvars_for_deployment"),
        patch.object(
            deploy,
            "run_terraform",
            side_effect=lambda path: deployed.append(path.name) or True,
        ),
        patch.object(
            deploy,
            "run_terraform_output",
            return_value={
                "mcp_endpoint": "https://created.example/mcp",
                "mcp_token": "test-token",
            },
        ),
        patch.object(deploy, "setup_mcp"),
        patch.object(sys, "argv", ["deploy", "--automated", "--lab", "all", *flag]),
        patch.dict(os.environ, {}, clear=False),
    ):
        deploy.main()

    assert deployed == expected
