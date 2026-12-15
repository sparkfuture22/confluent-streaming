#!/usr/bin/env python3
"""
Simple deployment script for Confluent streaming agents quickstart.
Uses credentials from credentials.env and deploys via Terraform.

IMPORTANT: Interactive mode always uses hardcoded regions:
- AWS: us-east-1 (required for workshop mode MongoDB compatibility)
- Azure: eastus2 (required for workshop mode MongoDB compatibility)

Non-interactive modes (--automated, --testing) use the region in credentials.env.
"""

import argparse
import getpass
import os
import secrets
import subprocess
import sys
import time

from dotenv import dotenv_values, set_key

from scripts.common.credentials import (
    generate_confluent_api_keys,
    load_or_create_credentials_file,
)
from scripts.common.login_checks import _attempt_login_quiet, ensure_confluent_login
from scripts.common.terraform import get_project_root, run_terraform_output
from scripts.common.terraform_runner import run_terraform
from scripts.common.tfvars import write_tfvars_for_deployment
from scripts.common.ui import prompt_choice, prompt_with_default
from scripts.common.validate import (
    validate_aws_bedrock_credentials,
    validate_azure_openai_credentials,
)
from scripts.mcp_setup import main as setup_mcp

MCP_BACKENDS = ("lambda", "zapier", "nango", "pipedream", "custom", "azure-mcp")

# Valid cloud regions (MongoDB M0 free tier compatible)
# NOTE: These are kept for reference and testing mode, but interactive mode
# always uses us-east-1 (AWS) or eastus2 (Azure) for workshop compatibility
AWS_REGIONS = [
    "us-east-1",
    "us-west-2",
    "sa-east-1",
    "ap-southeast-1",
    "ap-southeast-2",
    "ap-south-1",
    "ap-east-1",
    "ap-northeast-1",
    "ap-northeast-2",
]

AZURE_REGIONS = [
    "eastus2",
    "westus",
    "canadacentral",
    "northeurope",
    "westeurope",
    "eastasia",
    "centralindia",
]

# Module-level buffer for Plan B fallback when set_key() fails on Windows
_pending_writes: dict = {}
_write_failed: bool = False


def _save_env_safe(creds_file, key: str, value: str) -> None:
    """Write a key to credentials.env with retry + in-memory fallback.

    Plan A: call set_key() up to 3 times with back-off (handles transient locks
    from Defender scans, OneDrive, etc. on Windows).
    Plan B: if all retries fail, buffer in memory and flush at end of flow via
    _flush_pending_writes(). This preserves auto-generated keys that only exist
    in memory.
    """
    global _write_failed

    if _write_failed:
        # Already in Plan B — buffer for bulk write at the end
        _pending_writes[key] = value
        return

    for attempt in range(3):
        result = set_key(str(creds_file), key, value)
        # set_key returns (key, value, encoding) on success, (None, ...) on failure
        if result[0] is not None:
            check = dotenv_values(str(creds_file))
            if check.get(key) == value:
                return  # verified success
        if attempt < 2:
            time.sleep(0.3 * (attempt + 1))  # 0.3s then 0.6s back-off

    # Plan A exhausted — switch to Plan B
    _write_failed = True
    _pending_writes[key] = value


def _flush_pending_writes(creds_file) -> None:
    """Bulk-write any buffered credentials at the end of the flow (Plan B).

    Called unconditionally at the end of main(); exits with an actionable error
    message if the write cannot be completed.
    """
    if not _pending_writes:
        return

    try:
        existing = dotenv_values(str(creds_file)) if creds_file.exists() else {}
        existing.update(_pending_writes)
        with open(creds_file, "w", encoding="utf-8", newline="\n") as f:
            f.writelines(f"{k}='{v}'\n" for k, v in existing.items())
        # Verify
        check = dotenv_values(str(creds_file))
        for k, v in _pending_writes.items():
            if check.get(k) != v:
                raise ValueError(f"Read-back verification failed for {k}")
    except (OSError, ValueError) as e:
        _print_write_error(e)
        sys.exit(1)


def _print_write_error(exc) -> None:
    print(
        f"\n✗ Could not write credentials.env: {exc}\n\n"
        "Common causes on Windows:\n"
        "  • OneDrive/Dropbox is syncing the project folder — pause sync and retry\n"
        "  • Windows Defender or antivirus is scanning the file — add an exclusion\n"
        "  • VS Code or another editor has the file open — close and retry\n"
        "  • Project is in a protected folder (e.g. C:\\Program Files\\) — move it\n"
        "  • Running from a network drive — run from a local drive instead\n",
        file=sys.stderr,
    )


def _display_credential_value(key: str, value: str) -> str:
    sensitive_terms = ("key", "secret", "password", "token")
    if any(term in key.lower() for term in sensitive_terms):
        return "<redacted>"
    return value


def _order_environments(envs_to_deploy: list[str], deploy_azure_mcp: bool) -> list[str]:
    """Order the Azure MCP server before MCP-dependent labs when explicitly enabled."""
    if not deploy_azure_mcp:
        return envs_to_deploy

    ordered = ["core"]
    for env in envs_to_deploy:
        if (
            env in ("lab2-vector-search", "lab4-pubsec-fraud-agents")
            and env not in ordered
        ):
            ordered.append(env)
    ordered.append("azure-mcp-server")
    ordered.extend(env for env in envs_to_deploy if env not in ordered)
    return ordered


def main():
    """Main entry point for deploy."""
    # Parse command-line arguments
    parser = argparse.ArgumentParser(
        description="Simple deployment tool for Confluent streaming agents"
    )
    parser.add_argument(
        "--testing",
        action="store_true",
        help="Non-interactive mode: load from credentials.env and set TF_VAR_enable_testing_sql=true (for CI test runs)",
    )
    parser.add_argument(
        "--automated",
        action="store_true",
        help="Non-interactive mode: load credentials from credentials.env, skip all prompts, and run MCP setup automatically after deploy",
    )
    parser.add_argument(
        "--lab",
        choices=("lab1", "lab2", "lab3", "lab4", "all"),
        default="all",
        help="Deployment target for non-interactive modes (default: all).",
    )
    parser.add_argument(
        "--azure-mcp-server-deploy",
        action=argparse.BooleanOptionalAction,
        default=False,
        help=(
            "Deploy the Azure-hosted MCP server for Lab 1/Lab 3. "
            "Use --no-azure-mcp-server-deploy to disable it (default: disabled)."
        ),
    )
    args = parser.parse_args()

    if args.automated and args.testing:
        parser.error("--automated and --testing are mutually exclusive")

    print("=== Simple Deployment Tool ===\n")
    if args.testing:
        print("Running in TESTING mode (non-interactive)\n")

    root = get_project_root()
    print(f"Project root: {root}")

    # NON-INTERACTIVE MODE: Load credentials from credentials.env
    if args.automated or args.testing:
        creds_file = root / "credentials.env"
        if not creds_file.exists():
            print("Error: credentials.env not found.")
            print(
                "Run `uv run deploy` (without --automated/--testing) to be prompted for credentials."
            )
            sys.exit(1)

        creds = dotenv_values(str(creds_file))

        if args.testing:
            creds["TF_VAR_enable_testing_sql"] = "true"

        cloud = creds.get("TF_VAR_cloud_provider", "").lower()
        region = creds.get("TF_VAR_cloud_region", "")
        lab_targets = {
            "lab1": ["core", "lab1-tool-calling"],
            "lab2": ["core", "lab2-vector-search"],
            "lab3": ["core", "lab3-agentic-fleet-management"],
            "lab4": ["core", "lab4-pubsec-fraud-agents"],
            "all": [
                "core",
                "lab1-tool-calling",
                "lab2-vector-search",
                "lab3-agentic-fleet-management",
                "lab4-pubsec-fraud-agents",
            ],
        }
        envs_to_deploy = lab_targets[args.lab]
        needs_mcp = (
            "lab1-tool-calling" in envs_to_deploy
            or "lab3-agentic-fleet-management" in envs_to_deploy
        )

        mcp_backend = (creds.get("TF_VAR_mcp_backend") or "lambda").lower()
        if needs_mcp and mcp_backend == "azure-mcp" and cloud != "azure":
            print(
                "Error: TF_VAR_mcp_backend='azure-mcp' requires TF_VAR_cloud_provider='azure'."
            )
            sys.exit(1)
        if args.azure_mcp_server_deploy and not needs_mcp:
            parser.error("--azure-mcp-server-deploy applies only to Lab 1 and/or Lab 3")
        if args.azure_mcp_server_deploy and mcp_backend != "azure-mcp":
            parser.error(
                "--azure-mcp-server-deploy requires TF_VAR_mcp_backend='azure-mcp'"
            )
        if needs_mcp and mcp_backend == "azure-mcp" and cloud == "azure":
            envs_to_deploy = _order_environments(
                envs_to_deploy, args.azure_mcp_server_deploy
            )
        if args.azure_mcp_server_deploy and not creds.get("TF_VAR_custom_mcp_token"):
            creds["TF_VAR_custom_mcp_token"] = secrets.token_urlsafe(32)
            _save_env_safe(
                creds_file,
                "TF_VAR_custom_mcp_token",
                creds["TF_VAR_custom_mcp_token"],
            )
        if needs_mcp and mcp_backend not in MCP_BACKENDS:
            print(
                "Error: TF_VAR_mcp_backend must be 'lambda', 'zapier', 'nango', "
                f"'pipedream', 'custom', or 'azure-mcp' (got '{mcp_backend}')."
            )
            sys.exit(1)

        # Validate all required fields are present and non-empty.
        required = {
            "TF_VAR_confluent_cloud_api_key": "Confluent Cloud API Key",
            "TF_VAR_confluent_cloud_api_secret": "Confluent Cloud API Secret",
            "TF_VAR_cloud_provider": "Cloud Provider (aws or azure)",
            "TF_VAR_cloud_region": "Cloud Region",
        }
        if cloud == "aws":
            required["TF_VAR_aws_bedrock_access_key"] = "AWS Bedrock Access Key"
            required["TF_VAR_aws_bedrock_secret_key"] = "AWS Bedrock Secret Key"
        elif cloud == "azure":
            required["TF_VAR_azure_openai_endpoint_raw"] = "Azure OpenAI Endpoint"
            required["TF_VAR_azure_openai_api_key"] = "Azure OpenAI API Key"

        if needs_mcp:
            if mcp_backend == "lambda":
                required["TF_VAR_mcp_token"] = (
                    "Remote MCP Lambda Token (TF_VAR_mcp_token)"
                )
            elif mcp_backend == "zapier":
                required["TF_VAR_zapier_token"] = (
                    "Remote MCP Zapier Token (TF_VAR_zapier_token)"
                )
            elif mcp_backend == "nango":
                required["TF_VAR_nango_mcp_gateway_endpoint"] = (
                    "Nango MCP Gateway Endpoint (TF_VAR_nango_mcp_gateway_endpoint)"
                )
                required["TF_VAR_nango_mcp_gateway_token"] = (
                    "Nango MCP Gateway Token (TF_VAR_nango_mcp_gateway_token)"
                )
            elif mcp_backend == "pipedream":
                required["TF_VAR_pipedream_mcp_token"] = (
                    "Pipedream MCP Access Token (TF_VAR_pipedream_mcp_token)"
                )
                required["TF_VAR_pipedream_project_id"] = (
                    "Pipedream Project ID (TF_VAR_pipedream_project_id)"
                )
                required["TF_VAR_pipedream_external_user_id"] = (
                    "Pipedream External User ID (TF_VAR_pipedream_external_user_id)"
                )
                if "lab3-agentic-fleet-management" in envs_to_deploy:
                    required["TF_VAR_pipedream_app_slug"] = (
                        "Pipedream App Slug (TF_VAR_pipedream_app_slug)"
                    )
            elif mcp_backend == "custom":
                required["TF_VAR_custom_mcp_endpoint"] = (
                    "Custom MCP Endpoint (TF_VAR_custom_mcp_endpoint)"
                )
                required["TF_VAR_custom_mcp_token"] = (
                    "Custom MCP Token (TF_VAR_custom_mcp_token)"
                )
            elif mcp_backend == "azure-mcp":
                required["TF_VAR_custom_mcp_token"] = (
                    "Azure-hosted MCP Token (TF_VAR_custom_mcp_token)"
                )
                if args.azure_mcp_server_deploy:
                    required["AZURE_RESOURCE_GROUP"] = "Azure Resource Group"
                else:
                    required["TF_VAR_custom_mcp_endpoint"] = (
                        "Existing Azure-hosted MCP Endpoint "
                        "(TF_VAR_custom_mcp_endpoint)"
                    )

        missing = [
            label for key, label in required.items() if not creds.get(key, "").strip()
        ]
        if missing:
            print("Error: credentials.env is incomplete. Missing or empty:")
            for label in missing:
                print(f"  - {label}")
            print(
                "\nRun `uv run deploy` (without --automated/--testing) to be prompted for missing values."
            )
            sys.exit(1)

        ensure_confluent_login(creds)

        print("✓ Credentials loaded from credentials.env")
        print(f"  Cloud: {cloud}")
        print(f"  Region: {region}")
        print(f"  Deploying: {', '.join(envs_to_deploy)}")
        print()

        write_tfvars_for_deployment(root, cloud, region, creds, envs_to_deploy)

        for key, value in creds.items():
            if value:
                os.environ[key] = value

    # INTERACTIVE MODE: Original flow
    else:
        # Step 0: Ensure Confluent Cloud login
        creds_file, env_creds = load_or_create_credentials_file(root)

        # 0a. Prompt for credentials only if NOT already saved
        if not (
            env_creds.get("CONFLUENT_EMAIL") and env_creds.get("CONFLUENT_PASSWORD")
        ):
            print(
                "\nConfluent Cloud login (credentials will be saved to credentials.env for auto-login):"
            )
            for attempt in range(3):
                email = input("  Email (press Enter to skip): ").strip()
                if not email:
                    print(
                        "  Skipped. You'll need to run `confluent login` manually if your session expires."
                    )
                    break
                password = getpass.getpass("  Password: ")
                if _attempt_login_quiet(email, password):
                    _save_env_safe(creds_file, "CONFLUENT_EMAIL", email)
                    _save_env_safe(creds_file, "CONFLUENT_PASSWORD", password)
                    env_creds["CONFLUENT_EMAIL"] = email
                    env_creds["CONFLUENT_PASSWORD"] = password
                    print("  ✓ Logged in and saved.")
                    break
                else:
                    remaining = 2 - attempt
                    if remaining > 0:
                        print(
                            f"  Login failed. {remaining} attempt{'s' if remaining > 1 else ''} remaining."
                        )
                    else:
                        print(
                            "  Login failed. Skipping. You'll need to run `confluent login` manually."
                        )
                        print(
                            "  (If your account uses SSO, run `confluent login --sso` instead.)"
                        )

        # 0b. Final assurance — works whether just authenticated, already logged in, or has saved creds
        ensure_confluent_login(env_creds)
        print("✓ Confluent CLI logged in")

        # Step 1: Select cloud provider
        cloud = prompt_choice("Select cloud provider:", ["aws", "azure"])

        # Step 2: Set cloud region (hardcoded for simplicity)
        # Note: AWS MUST use us-east-1, Azure MUST use eastus2 for workshop mode compatibility
        region = "us-east-1" if cloud == "aws" else "eastus2"
        print(f"Using region: {region} (required for workshop mode compatibility)")

        # Use the credentials loaded in Step 0
        creds = env_creds

        # Step 3: Generate Confluent API keys (optional)
        generate = (
            input("\nGenerate new Confluent Cloud API keys? (y/n): ").strip().lower()
        )
        if generate == "y":
            api_key, api_secret = generate_confluent_api_keys()
            if api_key and api_secret:
                _save_env_safe(creds_file, "TF_VAR_confluent_cloud_api_key", api_key)
                _save_env_safe(
                    creds_file, "TF_VAR_confluent_cloud_api_secret", api_secret
                )
                creds["TF_VAR_confluent_cloud_api_key"] = api_key
                creds["TF_VAR_confluent_cloud_api_secret"] = api_secret

        # Step 4: Select what to deploy
        envs_to_deploy = []
        deploy_options = [
            "Lab 1: MCP Tool Calling",
            "Lab 2: Vector Search / RAG",
            "Lab 3: Agentic Fleet Management",
            "Lab 4: FEMA Fraud Detection",
            "All Labs (Labs 1, 2, 3, and 4)",
        ]
        env_choice = prompt_choice("What would you like to deploy?", deploy_options)

        # Map user-friendly choice to deployment targets (core auto-included for labs)
        if env_choice == "Lab 1: MCP Tool Calling":
            envs_to_deploy = ["core", "lab1-tool-calling"]
        elif env_choice == "Lab 2: Vector Search / RAG":
            envs_to_deploy = ["core", "lab2-vector-search"]
        elif env_choice == "Lab 3: Agentic Fleet Management":
            envs_to_deploy = ["core", "lab3-agentic-fleet-management"]
        elif env_choice == "Lab 4: FEMA Fraud Detection":
            envs_to_deploy = ["core", "lab4-pubsec-fraud-agents"]
        elif env_choice == "All Labs (Labs 1, 2, 3, and 4)":
            envs_to_deploy = [
                "core",
                "lab1-tool-calling",
                "lab2-vector-search",
                "lab3-agentic-fleet-management",
                "lab4-pubsec-fraud-agents",
            ]

        if args.azure_mcp_server_deploy and not (
            "lab1-tool-calling" in envs_to_deploy
            or "lab3-agentic-fleet-management" in envs_to_deploy
        ):
            parser.error("--azure-mcp-server-deploy applies only to Lab 1 and/or Lab 3")

        # Step 4.5: Remote MCP backend selection (Lab 1 / Lab 3 only)
        mcp_backend = ""
        if (
            "lab1-tool-calling" in envs_to_deploy
            or "lab3-agentic-fleet-management" in envs_to_deploy
        ):
            backend_choice = prompt_choice(
                "Remote MCP server backend:",
                [
                    "Confluent-hosted remote MCP server (Recommended)",
                    "Zapier",
                    "Nango MCP gateway",
                    "Pipedream",
                    "Azure-hosted custom MCP server",
                    "Custom MCP endpoint",
                ],
            )
            if backend_choice == "Zapier":
                mcp_backend = "zapier"
            elif backend_choice == "Nango MCP gateway":
                mcp_backend = "nango"
            elif backend_choice == "Pipedream":
                mcp_backend = "pipedream"
            elif backend_choice == "Azure-hosted custom MCP server":
                mcp_backend = "azure-mcp"
                if cloud != "azure":
                    print(
                        "Error: Azure-hosted custom MCP server requires the azure cloud provider."
                    )
                    sys.exit(1)
            elif backend_choice == "Custom MCP endpoint":
                mcp_backend = "custom"
            else:
                mcp_backend = "lambda"

            if args.azure_mcp_server_deploy and mcp_backend != "azure-mcp":
                parser.error(
                    "--azure-mcp-server-deploy requires the Azure-hosted MCP backend"
                )
            if args.azure_mcp_server_deploy:
                envs_to_deploy = _order_environments(
                    envs_to_deploy, args.azure_mcp_server_deploy
                )

        # Step 5: Prompt for required credentials
        print("\n--- Credential Configuration ---")

        # Confluent credentials (always required)
        api_key = prompt_with_default(
            "Confluent Cloud API Key", creds.get("TF_VAR_confluent_cloud_api_key", "")
        )
        api_secret = prompt_with_default(
            "Confluent Cloud API Secret",
            creds.get("TF_VAR_confluent_cloud_api_secret", ""),
        )
        _save_env_safe(creds_file, "TF_VAR_confluent_cloud_api_key", api_key)
        _save_env_safe(creds_file, "TF_VAR_confluent_cloud_api_secret", api_secret)

        # AWS Bedrock credentials
        if cloud == "aws":
            aws_bedrock_key = prompt_with_default(
                "AWS Bedrock Access Key", creds.get("TF_VAR_aws_bedrock_access_key", "")
            )
            aws_bedrock_secret = prompt_with_default(
                "AWS Bedrock Secret Key", creds.get("TF_VAR_aws_bedrock_secret_key", "")
            )
            _save_env_safe(creds_file, "TF_VAR_aws_bedrock_access_key", aws_bedrock_key)
            _save_env_safe(
                creds_file, "TF_VAR_aws_bedrock_secret_key", aws_bedrock_secret
            )

            # Prompt for session token if using temporary credentials (ASIA*)
            aws_session_token = ""
            if aws_bedrock_key.startswith("ASIA"):
                aws_session_token = prompt_with_default(
                    "AWS Session Token (required for temporary credentials)",
                    creds.get("TF_VAR_aws_session_token", ""),
                )
                if aws_session_token:
                    _save_env_safe(
                        creds_file, "TF_VAR_aws_session_token", aws_session_token
                    )

            # Validate AWS credentials format (advisory only)
            print("\nValidating AWS Bedrock credentials format...")
            passed, messages = validate_aws_bedrock_credentials(
                aws_bedrock_key, aws_bedrock_secret, aws_session_token
            )
            for msg in messages:
                print(msg)

            if not passed:
                print("\n⚠️  Credential format validation failed.")
                proceed = (
                    input("Do you want to proceed anyway? (y/n): ").strip().lower()
                )
                if proceed != "y":
                    print(
                        "Deployment cancelled. Please correct your credentials and try again."
                    )
                    sys.exit(1)
                print("Proceeding with deployment despite validation warnings...\n")

            # Live Bedrock model access check (advisory)
            if aws_bedrock_key and aws_bedrock_secret:
                import logging

                from scripts.common.test_bedrock_credentials import (
                    test_bedrock_credentials,
                    test_titan_embeddings,
                )

                _log = logging.getLogger("deploy.bedrock")
                _log.setLevel(logging.CRITICAL)
                print("\nChecking AWS Bedrock model access...")
                _region = "us-east-1"
                sonnet_ok, sonnet_err = test_bedrock_credentials(
                    aws_bedrock_key,
                    aws_bedrock_secret,
                    _region,
                    logger=_log,
                    max_retries=1,
                    session_token=aws_session_token or None,
                )
                titan_ok, titan_err = test_titan_embeddings(
                    aws_bedrock_key,
                    aws_bedrock_secret,
                    _region,
                    logger=_log,
                    max_retries=1,
                    session_token=aws_session_token or None,
                )
                print(
                    f"  {'✓' if sonnet_ok else '✗'} Claude Sonnet 4.5 accessible ({_region}){'' if sonnet_ok else f' [{sonnet_err}]'}"
                )
                print(
                    f"  {'✓' if titan_ok else '✗'} Titan Embeddings accessible ({_region}){'' if titan_ok else f' [{titan_err}]'}"
                )
                if not sonnet_ok or not titan_ok:
                    print()
                    if sonnet_err == "invalid_keys" or titan_err == "invalid_keys":
                        print(
                            "⚠️  WARNING: AWS credentials were not recognized by Bedrock."
                        )
                        print(
                            "   Generate fresh credentials with:  uv run api-keys create aws"
                        )
                    else:
                        print(
                            "⚠️  WARNING: One or more Bedrock models could not be accessed."
                        )
                        print(
                            "   To enable Claude models, visit the AWS Bedrock Model Catalog:"
                        )
                        print(
                            "     https://console.aws.amazon.com/bedrock/home#/model-catalog"
                        )
                        print(
                            "   Select Claude Sonnet 4.5 → open in Playground → send a message."
                        )
                        print("   The access request form will appear automatically.")
                    proceed = input("\nContinue anyway? (y/n): ").strip().lower()
                    if proceed != "y":
                        print("Deployment cancelled.")
                        sys.exit(1)

        # Azure OpenAI credentials
        if cloud == "azure":
            azure_openai_endpoint = prompt_with_default(
                "Azure OpenAI Endpoint",
                creds.get("TF_VAR_azure_openai_endpoint_raw", ""),
            )
            azure_openai_key = prompt_with_default(
                "Azure OpenAI API Key", creds.get("TF_VAR_azure_openai_api_key", "")
            )
            _save_env_safe(
                creds_file, "TF_VAR_azure_openai_endpoint_raw", azure_openai_endpoint
            )
            _save_env_safe(creds_file, "TF_VAR_azure_openai_api_key", azure_openai_key)

            # Validate Azure credentials format (advisory only)
            print("\nValidating Azure OpenAI credentials format...")
            passed, messages = validate_azure_openai_credentials(
                azure_openai_endpoint, azure_openai_key
            )
            for msg in messages:
                print(msg)

            if not passed:
                print("\n⚠️  Credential format validation failed.")
                proceed = (
                    input("Do you want to proceed anyway? (y/n): ").strip().lower()
                )
                if proceed != "y":
                    print(
                        "Deployment cancelled. Please correct your credentials and try again."
                    )
                    sys.exit(1)
                print("Proceeding with deployment despite validation warnings...\n")

            # Live Azure OpenAI model access check (advisory)
            if azure_openai_endpoint and azure_openai_key:
                import logging

                from scripts.common.test_azure_openai_credentials import (
                    test_azure_openai_chat,
                    test_azure_openai_embeddings,
                )

                _log = logging.getLogger("deploy.azure_openai")
                _log.setLevel(logging.CRITICAL)
                print("\nChecking Azure OpenAI model access...")
                chat_ok, chat_err = test_azure_openai_chat(
                    azure_openai_endpoint, azure_openai_key, logger=_log, max_retries=1
                )
                emb_ok, emb_err = test_azure_openai_embeddings(
                    azure_openai_endpoint, azure_openai_key, logger=_log, max_retries=1
                )
                print(f"  {'✓' if chat_ok else '✗'} gpt-5-mini accessible")
                print(f"  {'✓' if emb_ok else '✗'} text-embedding-3-small accessible")
                if not chat_ok or not emb_ok:
                    print()
                    if (
                        chat_err == "invalid_credentials"
                        or emb_err == "invalid_credentials"
                    ):
                        print(
                            "⚠️  WARNING: Azure OpenAI credentials were rejected (401 Unauthorized)."
                        )
                        print(
                            "   Generate fresh credentials with:  uv run api-keys create azure"
                        )
                    else:
                        print(
                            "⚠️  WARNING: One or more Azure OpenAI deployments could not be accessed."
                        )
                        print(
                            "   Ensure 'gpt-5-mini' and 'text-embedding-3-small' deployments exist"
                        )
                        print("   in your Azure OpenAI resource.")
                    proceed = input("\nContinue anyway? (y/n): ").strip().lower()
                    if proceed != "y":
                        print("Deployment cancelled.")
                        sys.exit(1)

        # Lab-specific credentials
        if (
            "lab1-tool-calling" in envs_to_deploy
            or "lab3-agentic-fleet-management" in envs_to_deploy
        ):
            _save_env_safe(creds_file, "TF_VAR_mcp_backend", mcp_backend)
            if mcp_backend == "zapier":
                zapier_token = prompt_with_default(
                    "Zapier MCP Server Token (Lab 1 and Lab 3) — see assets/pre-setup/Zapier-Setup.md",
                    creds.get("TF_VAR_zapier_token", ""),
                )
                _save_env_safe(creds_file, "TF_VAR_zapier_token", zapier_token)
            elif mcp_backend == "nango":
                nango_endpoint = prompt_with_default(
                    "Nango MCP Gateway Endpoint (public HTTPS URL) — see assets/pre-setup/Nango-Setup.md",
                    creds.get("TF_VAR_nango_mcp_gateway_endpoint", ""),
                )
                nango_token = prompt_with_default(
                    "Nango MCP Gateway Bearer Token (Lab 1 and Lab 3)",
                    creds.get("TF_VAR_nango_mcp_gateway_token", ""),
                )
                _save_env_safe(
                    creds_file,
                    "TF_VAR_nango_mcp_gateway_endpoint",
                    nango_endpoint,
                )
                _save_env_safe(
                    creds_file, "TF_VAR_nango_mcp_gateway_token", nango_token
                )
            elif mcp_backend == "pipedream":
                pipedream_endpoint = prompt_with_default(
                    "Pipedream MCP Base Endpoint",
                    creds.get(
                        "TF_VAR_pipedream_mcp_endpoint",
                        "https://remote.mcp.pipedream.net/v3",
                    ),
                )
                pipedream_token = prompt_with_default(
                    "Pipedream MCP Access Token",
                    creds.get("TF_VAR_pipedream_mcp_token", ""),
                )
                pipedream_project_id = prompt_with_default(
                    "Pipedream Project ID (proj_xxxxxxx)",
                    creds.get("TF_VAR_pipedream_project_id", ""),
                )
                pipedream_environment = prompt_with_default(
                    "Pipedream Environment (development or production)",
                    creds.get("TF_VAR_pipedream_environment", "development"),
                )
                pipedream_external_user_id = prompt_with_default(
                    "Pipedream External User ID",
                    creds.get("TF_VAR_pipedream_external_user_id", ""),
                )
                pipedream_http_app_slug = prompt_with_default(
                    "Pipedream HTTP App Slug (Lab 1)",
                    creds.get("TF_VAR_pipedream_http_app_slug", "helper_functions"),
                )
                pipedream_email_app_slug = prompt_with_default(
                    "Pipedream Email App Slug (Lab 1)",
                    creds.get("TF_VAR_pipedream_email_app_slug", "gmail"),
                )
                pipedream_app_slug = prompt_with_default(
                    "Pipedream Primary App Slug (Lab 3 / single-tool tests)",
                    creds.get("TF_VAR_pipedream_app_slug", pipedream_http_app_slug),
                )
                _save_env_safe(
                    creds_file, "TF_VAR_pipedream_mcp_endpoint", pipedream_endpoint
                )
                _save_env_safe(
                    creds_file, "TF_VAR_pipedream_mcp_token", pipedream_token
                )
                _save_env_safe(
                    creds_file, "TF_VAR_pipedream_project_id", pipedream_project_id
                )
                _save_env_safe(
                    creds_file, "TF_VAR_pipedream_environment", pipedream_environment
                )
                _save_env_safe(
                    creds_file,
                    "TF_VAR_pipedream_external_user_id",
                    pipedream_external_user_id,
                )
                _save_env_safe(
                    creds_file,
                    "TF_VAR_pipedream_http_app_slug",
                    pipedream_http_app_slug,
                )
                _save_env_safe(
                    creds_file,
                    "TF_VAR_pipedream_email_app_slug",
                    pipedream_email_app_slug,
                )
                _save_env_safe(
                    creds_file, "TF_VAR_pipedream_app_slug", pipedream_app_slug
                )
            elif mcp_backend == "azure-mcp":
                custom_token = prompt_with_default(
                    "Azure-hosted MCP bearer token",
                    creds.get("TF_VAR_custom_mcp_token")
                    or (
                        secrets.token_urlsafe(32)
                        if args.azure_mcp_server_deploy
                        else ""
                    ),
                )
                _save_env_safe(creds_file, "TF_VAR_custom_mcp_token", custom_token)
                if args.azure_mcp_server_deploy:
                    azure_rg = prompt_with_default(
                        "Azure resource group for MCP server",
                        creds.get("AZURE_RESOURCE_GROUP", ""),
                    )
                    smtp_host = prompt_with_default(
                        "SMTP host for send_email tool",
                        creds.get("TF_VAR_azure_mcp_smtp_host", "smtp.gmail.com"),
                    )
                    smtp_port = prompt_with_default(
                        "SMTP port for send_email tool",
                        creds.get("TF_VAR_azure_mcp_smtp_port", "587"),
                    )
                    smtp_username = prompt_with_default(
                        "SMTP username for send_email tool",
                        creds.get("TF_VAR_azure_mcp_smtp_username", ""),
                    )
                    smtp_password = prompt_with_default(
                        "SMTP password/app password for send_email tool",
                        creds.get("TF_VAR_azure_mcp_smtp_password", ""),
                    )
                    smtp_from = prompt_with_default(
                        "SMTP from address for send_email tool",
                        creds.get("TF_VAR_azure_mcp_smtp_from", smtp_username),
                    )
                    _save_env_safe(creds_file, "AZURE_RESOURCE_GROUP", azure_rg)
                    _save_env_safe(creds_file, "TF_VAR_azure_mcp_smtp_host", smtp_host)
                    _save_env_safe(creds_file, "TF_VAR_azure_mcp_smtp_port", smtp_port)
                    _save_env_safe(
                        creds_file, "TF_VAR_azure_mcp_smtp_username", smtp_username
                    )
                    _save_env_safe(
                        creds_file, "TF_VAR_azure_mcp_smtp_password", smtp_password
                    )
                    _save_env_safe(creds_file, "TF_VAR_azure_mcp_smtp_from", smtp_from)
                else:
                    custom_endpoint = prompt_with_default(
                        "Existing Azure-hosted MCP endpoint URL",
                        creds.get("TF_VAR_custom_mcp_endpoint", ""),
                    )
                    _save_env_safe(
                        creds_file, "TF_VAR_custom_mcp_endpoint", custom_endpoint
                    )
            elif mcp_backend == "custom":
                custom_endpoint = prompt_with_default(
                    "Custom MCP endpoint URL",
                    creds.get("TF_VAR_custom_mcp_endpoint", ""),
                )
                custom_token = prompt_with_default(
                    "Custom MCP bearer token",
                    creds.get("TF_VAR_custom_mcp_token", ""),
                )
                _save_env_safe(
                    creds_file, "TF_VAR_custom_mcp_endpoint", custom_endpoint
                )
                _save_env_safe(creds_file, "TF_VAR_custom_mcp_token", custom_token)
            else:
                mcp_token = prompt_with_default(
                    "Remote MCP Server Token (Confluent employees: see go/mcp-keys or #help-tmm; workshop participants: ask your presenter)",
                    creds.get("TF_VAR_mcp_token", ""),
                )
                _save_env_safe(creds_file, "TF_VAR_mcp_token", mcp_token)

        # Set cloud region and cloud provider
        _save_env_safe(creds_file, "TF_VAR_cloud_region", region)
        _save_env_safe(creds_file, "TF_VAR_cloud_provider", cloud)

        # Step 5.5: Validate configurations (advisory only, never blocks deployment)
        needs_mcp = (
            "lab1-tool-calling" in envs_to_deploy
            or "lab3-agentic-fleet-management" in envs_to_deploy
        )
        needs_mongodb = (
            "lab2-vector-search" in envs_to_deploy
            or "lab3-agentic-fleet-management" in envs_to_deploy
        )
        needs_lab4 = "lab4-pubsec-fraud-agents" in envs_to_deploy

        print("\n--- Configuration Validation (Advisory Only) ---")

        # Load credentials into environment for validation
        temp_creds = dotenv_values(creds_file)
        for key, value in temp_creds.items():
            if value:
                os.environ[key] = value

        # Validate Remote MCP
        if needs_mcp:
            try:
                result = subprocess.run(
                    ["uv", "run", "validate", "mcp"],
                    cwd=root,
                    capture_output=True,
                    text=True,
                    timeout=30,
                    check=False,
                )
                if "ALL VALIDATION CHECKS PASSED" in result.stdout:
                    print("✓ Remote MCP configuration validated")
                else:
                    print(result.stdout)
                    response = input(
                        "\nRemote MCP validation warnings detected. Continue anyway? (y/n): "
                    )
                    if response.lower() != "y":
                        sys.exit(1)
            except (subprocess.TimeoutExpired, FileNotFoundError, OSError) as e:
                print(f"⚠ Could not validate Remote MCP configuration: {e}")
                print("  (This is advisory only - deployment will continue)")

        # Validate workshop MongoDB (lab2 / lab3 use pre-populated workshop data by default)
        if needs_mongodb:
            import logging

            from scripts.common.test_mongodb_credentials import test_workshop_mongodb

            _log = logging.getLogger("deploy.mongodb")
            _log.setLevel(logging.CRITICAL)
            print("\nChecking workshop MongoDB demo data...")
            lab_map = {
                "lab2-vector-search": "lab2",
                "lab3-agentic-fleet-management": "lab3",
            }
            mongo_all_ok = True
            for env_name, lab_key in lab_map.items():
                if env_name not in envs_to_deploy:
                    continue
                ok, err = test_workshop_mongodb(lab_key, cloud, logger=_log)
                print(f"  {'✓' if ok else '✗'} Workshop MongoDB ({lab_key}/{cloud})")
                if not ok:
                    mongo_all_ok = False
            if not mongo_all_ok:
                print()
                print(
                    "⚠️  WARNING: The workshop MongoDB demo data could not be reached."
                )
                print(
                    "   This is a Confluent-managed resource. Contact the workshop team"
                )
                print("   or check your network connection.")
                response = input("\nContinue anyway? (y/n): ").strip().lower()
                if response != "y":
                    sys.exit(1)

        # Validate the Lab 4 MongoDB Atlas RAG backend for either deployment cloud.
        if needs_lab4:
            import logging

            _log = logging.getLogger("deploy.lab4")
            _log.setLevel(logging.CRITICAL)
            from scripts.common.test_mongodb_credentials import (
                test_mongodb_connection,
                test_workshop_mongodb,
            )
            from scripts.common.tfvars import get_credential_value

            mongo_conn = get_credential_value(temp_creds, "mongodb_connection_string")
            mongo_user = get_credential_value(temp_creds, "mongodb_username")
            mongo_pass = get_credential_value(temp_creds, "mongodb_password")
            if mongo_conn and mongo_user and mongo_pass:
                print("\nChecking configured Lab 4 MongoDB Atlas...")
                ok, err = test_mongodb_connection(
                    str(mongo_conn), str(mongo_user), str(mongo_pass), logger=_log
                )
            else:
                print("\nChecking Lab 4 MongoDB Atlas demo data...")
                ok, err = test_workshop_mongodb("lab4", cloud, logger=_log)
            print(f"  {'✓' if ok else '✗'} Lab 4 MongoDB Atlas reachable")
            if not ok and err not in ("no_pymongo", "no_config"):
                print()
                print(
                    "⚠️  WARNING: The Lab 4 MongoDB Atlas database could not be reached."
                )
                print("   Check the configured Atlas credentials and network access.")
                response = input("\nContinue anyway? (y/n): ").strip().lower()
                if response != "y":
                    sys.exit(1)

        print()

        # Flush any buffered credentials (Plan B fallback for Windows write failures)
        _flush_pending_writes(creds_file)

        # Step 6: Show all credentials and confirm
        print("\n--- Configuration Summary ---")
        final_creds = dotenv_values(creds_file)
        creds = final_creds
        for key, value in sorted(final_creds.items()):
            if value:
                print(f"{key}: {_display_credential_value(key, value)}")

        print(f"\nCloud: {cloud}")
        print(f"Region: {region}")
        print(f"Deploying: {', '.join(envs_to_deploy)}")

        confirm = input("\nReady to deploy? (y/n): ").strip().lower()
        if confirm != "y":
            print("Deployment cancelled.")
            sys.exit(0)

        # Step 6.5: Write terraform.tfvars files
        print()
        write_tfvars_for_deployment(root, cloud, region, final_creds, envs_to_deploy)

        # Step 7: Load credentials into environment and deploy
        for key, value in final_creds.items():
            if value:
                os.environ[key] = value

    print("\n=== Starting Deployment ===")
    for env in envs_to_deploy:
        env_path = root / "terraform" / env
        if not env_path.exists():
            print(f"Warning: {env_path} does not exist, skipping.")
            continue

        if not run_terraform(env_path):
            print(f"\nDeployment failed at {env}. Stopping.")
            sys.exit(1)

        if env == "azure-mcp-server":
            outputs = run_terraform_output(env_path / "terraform.tfstate")
            custom_endpoint = outputs.get("mcp_endpoint", "")
            custom_token = outputs.get("mcp_token") or creds.get(
                "TF_VAR_custom_mcp_token", ""
            )
            if custom_endpoint:
                creds["TF_VAR_custom_mcp_endpoint"] = custom_endpoint
                os.environ["TF_VAR_custom_mcp_endpoint"] = custom_endpoint
                if "creds_file" in locals() and creds_file.exists():
                    _save_env_safe(
                        creds_file, "TF_VAR_custom_mcp_endpoint", custom_endpoint
                    )
            if custom_token:
                creds["TF_VAR_custom_mcp_token"] = custom_token
                os.environ["TF_VAR_custom_mcp_token"] = custom_token
            write_tfvars_for_deployment(root, cloud, region, creds, envs_to_deploy)

    print("\n✓ All deployments completed successfully!")

    # Display the environment name and generate MCP config
    core_state_path = root / "terraform" / "core" / "terraform.tfstate"
    if core_state_path.exists():
        if args.automated and (
            "lab1-tool-calling" in envs_to_deploy
            or "lab3-agentic-fleet-management" in envs_to_deploy
        ):
            setup_mcp(agent="claude")
        else:
            try:
                core_outputs = run_terraform_output(core_state_path)
                if "confluent_environment_display_name" in core_outputs:
                    print(
                        f"\nEnvironment name: {core_outputs['confluent_environment_display_name']}"
                    )
            except (OSError, ValueError, KeyError) as e:
                print(f"\n⚠ Could not read Terraform outputs: {e}")


if __name__ == "__main__":
    main()
