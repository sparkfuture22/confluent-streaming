"""
Terraform variables file (terraform.tfvars) management utilities.

Provides functions for:
- Writing terraform.tfvars files with automatic backup
- Generating formatted tfvars content for core and lab modules
- Orchestrating tfvars file creation across multiple environments
"""

import shutil
from pathlib import Path


def get_credential_value(creds: dict[str, str], key: str) -> str | None:
    """
    Get credential value, checking both TF_VAR_ prefixed and non-prefixed keys.

    Args:
        creds: Dictionary of credentials
        key: Key to look up (without TF_VAR_ prefix)

    Returns:
        Value if found, None otherwise
    """
    return creds.get(key) or creds.get(f"TF_VAR_{key}")


def write_tfvars_file(tfvars_path: Path, content: str) -> bool:
    """
    Write terraform.tfvars file with backup of existing file.

    Args:
        tfvars_path: Path to terraform.tfvars file
        content: Content to write

    Returns:
        True if successful, False otherwise
    """
    try:
        # Backup existing file
        if tfvars_path.exists():
            backup_path = tfvars_path.with_suffix(".tfvars.backup")
            shutil.copy2(tfvars_path, backup_path)

        # Ensure parent directory exists
        tfvars_path.parent.mkdir(parents=True, exist_ok=True)

        # Write new content
        with open(tfvars_path, "w") as f:
            f.write(content)

        return True
    except Exception as e:
        print(f"Error writing {tfvars_path}: {e}")
        return False


def generate_core_tfvars_content(
    cloud: str,
    region: str,
    api_key: str,
    api_secret: str,
    cloud_provider: str | None = None,
    aws_bedrock_access_key: str | None = None,
    aws_bedrock_secret_key: str | None = None,
    aws_session_token: str | None = None,
    azure_openai_endpoint: str | None = None,
    azure_openai_api_key: str | None = None,
) -> str:
    """
    Generate terraform.tfvars content for Core module.

    Args:
        cloud: Cloud provider (aws or azure)
        region: Cloud region
        api_key: Confluent Cloud API key
        api_secret: Confluent Cloud API secret
        cloud_provider: Cloud provider value for terraform variable (defaults to cloud)
        aws_bedrock_access_key: AWS Bedrock access key
        aws_bedrock_secret_key: AWS Bedrock secret key
        azure_openai_endpoint: Azure OpenAI endpoint URL
        azure_openai_api_key: Azure OpenAI API key

    Returns:
        Formatted terraform.tfvars content
    """
    # Ensure cloud provider is lowercase for terraform validation
    provider = (cloud_provider or cloud).lower()
    content = f"""# Core Infrastructure Configuration
cloud_region = "{region}"
confluent_cloud_api_key = "{api_key}"
confluent_cloud_api_secret = "{api_secret}"
cloud_provider = "{provider}"
"""

    # AWS Bedrock credentials
    if cloud == "aws" and aws_bedrock_access_key and aws_bedrock_secret_key:
        content += f'aws_bedrock_access_key = "{aws_bedrock_access_key}"\n'
        content += f'aws_bedrock_secret_key = "{aws_bedrock_secret_key}"\n'
        if aws_session_token:
            content += f'aws_session_token = "{aws_session_token}"\n'

    # Azure OpenAI credentials
    if cloud == "azure" and azure_openai_endpoint and azure_openai_api_key:
        content += f'azure_openai_endpoint_raw = "{azure_openai_endpoint}"\n'
        content += f'azure_openai_api_key = "{azure_openai_api_key}"\n'

    return content


def generate_lab1_tfvars_content(
    mcp_token: str,
    mcp_backend: str = "lambda",
    zapier_token: str = "",
    nango_mcp_gateway_endpoint: str = "",
    nango_mcp_gateway_token: str = "",
    pipedream_mcp_endpoint: str = "https://remote.mcp.pipedream.net/v3",
    pipedream_mcp_token: str = "",
    pipedream_project_id: str = "",
    pipedream_environment: str = "development",
    pipedream_external_user_id: str = "",
    pipedream_app_slug: str = "",
    pipedream_http_app_slug: str = "helper_functions",
    pipedream_email_app_slug: str = "gmail",
    custom_mcp_endpoint: str = "",
    custom_mcp_token: str = "",
) -> str:
    """
    Generate terraform.tfvars content for Lab1 module.

    Note: cloud_region is inherited from core via terraform_remote_state,
    so we don't include it here to avoid redundancy.

    Args:
        mcp_token: Lambda Remote MCP server token
        mcp_backend: Which backend to use ('lambda', 'zapier', 'nango', or 'pipedream')
        zapier_token: Zapier Remote MCP server token (when mcp_backend == 'zapier')
        nango_mcp_gateway_endpoint: Public Nango MCP gateway endpoint (when mcp_backend == 'nango')
        nango_mcp_gateway_token: Bearer token for the Nango MCP gateway (when mcp_backend == 'nango')
        pipedream_mcp_endpoint: Pipedream MCP base endpoint (when mcp_backend == 'pipedream')
        pipedream_mcp_token: Pipedream MCP access token (when mcp_backend == 'pipedream')
        pipedream_project_id: Pipedream project ID (when mcp_backend == 'pipedream')
        pipedream_environment: Pipedream environment (when mcp_backend == 'pipedream')
        pipedream_external_user_id: Pipedream external user ID (when mcp_backend == 'pipedream')
        pipedream_app_slug: Pipedream app slug (when mcp_backend == 'pipedream')
        pipedream_http_app_slug: Pipedream app slug for Lab 1 HTTP requests
        pipedream_email_app_slug: Pipedream app slug for Lab 1 email sending

    Returns:
        Formatted terraform.tfvars content
    """
    return f"""# Lab1 Configuration
mcp_backend = "{mcp_backend}"
mcp_token = "{mcp_token}"
zapier_token = "{zapier_token}"
nango_mcp_gateway_endpoint = "{nango_mcp_gateway_endpoint}"
nango_mcp_gateway_token = "{nango_mcp_gateway_token}"
pipedream_mcp_endpoint = "{pipedream_mcp_endpoint}"
pipedream_mcp_token = "{pipedream_mcp_token}"
pipedream_project_id = "{pipedream_project_id}"
pipedream_environment = "{pipedream_environment}"
pipedream_external_user_id = "{pipedream_external_user_id}"
pipedream_app_slug = "{pipedream_app_slug}"
pipedream_http_app_slug = "{pipedream_http_app_slug}"
pipedream_email_app_slug = "{pipedream_email_app_slug}"
custom_mcp_endpoint = "{custom_mcp_endpoint}"
custom_mcp_token = "{custom_mcp_token}"
"""


def generate_lab2_tfvars_content(
    mongo_conn: str, mongo_user: str, mongo_pass: str
) -> str:
    """
    Generate terraform.tfvars content for Lab2 module.

    Note: cloud_region is inherited from core via terraform_remote_state.
    MongoDB database, collection, and index settings use defaults defined
    in variables.tf, so we don't override them here.

    Args:
        mongo_conn: MongoDB connection string
        mongo_user: MongoDB username
        mongo_pass: MongoDB password

    Returns:
        Formatted terraform.tfvars content
    """
    return f"""# Lab2 Configuration
mongodb_connection_string = "{mongo_conn}"
mongodb_username = "{mongo_user}"
mongodb_password = "{mongo_pass}"
"""


def generate_lab4_tfvars_content(
    mongo_conn: str, mongo_user: str, mongo_pass: str
) -> str:
    """Generate Terraform configuration for the Lab 4 MongoDB Atlas connection."""
    return f"""# Lab4 MongoDB Atlas Configuration
mongodb_connection_string = "{mongo_conn}"
mongodb_username = "{mongo_user}"
mongodb_password = "{mongo_pass}"
"""


def generate_lab3_tfvars_content(
    mcp_token: str,
    mongo_conn: str | None = None,
    mongo_user: str | None = None,
    mongo_pass: str | None = None,
    mcp_backend: str = "lambda",
    zapier_token: str = "",
    nango_mcp_gateway_endpoint: str = "",
    nango_mcp_gateway_token: str = "",
    pipedream_mcp_endpoint: str = "https://remote.mcp.pipedream.net/v3",
    pipedream_mcp_token: str = "",
    pipedream_project_id: str = "",
    pipedream_environment: str = "development",
    pipedream_external_user_id: str = "",
    pipedream_app_slug: str = "",
    pipedream_http_app_slug: str = "helper_functions",
    pipedream_email_app_slug: str = "gmail",
    custom_mcp_endpoint: str = "",
    custom_mcp_token: str = "",
) -> str:
    """
    Generate terraform.tfvars content for Lab3 module.

    Note: cloud_region and workshop_mode are inherited from core via terraform_remote_state.
    In workshop mode, MongoDB credentials use defaults from variables.tf, so they're optional.

    Args:
        mcp_token: Lambda Remote MCP server token
        mongo_conn: MongoDB connection string (optional, for non-workshop mode)
        mongo_user: MongoDB username (optional, for non-workshop mode)
        mongo_pass: MongoDB password (optional, for non-workshop mode)
        mcp_backend: Which backend to use ('lambda', 'zapier', 'nango', or 'pipedream')
        zapier_token: Zapier Remote MCP server token (when mcp_backend == 'zapier')
        nango_mcp_gateway_endpoint: Public Nango MCP gateway endpoint (when mcp_backend == 'nango')
        nango_mcp_gateway_token: Bearer token for the Nango MCP gateway (when mcp_backend == 'nango')
        pipedream_mcp_endpoint: Pipedream MCP base endpoint (when mcp_backend == 'pipedream')
        pipedream_mcp_token: Pipedream MCP access token (when mcp_backend == 'pipedream')
        pipedream_project_id: Pipedream project ID (when mcp_backend == 'pipedream')
        pipedream_environment: Pipedream environment (when mcp_backend == 'pipedream')
        pipedream_external_user_id: Pipedream external user ID (when mcp_backend == 'pipedream')
        pipedream_app_slug: Pipedream app slug (when mcp_backend == 'pipedream')
        pipedream_http_app_slug: Pipedream app slug for HTTP requests
        pipedream_email_app_slug: Pipedream app slug for email sending

    Returns:
        Formatted terraform.tfvars content
    """
    content = f"""# Lab3 Configuration
mcp_backend = "{mcp_backend}"
mcp_token = "{mcp_token}"
zapier_token = "{zapier_token}"
nango_mcp_gateway_endpoint = "{nango_mcp_gateway_endpoint}"
nango_mcp_gateway_token = "{nango_mcp_gateway_token}"
pipedream_mcp_endpoint = "{pipedream_mcp_endpoint}"
pipedream_mcp_token = "{pipedream_mcp_token}"
pipedream_project_id = "{pipedream_project_id}"
pipedream_environment = "{pipedream_environment}"
pipedream_external_user_id = "{pipedream_external_user_id}"
pipedream_app_slug = "{pipedream_app_slug}"
pipedream_http_app_slug = "{pipedream_http_app_slug}"
pipedream_email_app_slug = "{pipedream_email_app_slug}"
custom_mcp_endpoint = "{custom_mcp_endpoint}"
custom_mcp_token = "{custom_mcp_token}"
"""

    # Add MongoDB credentials if provided (non-workshop mode)
    if mongo_conn and mongo_user and mongo_pass:
        content += f'mongodb_connection_string_lab3 = "{mongo_conn}"\n'
        content += f'mongodb_username_lab3 = "{mongo_user}"\n'
        content += f'mongodb_password_lab3 = "{mongo_pass}"\n'

    return content


def generate_azure_mcp_tfvars_content(
    resource_group_name: str,
    location: str,
    mcp_token: str,
    smtp_host: str = "",
    smtp_port: str = "587",
    smtp_username: str = "",
    smtp_password: str = "",
    smtp_from: str = "",
) -> str:
    """Generate terraform.tfvars content for the Azure-hosted MCP server module."""
    return f"""# Azure-hosted MCP Server Configuration
resource_group_name = "{resource_group_name}"
location = "{location}"
mcp_bearer_token = "{mcp_token}"
smtp_host = "{smtp_host}"
smtp_port = "{smtp_port}"
smtp_username = "{smtp_username}"
smtp_password = "{smtp_password}"
smtp_from = "{smtp_from}"
"""


def write_tfvars_for_deployment(
    root: Path, cloud: str, region: str, creds: dict[str, str], envs_to_deploy: list
) -> None:
    """
    Write terraform.tfvars files for all environments being deployed.

    Args:
        root: Project root directory
        cloud: Cloud provider (aws or azure)
        region: Cloud region
        creds: Credentials dictionary (supports both TF_VAR_ prefixed and non-prefixed keys)
        envs_to_deploy: List of environments to deploy (core, lab1-tool-calling, lab2-vector-search, lab3-agentic-fleet-management)
    """
    # Core terraform.tfvars
    if "azure-mcp-server" in envs_to_deploy:
        rg_name = (
            get_credential_value(creds, "azure_mcp_resource_group")
            or creds.get("AZURE_RESOURCE_GROUP")
            or ""
        )
        mcp_token = get_credential_value(creds, "custom_mcp_token") or ""
        azure_mcp_tfvars_path = (
            root / "terraform" / "azure-mcp-server" / "terraform.tfvars"
        )
        content = generate_azure_mcp_tfvars_content(
            rg_name,
            region or "eastus2",
            mcp_token,
            get_credential_value(creds, "azure_mcp_smtp_host") or "",
            get_credential_value(creds, "azure_mcp_smtp_port") or "587",
            get_credential_value(creds, "azure_mcp_smtp_username") or "",
            get_credential_value(creds, "azure_mcp_smtp_password") or "",
            get_credential_value(creds, "azure_mcp_smtp_from") or "",
        )
        if write_tfvars_file(azure_mcp_tfvars_path, content):
            print(f"✓ Wrote {azure_mcp_tfvars_path}")

    # Core terraform.tfvars
    if "core" in envs_to_deploy:
        api_key = get_credential_value(creds, "confluent_cloud_api_key")
        api_secret = get_credential_value(creds, "confluent_cloud_api_secret")

        aws_bedrock_access_key = (
            get_credential_value(creds, "aws_bedrock_access_key")
            if cloud == "aws"
            else None
        )
        aws_bedrock_secret_key = (
            get_credential_value(creds, "aws_bedrock_secret_key")
            if cloud == "aws"
            else None
        )
        aws_session_token = (
            get_credential_value(creds, "aws_session_token") if cloud == "aws" else None
        )
        azure_openai_endpoint = (
            (
                get_credential_value(creds, "azure_openai_endpoint_raw")
                or get_credential_value(creds, "azure_openai_endpoint")
            )
            if cloud == "azure"
            else None
        )
        azure_openai_api_key = (
            get_credential_value(creds, "azure_openai_api_key")
            if cloud == "azure"
            else None
        )

        if api_key and api_secret:
            core_tfvars_path = root / "terraform" / "core" / "terraform.tfvars"
            content = generate_core_tfvars_content(
                cloud,
                region,
                api_key,
                api_secret,
                cloud_provider=cloud,
                aws_bedrock_access_key=aws_bedrock_access_key,
                aws_bedrock_secret_key=aws_bedrock_secret_key,
                aws_session_token=aws_session_token,
                azure_openai_endpoint=azure_openai_endpoint,
                azure_openai_api_key=azure_openai_api_key,
            )
            if write_tfvars_file(core_tfvars_path, content):
                print(f"✓ Wrote {core_tfvars_path}")

    # Lab1 terraform.tfvars
    if "lab1-tool-calling" in envs_to_deploy:
        mcp_token = get_credential_value(creds, "mcp_token") or ""
        zapier_token = get_credential_value(creds, "zapier_token") or ""
        nango_endpoint = get_credential_value(creds, "nango_mcp_gateway_endpoint") or ""
        nango_token = get_credential_value(creds, "nango_mcp_gateway_token") or ""
        pipedream_endpoint = (
            get_credential_value(creds, "pipedream_mcp_endpoint")
            or "https://remote.mcp.pipedream.net/v3"
        )
        pipedream_token = get_credential_value(creds, "pipedream_mcp_token") or ""
        pipedream_project_id = get_credential_value(creds, "pipedream_project_id") or ""
        pipedream_environment = (
            get_credential_value(creds, "pipedream_environment") or "development"
        )
        pipedream_external_user_id = (
            get_credential_value(creds, "pipedream_external_user_id") or ""
        )
        pipedream_app_slug = get_credential_value(creds, "pipedream_app_slug") or ""
        pipedream_http_app_slug = (
            get_credential_value(creds, "pipedream_http_app_slug") or "helper_functions"
        )
        pipedream_email_app_slug = (
            get_credential_value(creds, "pipedream_email_app_slug") or "gmail"
        )
        custom_endpoint = get_credential_value(creds, "custom_mcp_endpoint") or ""
        custom_token = get_credential_value(creds, "custom_mcp_token") or ""
        mcp_backend = (get_credential_value(creds, "mcp_backend") or "lambda").lower()
        active_token = (
            zapier_token
            if mcp_backend == "zapier"
            else nango_token
            if mcp_backend == "nango"
            else pipedream_token
            if mcp_backend == "pipedream"
            else custom_token
            if mcp_backend in ("custom", "azure-mcp")
            else mcp_token
        )
        if active_token:
            lab1_tfvars_path = (
                root / "terraform" / "lab1-tool-calling" / "terraform.tfvars"
            )
            content = generate_lab1_tfvars_content(
                mcp_token,
                mcp_backend,
                zapier_token,
                nango_endpoint,
                nango_token,
                pipedream_endpoint,
                pipedream_token,
                pipedream_project_id,
                pipedream_environment,
                pipedream_external_user_id,
                pipedream_app_slug,
                pipedream_http_app_slug,
                pipedream_email_app_slug,
                custom_endpoint,
                custom_token,
            )
            if write_tfvars_file(lab1_tfvars_path, content):
                print(f"✓ Wrote {lab1_tfvars_path}")

    # Lab2 terraform.tfvars
    if "lab2-vector-search" in envs_to_deploy:
        mongo_conn = get_credential_value(creds, "mongodb_connection_string")
        mongo_user = get_credential_value(creds, "mongodb_username")
        mongo_pass = get_credential_value(creds, "mongodb_password")

        if mongo_conn and mongo_user and mongo_pass:
            lab2_tfvars_path = (
                root / "terraform" / "lab2-vector-search" / "terraform.tfvars"
            )
            content = generate_lab2_tfvars_content(mongo_conn, mongo_user, mongo_pass)
            if write_tfvars_file(lab2_tfvars_path, content):
                print(f"✓ Wrote {lab2_tfvars_path}")

    # Lab4 terraform.tfvars always receives an Atlas target: use custom shared
    # credentials when supplied, otherwise use the provider-independent workshop Atlas.
    if "lab4-pubsec-fraud-agents" in envs_to_deploy:
        mongo_conn = get_credential_value(creds, "mongodb_connection_string")
        mongo_user = get_credential_value(creds, "mongodb_username")
        mongo_pass = get_credential_value(creds, "mongodb_password")
        supplied = (mongo_conn, mongo_user, mongo_pass)
        if any(supplied) and not all(supplied):
            raise ValueError(
                "Lab 4 MongoDB credentials must include connection string, "
                "username, and password."
            )
        if not all(supplied):
            from scripts.common.test_mongodb_credentials import WORKSHOP_MONGODB

            workshop_credentials = WORKSHOP_MONGODB.get("lab4", {}).get(cloud)
            if not workshop_credentials:
                raise ValueError(
                    f"No Lab 4 MongoDB Atlas workshop configuration for {cloud!r}."
                )
            mongo_conn = workshop_credentials["connection_string"]
            mongo_user = workshop_credentials["username"]
            mongo_pass = workshop_credentials["password"]

        lab4_tfvars_path = (
            root / "terraform" / "lab4-pubsec-fraud-agents" / "terraform.tfvars"
        )
        content = generate_lab4_tfvars_content(mongo_conn, mongo_user, mongo_pass)
        if write_tfvars_file(lab4_tfvars_path, content):
            print(f"✓ Wrote {lab4_tfvars_path}")

    # Lab3 terraform.tfvars
    if "lab3-agentic-fleet-management" in envs_to_deploy:
        mcp_token = get_credential_value(creds, "mcp_token") or ""
        zapier_token = get_credential_value(creds, "zapier_token") or ""
        nango_endpoint = get_credential_value(creds, "nango_mcp_gateway_endpoint") or ""
        nango_token = get_credential_value(creds, "nango_mcp_gateway_token") or ""
        pipedream_endpoint = (
            get_credential_value(creds, "pipedream_mcp_endpoint")
            or "https://remote.mcp.pipedream.net/v3"
        )
        pipedream_token = get_credential_value(creds, "pipedream_mcp_token") or ""
        pipedream_project_id = get_credential_value(creds, "pipedream_project_id") or ""
        pipedream_environment = (
            get_credential_value(creds, "pipedream_environment") or "development"
        )
        pipedream_external_user_id = (
            get_credential_value(creds, "pipedream_external_user_id") or ""
        )
        pipedream_app_slug = get_credential_value(creds, "pipedream_app_slug") or ""
        pipedream_http_app_slug = (
            get_credential_value(creds, "pipedream_http_app_slug") or "helper_functions"
        )
        pipedream_email_app_slug = (
            get_credential_value(creds, "pipedream_email_app_slug") or "gmail"
        )
        custom_endpoint = get_credential_value(creds, "custom_mcp_endpoint") or ""
        custom_token = get_credential_value(creds, "custom_mcp_token") or ""
        mcp_backend = (get_credential_value(creds, "mcp_backend") or "lambda").lower()
        active_token = (
            zapier_token
            if mcp_backend == "zapier"
            else nango_token
            if mcp_backend == "nango"
            else pipedream_token
            if mcp_backend == "pipedream"
            else custom_token
            if mcp_backend in ("custom", "azure-mcp")
            else mcp_token
        )

        # MongoDB credentials are optional (uses terraform defaults)
        mongo_conn = get_credential_value(creds, "mongodb_connection_string")
        mongo_user = get_credential_value(creds, "mongodb_username")
        mongo_pass = get_credential_value(creds, "mongodb_password")

        if active_token:
            lab3_tfvars_path = (
                root
                / "terraform"
                / "lab3-agentic-fleet-management"
                / "terraform.tfvars"
            )
            content = generate_lab3_tfvars_content(
                mcp_token,
                mongo_conn,
                mongo_user,
                mongo_pass,
                mcp_backend,
                zapier_token,
                nango_endpoint,
                nango_token,
                pipedream_endpoint,
                pipedream_token,
                pipedream_project_id,
                pipedream_environment,
                pipedream_external_user_id,
                pipedream_app_slug,
                pipedream_http_app_slug,
                pipedream_email_app_slug,
                custom_endpoint,
                custom_token,
            )
            if write_tfvars_file(lab3_tfvars_path, content):
                print(f"✓ Wrote {lab3_tfvars_path}")
