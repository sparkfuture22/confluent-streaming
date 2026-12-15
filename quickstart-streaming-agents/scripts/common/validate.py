#!/usr/bin/env python3
"""
Validate MongoDB and Remote MCP configurations before deployment.

Performs soft validation checks to ensure MongoDB Atlas and the Remote MCP Server
are configured correctly. Never fails deployment - only warns users of potential issues.

Usage:
    uv run validate              # Auto-detect which services to validate
    uv run validate mongodb      # Validate MongoDB only
    uv run validate mcp          # Validate Remote MCP only
    uv run validate --verbose    # Show detailed logging
"""

import argparse
import json as _json
import sys
import urllib.error
import urllib.parse
import urllib.request

try:
    from pymongo import MongoClient
    from pymongo.errors import ConnectionFailure, OperationFailure

    PYMONGO_AVAILABLE = True
except ImportError:
    PYMONGO_AVAILABLE = False

from dotenv import dotenv_values

from .logging_utils import setup_logging
from .terraform import get_project_root


def colorize(text: str, color: str) -> str:
    """
    Add ANSI color codes to text.

    Args:
        text: Text to colorize
        color: Color name (green, red, yellow, reset)

    Returns:
        Colorized text string
    """
    colors = {
        "green": "\033[92m",
        "red": "\033[91m",
        "yellow": "\033[93m",
        "reset": "\033[0m",
    }
    return f"{colors.get(color, '')}{text}{colors['reset']}"


def verify_vector_search_index(
    collection,
    expected_name: str = "vector_index",
    expected_dims: int = 1536,
    expected_similarity: str = "cosine",
    expected_path: str = "embedding",
) -> tuple[bool, list[str]]:
    """
    Verify Atlas Vector Search index exists and is properly configured.

    Uses PyMongo's list_search_indexes() to check the index configuration.

    Args:
        collection: PyMongo collection object
        expected_name: Expected index name
        expected_dims: Expected number of dimensions
        expected_similarity: Expected similarity function
        expected_path: Expected vector field path

    Returns:
        Tuple of (success, list_of_messages)
    """
    messages = []

    try:
        # List all search indexes
        indexes = list(collection.list_search_indexes())

        # Find the vector index
        vector_index = None
        for idx in indexes:
            if idx.get("name") == expected_name:
                vector_index = idx
                break

        if not vector_index:
            available = [idx.get("name") for idx in indexes if idx.get("name")]
            if available:
                messages.append(
                    colorize(f"✗ Vector index '{expected_name}' not found", "red")
                )
                messages.append(f"   Available indexes: {', '.join(available)}")
            else:
                messages.append(
                    colorize(
                        f"✗ Vector index '{expected_name}' not found (no search indexes exist)",
                        "red",
                    )
                )
            messages.append(
                "   → Create index (step 7): assets/pre-setup/MongoDB-Setup.md#step-7"
            )
            return False, messages

        # Check type
        index_type = vector_index.get("type")
        if index_type != "vectorSearch":
            messages.append(
                colorize(
                    f"✗ Index type is '{index_type}', expected 'vectorSearch'", "red"
                )
            )
            messages.append(
                "   → Recreate as vector search index (step 7): assets/pre-setup/MongoDB-Setup.md#step-7"
            )
            return False, messages

        # Check status
        status = vector_index.get("status")
        if status != "READY":
            if status in ["PENDING", "BUILDING"]:
                messages.append(
                    colorize(
                        f"⚠️  Index status is '{status}' - index is still being built",
                        "yellow",
                    )
                )
                messages.append(
                    "   This is normal for new indexes. Wait a few minutes and try again."
                )
                return True, messages  # Don't fail for pending/building
            else:
                messages.append(
                    colorize(f"✗ Index status is '{status}', expected 'READY'", "red")
                )
                messages.append(
                    "   → Check index in MongoDB Atlas UI and recreate if needed (step 7)"
                )
                messages.append("      assets/pre-setup/MongoDB-Setup.md#step-7")
                return False, messages

        # Check configuration
        definition = vector_index.get("latestDefinition", {})
        fields = definition.get("fields", [])

        # Find vector field
        vector_field = None
        for field in fields:
            if field.get("type") == "vector":
                vector_field = field
                break

        if not vector_field:
            messages.append(
                colorize("✗ No vector field found in index definition", "red")
            )
            messages.append(
                "   → Configure vector field (step 8): assets/pre-setup/MongoDB-Setup.md#step-8"
            )
            return False, messages

        # Verify vector field configuration
        issues = []
        actual_path = vector_field.get("path")
        actual_dims = vector_field.get("numDimensions")
        actual_similarity = vector_field.get("similarity")

        if actual_path != expected_path:
            issues.append(f"field path is '{actual_path}', expected '{expected_path}'")
        if actual_dims != expected_dims:
            issues.append(f"dimensions are {actual_dims}, expected {expected_dims}")
        if actual_similarity != expected_similarity:
            issues.append(
                f"similarity is '{actual_similarity}', expected '{expected_similarity}'"
            )

        if issues:
            messages.append(colorize("✗ Vector index configuration issues:", "red"))
            for issue in issues:
                messages.append(f"   • {issue}")
            messages.append(
                "   → Fix configuration (step 8): assets/pre-setup/MongoDB-Setup.md#step-8"
            )
            return False, messages

        # All checks passed
        messages.append(
            colorize(
                f"✓ Vector Search index '{expected_name}' is properly configured",
                "green",
            )
        )
        messages.append(f"   • Type: {index_type}, Status: {status}")
        messages.append(
            f"   • Field: {actual_path}, Dimensions: {actual_dims}, Similarity: {actual_similarity}"
        )
        return True, messages

    except Exception as e:
        messages.append(
            colorize(f"⚠️  Error checking vector search index: {e}", "yellow")
        )
        messages.append("   → Verify index manually in MongoDB Atlas UI (step 7-8)")
        messages.append("      assets/pre-setup/MongoDB-Setup.md#step-7")
        return False, messages


def validate_mongodb(
    connection_string: str,
    username: str,
    password: str,
    database: str = "vector_search",
    collection: str = "documents_lab2",
    index_name: str = "vector_index",
) -> tuple[bool, list[str]]:
    """
    Validate MongoDB Atlas configuration.

    Checks:
    - Connection string is valid and can connect
    - Database exists
    - Collection exists
    - Vector search index exists with correct configuration

    Args:
        connection_string: MongoDB connection string
        username: MongoDB username
        password: MongoDB password
        database: Database name (default: vector_search)
        collection: Collection name (default: documents_lab2)
        index_name: Vector search index name (default: vector_index)

    Returns:
        Tuple of (all_checks_passed, list_of_messages)
    """
    messages = []
    all_passed = True

    if not PYMONGO_AVAILABLE:
        messages.append("⚠️  WARNING: pymongo not installed - cannot validate MongoDB")
        messages.append("   Install with: pip install pymongo")
        return False, messages

    try:
        # Build connection URI
        if username and password:
            if "mongodb+srv://" in connection_string:
                uri = connection_string.replace(
                    "mongodb+srv://", f"mongodb+srv://{username}:{password}@"
                )
            else:
                uri = connection_string.replace(
                    "mongodb://", f"mongodb://{username}:{password}@"
                )
        else:
            uri = connection_string

        # Connect to MongoDB
        client = MongoClient(uri, serverSelectionTimeoutMS=10000)

        # Test connection and credentials
        try:
            client.admin.command("ping")
            messages.append(colorize("✓ Successfully connected to MongoDB", "green"))
        except Exception as e:
            messages.append(colorize(f"✗ Failed to connect to MongoDB: {e}", "red"))
            messages.append(
                "   → Check connection string (step 5): assets/pre-setup/MongoDB-Setup.md#step-5"
            )
            messages.append(
                "   → Check username/password (step 4): assets/pre-setup/MongoDB-Setup.md#step-4"
            )
            messages.append(
                "   → Check network access allows 0.0.0.0/0 (step 6): assets/pre-setup/MongoDB-Setup.md#step-6"
            )
            all_passed = False
            client.close()
            return all_passed, messages

        # Check database exists
        db_list = client.list_database_names()
        if database in db_list:
            messages.append(colorize(f"✓ Database '{database}' exists", "green"))
        else:
            messages.append(colorize(f"✗ Database '{database}' not found", "red"))
            messages.append(
                "   → Create database (step 7): assets/pre-setup/MongoDB-Setup.md#step-7"
            )
            all_passed = False

        # Check collection exists
        db = client[database]
        coll_list = db.list_collection_names()
        if collection in coll_list:
            messages.append(colorize(f"✓ Collection '{collection}' exists", "green"))
        else:
            messages.append(colorize(f"✗ Collection '{collection}' not found", "red"))
            messages.append(
                "   → Create collection (step 7): assets/pre-setup/MongoDB-Setup.md#step-7"
            )
            all_passed = False

        # Check Atlas Vector Search index using PyMongo's list_search_indexes()
        coll = db[collection]
        index_passed, index_messages = verify_vector_search_index(coll, index_name)

        for msg in index_messages:
            messages.append(msg)

        if not index_passed:
            all_passed = False

        client.close()

    except ConnectionFailure as e:
        messages.append(colorize(f"✗ MongoDB connection failed: {e}", "red"))
        messages.append(
            "   → Check connection string (step 5): assets/pre-setup/MongoDB-Setup.md#step-5"
        )
        messages.append(
            "   → Check network access (step 6): assets/pre-setup/MongoDB-Setup.md#step-6"
        )
        all_passed = False
    except OperationFailure as e:
        messages.append(colorize(f"✗ MongoDB operation failed: {e}", "red"))
        messages.append(
            "   → Check username/password (step 4): assets/pre-setup/MongoDB-Setup.md#step-4"
        )
        all_passed = False
    except Exception as e:
        messages.append(colorize(f"✗ Unexpected MongoDB error: {e}", "red"))
        all_passed = False

    return all_passed, messages


def validate_aws_bedrock_credentials(
    access_key: str, secret_key: str, session_token: str = ""
) -> tuple[bool, list[str]]:
    """
    Validate AWS Bedrock credential format (advisory only).

    Checks:
    - Access key format (AKIA for permanent, ASIA for temporary/session credentials)
    - Secret key format (should be ~40 chars base64-like)
    - Session token is provided when using temporary credentials (ASIA)

    Args:
        access_key: AWS access key ID
        secret_key: AWS secret access key
        session_token: AWS session token (required for temporary credentials)

    Returns:
        Tuple of (all_checks_passed, list_of_messages)
    """
    messages = []
    all_passed = True

    # Check access key format
    if not access_key:
        messages.append(colorize("⚠️  Warning: AWS access key is empty", "yellow"))
        all_passed = False
    elif not (access_key.startswith("AKIA") or access_key.startswith("ASIA")):
        messages.append(
            colorize(
                "⚠️  Warning: AWS access key should start with 'AKIA' (permanent) or 'ASIA' (temporary)",
                "yellow",
            )
        )
        messages.append("   → Verify this is a valid IAM access key")
        all_passed = False
    elif len(access_key) != 20:
        messages.append(
            colorize(
                f"⚠️  Warning: AWS access key should be 20 characters (found {len(access_key)})",
                "yellow",
            )
        )
        messages.append("   → Verify this is a valid IAM access key")
        all_passed = False
    elif access_key.startswith("ASIA") and not session_token:
        messages.append(
            colorize(
                "⚠️  Warning: Temporary credentials (ASIA) require a session token",
                "yellow",
            )
        )
        messages.append(
            "   → Provide AWS_SESSION_TOKEN along with access key and secret key"
        )
        all_passed = False
    else:
        key_type = "temporary" if access_key.startswith("ASIA") else "permanent"
        messages.append(
            colorize(
                f"✓ AWS access key format looks valid ({key_type} credentials)", "green"
            )
        )

    # Check secret key format
    if not secret_key:
        messages.append(colorize("⚠️  Warning: AWS secret key is empty", "yellow"))
        all_passed = False
    elif len(secret_key) != 40:
        messages.append(
            colorize(
                f"⚠️  Warning: AWS secret key should be 40 characters (found {len(secret_key)})",
                "yellow",
            )
        )
        messages.append("   → Verify this is a valid IAM secret key")
        all_passed = False
    elif not all(c.isalnum() or c in "+/=" for c in secret_key):
        messages.append(
            colorize(
                "⚠️  Warning: AWS secret key contains unexpected characters", "yellow"
            )
        )
        messages.append("   → Should only contain alphanumeric, +, /, and = characters")
        all_passed = False
    else:
        messages.append(colorize("✓ AWS secret key format looks valid", "green"))

    return all_passed, messages


def validate_azure_openai_credentials(
    endpoint: str, api_key: str
) -> tuple[bool, list[str]]:
    """
    Validate Azure OpenAI credential format (advisory only).

    Checks:
    - Endpoint URL format (should be https://[name].openai.azure.com/)
    - API key format (84 chars modern format or 32 chars legacy format)

    Args:
        endpoint: Azure OpenAI endpoint URL
        api_key: Azure OpenAI API key

    Returns:
        Tuple of (all_checks_passed, list_of_messages)
    """
    messages = []
    all_passed = True

    # Check endpoint format
    if not endpoint:
        messages.append(
            colorize("⚠️  Warning: Azure OpenAI endpoint is empty", "yellow")
        )
        all_passed = False
    elif not endpoint.startswith("https://"):
        messages.append(
            colorize(
                "⚠️  Warning: Azure OpenAI endpoint should start with 'https://'",
                "yellow",
            )
        )
        messages.append(f"   → Current: {endpoint}")
        all_passed = False
    elif ".openai.azure.com" not in endpoint:
        messages.append(
            colorize(
                "⚠️  Warning: Azure OpenAI endpoint should contain '.openai.azure.com'",
                "yellow",
            )
        )
        messages.append(f"   → Current: {endpoint}")
        messages.append("   → Expected format: https://[name].openai.azure.com/")
        all_passed = False
    else:
        messages.append(colorize("✓ Azure OpenAI endpoint format looks valid", "green"))

    # Check API key format
    # Modern Azure OpenAI keys are 84 characters (base64-like)
    # Legacy keys were 32 characters (hex)
    if not api_key:
        messages.append(colorize("⚠️  Warning: Azure OpenAI API key is empty", "yellow"))
        all_passed = False
    elif len(api_key) == 84:
        # Modern format: 84 characters, alphanumeric + some special chars
        if all(c.isalnum() for c in api_key):
            messages.append(
                colorize(
                    "✓ Azure OpenAI API key format looks valid (modern format)", "green"
                )
            )
        else:
            messages.append(
                colorize(
                    "⚠️  Warning: Azure OpenAI API key contains unexpected characters",
                    "yellow",
                )
            )
            messages.append("   → Should only contain alphanumeric characters")
            all_passed = False
    elif len(api_key) == 32:
        # Legacy format: 32 characters, hex only
        if all(c in "0123456789abcdefABCDEF" for c in api_key):
            messages.append(
                colorize(
                    "✓ Azure OpenAI API key format looks valid (legacy format)", "green"
                )
            )
        else:
            messages.append(
                colorize(
                    "⚠️  Warning: Azure OpenAI API key should only contain hex characters (0-9, a-f)",
                    "yellow",
                )
            )
            messages.append("   → Verify this is a valid Azure OpenAI API key")
            all_passed = False
    else:
        messages.append(
            colorize(
                f"⚠️  Warning: Azure OpenAI API key length is {len(api_key)} (expected 84 or 32)",
                "yellow",
            )
        )
        messages.append("   → Modern keys are 84 chars, legacy keys are 32 chars")
        messages.append("   → Verify this is a valid Azure OpenAI API key")
        all_passed = False

    return all_passed, messages


def validate_mcp_lambda(token: str) -> tuple[bool, list[str]]:
    """
    Validate Remote MCP Server (Lambda) configuration with Streamable HTTP.

    Checks:
    - Token format is valid (non-empty, reasonable length)
    - Endpoint is reachable with token authentication
    - tools/list returns at least one tool

    Args:
        token: Remote MCP server bearer token

    Returns:
        Tuple of (all_checks_passed, list_of_messages)
    """
    messages = []
    all_passed = True

    # Check token format
    if not token or len(token) < 10:
        messages.append(
            colorize("⚠️  Warning: Token appears to be invalid or too short", "yellow")
        )
        all_passed = False
    else:
        messages.append(colorize("✓ Token format looks valid", "green"))

    # Check endpoint reachability via tools/list
    endpoint = "https://z04yuqut2a.execute-api.us-east-1.amazonaws.com/mcp"
    try:
        payload = _json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        ).encode()
        req = urllib.request.Request(endpoint, data=payload, method="POST")
        req.add_header("Authorization", f"Bearer {token}")
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json, text/event-stream")

        with urllib.request.urlopen(req, timeout=10) as response:
            status_code = response.getcode()
            content_type = response.headers.get("content-type", "")
            body = response.read().decode()

            if status_code == 200:
                try:
                    data = _json.loads(body)
                    tools = data.get("result", {}).get("tools", [])
                    tool_names = [t.get("name") for t in tools]
                    messages.append(
                        colorize(
                            f"✓ Remote MCP endpoint reachable, {len(tools)} tool(s) available",
                            "green",
                        )
                    )
                    if tool_names:
                        messages.append(f"   Tools: {', '.join(tool_names)}")
                except Exception:
                    messages.append(
                        colorize(
                            "✓ Remote MCP endpoint reachable (response: 200)", "green"
                        )
                    )
            else:
                messages.append(
                    colorize(
                        f"⚠️  Warning: Unexpected status code: {status_code}", "yellow"
                    )
                )
                all_passed = False

    except urllib.error.HTTPError as e:
        if e.code == 401:
            messages.append(
                colorize("✗ Authentication failed (401 Unauthorized)", "red")
            )
            messages.append("   → Verify TF_VAR_mcp_token in credentials.env")
        else:
            messages.append(
                colorize(f"✗ HTTP error accessing endpoint: {e.code} {e.reason}", "red")
            )
        all_passed = False
    except urllib.error.URLError as e:
        messages.append(colorize(f"✗ Cannot reach endpoint: {e.reason}", "red"))
        messages.append("   → Check network connectivity")
        all_passed = False
    except TimeoutError:
        messages.append(colorize("✗ Timeout connecting to endpoint", "red"))
        messages.append("   → Check network connectivity")
        all_passed = False
    except Exception as e:
        messages.append(
            colorize(f"✗ Unexpected error validating Remote MCP token: {e}", "red")
        )
        all_passed = False

    return all_passed, messages


def validate_zapier(token: str) -> tuple[bool, list[str]]:
    """
    Validate Zapier MCP Server configuration with Streamable HTTP.

    Checks:
    - Token format is valid (non-empty, reasonable length)
    - Endpoint is reachable with token authentication
    - Connection uses Streamable HTTP transport

    Args:
        token: Zapier MCP authentication token

    Returns:
        Tuple of (all_checks_passed, list_of_messages)
    """
    messages = []
    all_passed = True

    # Check token format
    if not token or len(token) < 50:
        messages.append(
            colorize("⚠️  Warning: Token appears to be invalid or too short", "yellow")
        )
        messages.append(
            "   → Check token (step 4): assets/pre-setup/Zapier-Setup.md#step-4"
        )
        all_passed = False
    else:
        messages.append(colorize("✓ Token format looks valid", "green"))

    # Check endpoint reachability with token authentication
    endpoint = "https://mcp.zapier.com/api/v1/connect"
    try:
        req = urllib.request.Request(endpoint)
        req.add_header("Authorization", f"Bearer {token}")
        req.add_header("Accept", "text/event-stream")

        with urllib.request.urlopen(req, timeout=10) as response:
            # Check if the connection is successful
            status_code = response.getcode()

            if status_code == 200:
                messages.append(
                    colorize(
                        "✓ Streamable HTTP endpoint is reachable with token", "green"
                    )
                )
                messages.append(
                    "   ℹ️  Please verify these tools are enabled in your MCP server:"
                )
                messages.append("      - webhooks_by_zapier_get")
                messages.append("      - webhooks_by_zapier_custom_request")
                messages.append("      - gmail_send_email")
                messages.append(
                    "   → Verify tools (step 3): assets/pre-setup/Zapier-Setup.md#step-3"
                )
            else:
                messages.append(
                    colorize(
                        f"⚠️  Warning: Unexpected status code: {status_code}", "yellow"
                    )
                )
                messages.append(
                    "   Endpoint is reachable but may not be configured correctly"
                )
                messages.append(
                    "   → Check MCP server setup (step 2): assets/pre-setup/Zapier-Setup.md#step-2"
                )
                all_passed = False

    except urllib.error.HTTPError as e:
        if e.code == 401:
            messages.append(
                colorize("✗ Authentication failed (401 Unauthorized)", "red")
            )
            messages.append(
                "   → Check token (step 4): assets/pre-setup/Zapier-Setup.md#step-4"
            )
        elif e.code == 404:
            messages.append(colorize("✗ Endpoint not found (404)", "red"))
            messages.append(
                "   → Verify MCP server is created (step 2): assets/pre-setup/Zapier-Setup.md#step-2"
            )
        else:
            messages.append(
                colorize(f"✗ HTTP error accessing endpoint: {e.code} {e.reason}", "red")
            )
            messages.append(
                "   → Check MCP server setup (step 2): assets/pre-setup/Zapier-Setup.md#step-2"
            )
        all_passed = False
    except urllib.error.URLError as e:
        messages.append(colorize(f"✗ Cannot reach endpoint: {e.reason}", "red"))
        messages.append("   → Check network connectivity")
        messages.append(
            "   → Verify MCP server is created (step 2): assets/pre-setup/Zapier-Setup.md#step-2"
        )
        all_passed = False
    except TimeoutError:
        messages.append(colorize("✗ Timeout connecting to endpoint", "red"))
        messages.append("   → Check network connectivity")
        all_passed = False
    except Exception as e:
        messages.append(
            colorize(f"✗ Unexpected error validating Zapier token: {e}", "red")
        )
        all_passed = False

    return all_passed, messages


def validate_nango_gateway(endpoint: str, token: str) -> tuple[bool, list[str]]:
    """
    Validate a Nango MCP gateway configuration with Streamable HTTP.

    Confluent Cloud MCP connections do not currently support the extra static
    headers required by Nango's hosted MCP endpoint. This check expects a gateway
    that accepts bearer auth from Confluent and injects the Nango headers upstream.
    """
    import json as _json

    messages = []
    all_passed = True

    if not endpoint or not endpoint.startswith("https://"):
        messages.append(
            colorize("✗ Nango gateway endpoint must be a public https:// URL", "red")
        )
        messages.append(
            "   → See assets/pre-setup/Nango-Setup.md#pattern-b-header-injecting-mcp-gateway"
        )
        all_passed = False
    else:
        messages.append(
            colorize("✓ Nango gateway endpoint format looks valid", "green")
        )

    if not token or len(token) < 10:
        messages.append(
            colorize(
                "⚠️  Warning: Nango gateway token appears to be invalid or too short",
                "yellow",
            )
        )
        all_passed = False
    else:
        messages.append(colorize("✓ Nango gateway token format looks valid", "green"))

    if not all_passed:
        return all_passed, messages

    try:
        payload = _json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        ).encode()
        req = urllib.request.Request(endpoint, data=payload, method="POST")
        req.add_header("Authorization", f"Bearer {token}")
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json, text/event-stream")

        with urllib.request.urlopen(req, timeout=10) as response:
            status_code = response.getcode()
            content_type = response.headers.get("content-type", "")
            body = response.read().decode()

            if status_code == 200:
                try:
                    data = _json.loads(body)
                    tools = data.get("result", {}).get("tools", [])
                    tool_names = [t.get("name") for t in tools]
                    messages.append(
                        colorize(
                            f"✓ Nango MCP gateway reachable, {len(tools)} tool(s) available",
                            "green",
                        )
                    )
                    if tool_names:
                        messages.append(f"   Tools: {', '.join(tool_names)}")
                except Exception:
                    messages.append(
                        colorize(
                            "✓ Nango MCP gateway reachable (response: 200)", "green"
                        )
                    )
            else:
                messages.append(
                    colorize(
                        f"⚠️  Warning: Unexpected status code: {status_code}", "yellow"
                    )
                )
                all_passed = False
    except urllib.error.HTTPError as e:
        if e.code == 401:
            messages.append(
                colorize("✗ Authentication failed (401 Unauthorized)", "red")
            )
            messages.append(
                "   → Verify TF_VAR_nango_mcp_gateway_token in credentials.env"
            )
        else:
            messages.append(
                colorize(
                    f"✗ HTTP error accessing Nango gateway: {e.code} {e.reason}", "red"
                )
            )
        all_passed = False
    except urllib.error.URLError as e:
        messages.append(colorize(f"✗ Cannot reach Nango gateway: {e.reason}", "red"))
        messages.append(
            "   → Check that the gateway is deployed and publicly reachable from Confluent Cloud"
        )
        all_passed = False
    except TimeoutError:
        messages.append(colorize("✗ Timeout connecting to Nango gateway", "red"))
        all_passed = False
    except Exception as e:
        messages.append(
            colorize(f"✗ Unexpected error validating Nango gateway: {e}", "red")
        )
        all_passed = False

    return all_passed, messages


def validate_custom_mcp(
    endpoint: str,
    token: str,
    expected_tools: list[str] | None = None,
) -> tuple[bool, list[str]]:
    """Validate a bearer-authenticated Streamable HTTP MCP endpoint."""
    messages = []
    all_passed = True

    if not endpoint or not endpoint.startswith("https://"):
        messages.append(colorize("✗ Custom MCP endpoint must be a public https:// URL", "red"))
        all_passed = False
    else:
        messages.append(colorize("✓ Custom MCP endpoint format looks valid", "green"))

    if not token or len(token) < 10:
        messages.append(colorize("⚠️  Warning: Custom MCP token appears invalid or too short", "yellow"))
        all_passed = False
    else:
        messages.append(colorize("✓ Custom MCP token format looks valid", "green"))

    if not all_passed:
        return all_passed, messages

    try:
        payload = _json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        ).encode()
        req = urllib.request.Request(endpoint, data=payload, method="POST")
        req.add_header("Authorization", f"Bearer {token}")
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json, text/event-stream")

        with urllib.request.urlopen(req, timeout=10) as response:
            status_code = response.getcode()
            content_type = response.headers.get("content-type", "")
            body = response.read().decode()

        if status_code == 200:
            tool_names = _extract_mcp_tools_from_response(body, content_type)
            if tool_names:
                messages.append(
                    colorize(
                        f"✓ Custom MCP endpoint reachable, {len(tool_names)} tool(s) available",
                        "green",
                    )
                )
                messages.append(f"   Tools: {', '.join(tool_names)}")
                if expected_tools:
                    missing_tools = [
                        tool for tool in expected_tools if tool not in tool_names
                    ]
                    if missing_tools:
                        messages.append(
                            colorize(
                                "✗ Missing expected custom MCP tool(s): "
                                + ", ".join(missing_tools),
                                "red",
                            )
                        )
                        all_passed = False
            else:
                messages.append(colorize("✓ Custom MCP endpoint reachable (response: 200)", "green"))
        else:
            messages.append(colorize(f"⚠️  Warning: Unexpected status code: {status_code}", "yellow"))
            all_passed = False
    except urllib.error.HTTPError as e:
        if e.code == 401:
            messages.append(colorize("✗ Authentication failed (401 Unauthorized)", "red"))
            messages.append("   → Verify TF_VAR_custom_mcp_token in credentials.env")
        else:
            messages.append(colorize(f"✗ HTTP error accessing custom MCP: {e.code} {e.reason}", "red"))
        all_passed = False
    except urllib.error.URLError as e:
        messages.append(colorize(f"✗ Cannot reach custom MCP endpoint: {e.reason}", "red"))
        all_passed = False
    except TimeoutError:
        messages.append(colorize("✗ Timeout connecting to custom MCP endpoint", "red"))
        all_passed = False
    except Exception as e:
        messages.append(colorize(f"✗ Unexpected error validating custom MCP: {e}", "red"))
        all_passed = False

    return all_passed, messages


def build_pipedream_mcp_url(
    endpoint: str,
    project_id: str,
    environment: str,
    external_user_id: str,
    app_slug: str,
) -> str:
    """Build the Pipedream developer MCP URL using required query parameters."""
    query = urllib.parse.urlencode(
        {
            "projectId": project_id,
            "environment": environment,
            "externalUserId": external_user_id,
            "app": app_slug,
        }
    )
    separator = "&" if "?" in endpoint else "?"
    return f"{endpoint}{separator}{query}"


def _extract_mcp_tools_from_response(body: str, content_type: str) -> list[str]:
    """Extract MCP tool names from JSON or Streamable HTTP event-stream output."""
    candidates = [body]
    if content_type.startswith("text/event-stream"):
        candidates = [
            line.removeprefix("data:").strip()
            for line in body.splitlines()
            if line.startswith("data:") and line.removeprefix("data:").strip()
        ]

    for candidate in candidates:
        try:
            data = _json.loads(candidate)
        except Exception:
            continue
        tools = data.get("result", {}).get("tools", [])
        if tools:
            return [tool.get("name", "") for tool in tools if tool.get("name")]

    return []


def validate_pipedream(
    endpoint: str,
    token: str,
    project_id: str,
    environment: str,
    external_user_id: str,
    app_slug: str,
    expected_tools: list[str] | None = None,
) -> tuple[bool, list[str]]:
    """
    Validate Pipedream MCP Server configuration with Streamable HTTP.

    Pipedream's developer MCP endpoint accepts required routing values as either
    headers or query parameters. The Terraform integration uses query parameters
    because Confluent's MCP connection supplies only bearer authentication.
    """
    import json as _json

    messages = []
    all_passed = True

    if not endpoint or not endpoint.startswith("https://"):
        messages.append(
            colorize("✗ Pipedream MCP endpoint must be a public https:// URL", "red")
        )
        all_passed = False
    else:
        messages.append(
            colorize("✓ Pipedream MCP endpoint format looks valid", "green")
        )

    if not token or len(token) < 10:
        messages.append(
            colorize(
                "⚠️  Warning: Pipedream MCP token appears to be invalid or too short",
                "yellow",
            )
        )
        all_passed = False
    else:
        messages.append(colorize("✓ Pipedream MCP token format looks valid", "green"))

    if not project_id.startswith("proj_"):
        messages.append(
            colorize(
                "⚠️  Warning: Pipedream project ID should look like proj_xxxxxxx",
                "yellow",
            )
        )
        all_passed = False

    if environment not in ("development", "production"):
        messages.append(
            colorize(
                "✗ Pipedream environment must be 'development' or 'production'", "red"
            )
        )
        all_passed = False

    missing = []
    if not external_user_id:
        missing.append("TF_VAR_pipedream_external_user_id")
    if not app_slug:
        missing.append("TF_VAR_pipedream_app_slug")
    if missing:
        messages.append(
            colorize("✗ Pipedream MCP routing configuration incomplete", "red")
        )
        messages.append("   Missing: " + ", ".join(missing))
        all_passed = False

    if not all_passed:
        messages.append("   → See assets/pre-setup/Pipedream-Setup.md")
        return all_passed, messages

    try:
        mcp_url = build_pipedream_mcp_url(
            endpoint, project_id, environment, external_user_id, app_slug
        )
        payload = _json.dumps(
            {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
        ).encode()
        req = urllib.request.Request(mcp_url, data=payload, method="POST")
        req.add_header("Authorization", f"Bearer {token}")
        req.add_header("Content-Type", "application/json")
        req.add_header("Accept", "application/json, text/event-stream")

        with urllib.request.urlopen(req, timeout=10) as response:
            status_code = response.getcode()
            content_type = response.headers.get("content-type", "")
            body = response.read().decode()

            if status_code == 200:
                tool_names = _extract_mcp_tools_from_response(body, content_type)
                if tool_names:
                    messages.append(
                        colorize(
                            f"✓ Pipedream MCP endpoint reachable, {len(tool_names)} tool(s) available",
                            "green",
                        )
                    )
                    messages.append(f"   Tools: {', '.join(tool_names)}")
                    if expected_tools:
                        missing_tools = [
                            tool for tool in expected_tools if tool not in tool_names
                        ]
                        if missing_tools:
                            messages.append(
                                colorize(
                                    "✗ Missing expected Pipedream tool(s): "
                                    + ", ".join(missing_tools),
                                    "red",
                                )
                            )
                            all_passed = False
                else:
                    messages.append(
                        colorize(
                            "✓ Pipedream MCP endpoint reachable (response: 200)",
                            "green",
                        )
                    )
            else:
                messages.append(
                    colorize(
                        f"⚠️  Warning: Unexpected status code: {status_code}", "yellow"
                    )
                )
                all_passed = False
    except urllib.error.HTTPError as e:
        if e.code == 401:
            messages.append(
                colorize("✗ Authentication failed (401 Unauthorized)", "red")
            )
            messages.append(
                "   → Regenerate TF_VAR_pipedream_mcp_token from Pipedream OAuth credentials"
            )
        else:
            messages.append(
                colorize(
                    f"✗ HTTP error accessing Pipedream MCP: {e.code} {e.reason}", "red"
                )
            )
        all_passed = False
    except urllib.error.URLError as e:
        messages.append(
            colorize(f"✗ Cannot reach Pipedream MCP endpoint: {e.reason}", "red")
        )
        messages.append(
            "   → Check network connectivity and the Pipedream endpoint URL"
        )
        all_passed = False
    except TimeoutError:
        messages.append(
            colorize("✗ Timeout connecting to Pipedream MCP endpoint", "red")
        )
        all_passed = False
    except Exception as e:
        messages.append(
            colorize(f"✗ Unexpected error validating Pipedream MCP: {e}", "red")
        )
        all_passed = False

    return all_passed, messages


def main():
    """Main entry point for validation script."""
    parser = argparse.ArgumentParser(
        description="Validate MongoDB and Remote MCP configurations",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s                 # Auto-detect which services to validate
  %(prog)s mongodb         # Validate MongoDB only
  %(prog)s mongodb --lab 3 # Validate the Lab 3 collection
  %(prog)s mcp             # Validate Remote MCP only
  %(prog)s --verbose       # Show detailed logging
        """,
    )

    parser.add_argument(
        "service",
        nargs="?",
        choices=["mongodb", "mcp"],
        help="Service to validate (mongodb or mcp). If not specified, will auto-detect based on credentials.",
    )
    parser.add_argument(
        "--lab",
        type=int,
        choices=(2, 3, 4),
        default=2,
        help="Lab collection to validate (default: 2)",
    )
    parser.add_argument("--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    # Set up logging
    logger = setup_logging(args.verbose)

    # Get project root and load credentials
    try:
        project_root = get_project_root()
        creds_file = project_root / "credentials.env"

        if not creds_file.exists():
            print("\n" + "=" * 70)
            print("ERROR: credentials.env not found")
            print("=" * 70)
            print("\nPlease create credentials.env file first.")
            print("Run: uv run deploy")
            print("=" * 70)
            return 0  # Soft check - don't fail

        creds = dotenv_values(creds_file)
        logger.debug(f"Loaded credentials from {creds_file}")

    except Exception as e:
        logger.error(f"Could not load credentials: {e}")
        return 0  # Soft check - don't fail

    # Determine which services to validate
    validate_mongo = False
    validate_mcp = False

    if args.service == "mongodb":
        validate_mongo = True
    elif args.service == "mcp":
        validate_mcp = True
    else:
        # Auto-detect based on credentials
        has_mongo = all(
            [
                creds.get("TF_VAR_mongodb_connection_string"),
                creds.get("TF_VAR_mongodb_username"),
                creds.get("TF_VAR_mongodb_password"),
            ]
        )
        mcp_backend = (creds.get("TF_VAR_mcp_backend") or "lambda").lower()
        if mcp_backend == "zapier":
            has_mcp = bool(creds.get("TF_VAR_zapier_token"))
        elif mcp_backend == "nango":
            has_mcp = bool(
                creds.get("TF_VAR_nango_mcp_gateway_endpoint")
                and creds.get("TF_VAR_nango_mcp_gateway_token")
            )
        elif mcp_backend == "pipedream":
            has_mcp = bool(
                creds.get("TF_VAR_pipedream_mcp_token")
                and creds.get("TF_VAR_pipedream_project_id")
                and creds.get("TF_VAR_pipedream_external_user_id")
            )
        elif mcp_backend in ("custom", "azure-mcp"):
            has_mcp = bool(
                creds.get("TF_VAR_custom_mcp_endpoint")
                and creds.get("TF_VAR_custom_mcp_token")
            )
        else:
            has_mcp = bool(creds.get("TF_VAR_mcp_token"))

        if has_mongo:
            validate_mongo = True
        if has_mcp:
            validate_mcp = True

        if not validate_mongo and not validate_mcp:
            print("\n" + "=" * 70)
            print("NO SERVICES TO VALIDATE")
            print("=" * 70)
            print("\nNo MongoDB or Remote MCP credentials found in credentials.env")
            print("Please configure these services first.")
            print("=" * 70)
            return 0  # Soft check - don't fail

    # Print header
    print("\n" + "=" * 70)
    print("CONFIGURATION VALIDATION")
    print("=" * 70)
    print("\nThis is a soft check to help identify potential configuration issues.")
    print("You can proceed with deployment even if checks fail.\n")

    all_services_passed = True

    # Validate MongoDB
    if validate_mongo:
        print("-" * 70)
        print("MONGODB VALIDATION")
        print("-" * 70)

        connection_string = creds.get("TF_VAR_mongodb_connection_string", "")
        username = creds.get("TF_VAR_mongodb_username", "")
        password = creds.get("TF_VAR_mongodb_password", "")

        if not all([connection_string, username, password]):
            missing = []
            if not connection_string:
                missing.append("TF_VAR_mongodb_connection_string")
            if not username:
                missing.append("TF_VAR_mongodb_username")
            if not password:
                missing.append("TF_VAR_mongodb_password")
            print(", ".join(missing))
            print("\n→ See MongoDB setup guide: assets/pre-setup/MongoDB-Setup.md")
            all_services_passed = False
        else:
            passed, messages = validate_mongodb(
                connection_string,
                username,
                password,
                collection=(
                    creds.get("TF_VAR_mongodb_collection", "documents_lab2")
                    if args.lab == 2
                    else f"documents_lab{args.lab}"
                ),
            )
            for msg in messages:
                print(msg)

            if not passed:
                all_services_passed = False

        print()

    # Validate Remote MCP
    if validate_mcp:
        backend = (creds.get("TF_VAR_mcp_backend") or "lambda").lower()
        print("-" * 70)
        print(f"REMOTE MCP SERVER VALIDATION (backend: {backend})")
        print("-" * 70)

        if backend == "zapier":
            zapier_token = creds.get("TF_VAR_zapier_token", "")
            if not zapier_token:
                print(
                    colorize("✗ Zapier MCP token not found in credentials.env", "red")
                )
                print("  Missing: TF_VAR_zapier_token")
                all_services_passed = False
            else:
                passed, messages = validate_zapier(zapier_token)
                for msg in messages:
                    print(msg)
                if not passed:
                    all_services_passed = False
        elif backend == "nango":
            nango_endpoint = creds.get("TF_VAR_nango_mcp_gateway_endpoint", "")
            nango_token = creds.get("TF_VAR_nango_mcp_gateway_token", "")
            missing = []
            if not nango_endpoint:
                missing.append("TF_VAR_nango_mcp_gateway_endpoint")
            if not nango_token:
                missing.append("TF_VAR_nango_mcp_gateway_token")
            if missing:
                print(colorize("✗ Nango MCP gateway configuration incomplete", "red"))
                print("  Missing: " + ", ".join(missing))
                all_services_passed = False
            else:
                passed, messages = validate_nango_gateway(nango_endpoint, nango_token)
                for msg in messages:
                    print(msg)
                if not passed:
                    all_services_passed = False
        elif backend == "pipedream":
            pipedream_endpoint = creds.get(
                "TF_VAR_pipedream_mcp_endpoint", "https://remote.mcp.pipedream.net/v3"
            )
            pipedream_token = creds.get("TF_VAR_pipedream_mcp_token", "")
            pipedream_project_id = creds.get("TF_VAR_pipedream_project_id", "")
            pipedream_environment = creds.get(
                "TF_VAR_pipedream_environment", "development"
            )
            pipedream_external_user_id = creds.get(
                "TF_VAR_pipedream_external_user_id", ""
            )
            pipedream_app_slug = creds.get("TF_VAR_pipedream_app_slug", "")
            pipedream_http_app_slug = creds.get(
                "TF_VAR_pipedream_http_app_slug", "helper_functions"
            )
            pipedream_email_app_slug = creds.get(
                "TF_VAR_pipedream_email_app_slug", "gmail"
            )
            missing = []
            if not pipedream_token:
                missing.append("TF_VAR_pipedream_mcp_token")
            if not pipedream_project_id:
                missing.append("TF_VAR_pipedream_project_id")
            if not pipedream_external_user_id:
                missing.append("TF_VAR_pipedream_external_user_id")
            if missing:
                print(colorize("✗ Pipedream MCP configuration incomplete", "red"))
                print("  Missing: " + ", ".join(missing))
                all_services_passed = False
            else:
                app_slugs = []
                for app_slug in (
                    pipedream_app_slug,
                    pipedream_http_app_slug,
                    pipedream_email_app_slug,
                ):
                    if app_slug and app_slug not in app_slugs:
                        app_slugs.append(app_slug)

                for app_slug in app_slugs:
                    print(f"\nPipedream app slug: {app_slug}")
                    expected_tools = []
                    if app_slug == pipedream_http_app_slug:
                        expected_tools.append("helper_functions-send-http-request")
                    if app_slug == pipedream_email_app_slug:
                        expected_tools.append("gmail-send-email")
                    passed, messages = validate_pipedream(
                        pipedream_endpoint,
                        pipedream_token,
                        pipedream_project_id,
                        pipedream_environment,
                        pipedream_external_user_id,
                        app_slug,
                        expected_tools,
                    )
                    for msg in messages:
                        print(msg)
                    if not passed:
                        all_services_passed = False
        elif backend in ("custom", "azure-mcp"):
            custom_endpoint = creds.get("TF_VAR_custom_mcp_endpoint", "")
            custom_token = creds.get("TF_VAR_custom_mcp_token", "")
            missing = []
            if not custom_endpoint:
                missing.append("TF_VAR_custom_mcp_endpoint")
            if not custom_token:
                missing.append("TF_VAR_custom_mcp_token")
            if missing:
                print(colorize("✗ Custom MCP configuration incomplete", "red"))
                print("  Missing: " + ", ".join(missing))
                all_services_passed = False
            else:
                passed, messages = validate_custom_mcp(
                    custom_endpoint,
                    custom_token,
                    ["http_get", "send_email", "http_post"],
                )
                for msg in messages:
                    print(msg)
                if not passed:
                    all_services_passed = False
        else:
            mcp_token = creds.get("TF_VAR_mcp_token", "")
            if not mcp_token:
                print(
                    colorize(
                        "✗ Remote MCP Lambda token not found in credentials.env", "red"
                    )
                )
                print("  Missing: TF_VAR_mcp_token")
                all_services_passed = False
            else:
                passed, messages = validate_mcp_lambda(mcp_token)
                for msg in messages:
                    print(msg)
                if not passed:
                    all_services_passed = False

        print()

    # Print summary
    print("=" * 70)
    if all_services_passed:
        print(colorize("✓ ALL VALIDATION CHECKS PASSED", "green"))
        print("=" * 70)
        print("\nYour configuration appears to be correct!")
        print("You can proceed with deployment.")
    else:
        print(colorize("⚠️  SOME VALIDATION CHECKS FAILED", "yellow"))
        print("=" * 70)
        print("\nPlease review the warnings above and verify your configuration.")
        print("You can still proceed with deployment if you believe the")
        print("configuration is correct, but you may encounter issues later.")
        print("\nSetup guides:")
        print("  • MongoDB:    assets/pre-setup/MongoDB-Setup.md")
    print("=" * 70)

    return 0  # Always return 0 (soft check - never fail deployment)


if __name__ == "__main__":
    sys.exit(main())
