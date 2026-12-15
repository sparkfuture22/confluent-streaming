#!/usr/bin/env python3
"""
Clear MongoDB documents collection.

Connects to MongoDB Atlas and clears all documents from the selected lab's
collection in the vector_search database.

Usage:
    uv run clear_mongodb              # Clear Lab 2 collection using detected cloud
    uv run clear_mongodb aws --lab 3  # Clear Lab 3 collection using AWS credentials
    uv run clear_mongodb azure --lab 4
"""

import argparse
import logging
import sys
from pathlib import Path
from typing import Dict

try:
    from pymongo import MongoClient
    from pymongo.errors import ConnectionFailure, OperationFailure

    PYMONGO_AVAILABLE = True
except ImportError:
    PYMONGO_AVAILABLE = False

from .cloud_detection import (
    auto_detect_cloud_provider,
    validate_cloud_provider,
    suggest_cloud_provider,
)
from .terraform import get_project_root
from .logging_utils import setup_logging


LAB_MODULES = {
    2: "lab2-vector-search",
    3: "lab3-agentic-fleet-management",
    4: "lab4-pubsec-fraud-agents",
}
LAB_COLLECTIONS = {lab: f"documents_lab{lab}" for lab in LAB_MODULES}
LAB_MONGODB_VARIABLES = {
    2: ("mongodb_connection_string", "mongodb_username", "mongodb_password"),
    3: (
        "mongodb_connection_string_lab3",
        "mongodb_username_lab3",
        "mongodb_password_lab3",
    ),
    4: ("mongodb_connection_string", "mongodb_username", "mongodb_password"),
}


def extract_mongodb_credentials(
    cloud_provider: str, project_root: Path, lab: int = 2
) -> Dict[str, str]:
    """
    Extract lab-specific MongoDB credentials from terraform.tfvars.

    Args:
        cloud_provider: Cloud provider (aws or azure)
        project_root: Project root directory
        lab: Lab number (2, 3, or 4)

    Returns:
        Dictionary with MongoDB connection details

    Raises:
        Exception if credentials cannot be extracted
    """
    if lab not in LAB_MODULES:
        raise ValueError(f"Unsupported lab {lab}; expected one of {tuple(LAB_MODULES)}")

    module = LAB_MODULES[lab]
    tfvars_candidates = (
        project_root / "terraform" / module / "terraform.tfvars",
        project_root / cloud_provider / module / "terraform.tfvars",
    )
    tfvars_path = next((path for path in tfvars_candidates if path.exists()), None)
    values = {}
    if tfvars_path:
        with open(tfvars_path, "r", encoding="utf-8") as tfvars_file:
            for line in tfvars_file:
                line = line.strip()
                if line.startswith("#") or not line or "=" not in line:
                    continue
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip().strip('"').strip("'")

    variable_names = LAB_MONGODB_VARIABLES[lab]
    provided = [values.get(name) for name in variable_names]
    if any(provided) and not all(provided):
        raise ValueError(
            f"Lab {lab} MongoDB credentials must include connection string, "
            "username, and password."
        )

    if all(provided):
        connection_string, username, password = provided
    else:
        from .test_mongodb_credentials import WORKSHOP_MONGODB

        workshop_config = WORKSHOP_MONGODB.get(f"lab{lab}", {}).get(cloud_provider)
        if not workshop_config:
            raise ValueError(
                f"No MongoDB credentials found for Lab {lab} on {cloud_provider}."
            )
        connection_string = workshop_config["connection_string"]
        username = workshop_config["username"]
        password = workshop_config["password"]

    database = (
        (values.get("MONGODB_DATABASE") or values.get("mongodb_database"))
        if lab == 2
        else "vector_search"
    )
    collection = (
        (values.get("MONGODB_COLLECTION") or values.get("mongodb_collection"))
        if lab == 2
        else LAB_COLLECTIONS[lab]
    )

    return {
        "connection_string": connection_string,
        "username": username,
        "password": password,
        "database": database or "vector_search",
        "collection": collection or LAB_COLLECTIONS[lab],
    }


def clear_mongodb_collection(
    connection_string: str,
    username: str,
    password: str,
    database: str = "vector_search",
    collection: str = "documents_lab2",
) -> int:
    """
    Clear all documents from MongoDB collection.

    Args:
        connection_string: MongoDB connection string
        username: MongoDB username
        password: MongoDB password
        database: Database name (default: vector_search)
        collection: Collection name (default: documents_lab2)

    Returns:
        Number of documents deleted

    Raises:
        ImportError if pymongo is not available
        ConnectionFailure if connection fails
        OperationFailure if delete operation fails
    """
    if not PYMONGO_AVAILABLE:
        raise ImportError(
            "pymongo is not installed. Please install it with: pip install pymongo"
        )

    # Build connection URI
    if username and password:
        # Insert credentials into connection string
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
    client = MongoClient(uri, serverSelectionTimeoutMS=5000)

    # Test connection
    client.admin.command("ping")

    # Get database and collection
    db = client[database]
    coll = db[collection]

    # Delete all documents
    result = coll.delete_many({})

    # Close connection
    client.close()

    return result.deleted_count


def main():
    """Main entry point for MongoDB collection clearer."""
    parser = argparse.ArgumentParser(
        description="Clear MongoDB documents collection",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  %(prog)s
  %(prog)s aws --lab 2
  %(prog)s azure --lab 3 --verbose
        """,
    )

    parser.add_argument(
        "cloud_provider",
        nargs="?",
        choices=["aws", "azure"],
        help="Cloud provider (aws or azure). If not specified, will auto-detect.",
    )
    parser.add_argument(
        "--lab",
        type=int,
        choices=tuple(LAB_MODULES),
        default=2,
        help="Lab collection to clear (default: 2)",
    )
    parser.add_argument("--verbose", action="store_true", help="Enable verbose logging")

    args = parser.parse_args()

    # Set up logging
    logger = setup_logging(args.verbose)

    # Check if pymongo is available
    if not PYMONGO_AVAILABLE:
        print("\n" + "=" * 60)
        print("ERROR: pymongo is not installed")
        print("=" * 60)
        print("\nPlease clear your MongoDB collection manually:")
        collection = LAB_COLLECTIONS[args.lab]
        print("1. Connect to your MongoDB Atlas cluster")
        print("2. Navigate to the 'vector_search' database")
        print(f"3. Delete all documents from the '{collection}' collection")
        print("\nOr install pymongo with: pip install pymongo")
        print("=" * 60)
        return 1

    # Determine cloud provider
    cloud_provider = args.cloud_provider
    if not cloud_provider:
        cloud_provider = auto_detect_cloud_provider()
        if not cloud_provider:
            suggestion = suggest_cloud_provider()
            if suggestion:
                logger.info(f"Auto-detected cloud provider: {suggestion}")
                cloud_provider = suggestion
            else:
                logger.error(
                    "Could not auto-detect cloud provider. Please specify 'aws' or 'azure'."
                )
                return 1

    # Validate cloud provider
    if not validate_cloud_provider(cloud_provider):
        logger.error(f"Invalid cloud provider: {cloud_provider}")
        return 1

    # Get project root
    try:
        project_root = get_project_root()
    except Exception as e:
        logger.error(f"Could not find project root: {e}")
        return 1

    # Extract MongoDB credentials
    try:
        credentials = extract_mongodb_credentials(
            cloud_provider, project_root, args.lab
        )
        logger.debug(
            f"Extracted credentials for database '{credentials['database']}', collection '{credentials['collection']}'"
        )
    except Exception as e:
        logger.error(f"Failed to extract MongoDB credentials: {e}")
        return 1

    # Clear collection
    try:
        logger.info(
            f"Connecting to MongoDB ({credentials['database']}.{credentials['collection']})..."
        )

        deleted_count = clear_mongodb_collection(
            connection_string=credentials["connection_string"],
            username=credentials["username"],
            password=credentials["password"],
            database=credentials["database"],
            collection=credentials["collection"],
        )

        print(f"\n{'=' * 60}")
        print("MONGODB COLLECTION CLEARED")
        print(f"{'=' * 60}")
        print(f"Database:         {credentials['database']}")
        print(f"Collection:       {credentials['collection']}")
        print(f"Documents deleted: {deleted_count}")
        print(f"{'=' * 60}\n")

        return 0

    except ConnectionFailure as e:
        logger.error(f"Failed to connect to MongoDB: {e}")
        print("\nPlease clear your MongoDB collection manually.")
        return 1
    except OperationFailure as e:
        logger.error(f"Failed to delete documents: {e}")
        print("\nPlease clear your MongoDB collection manually.")
        return 1
    except Exception as e:
        logger.error(f"Unexpected error: {e}")
        print("\nPlease clear your MongoDB collection manually.")
        return 1


if __name__ == "__main__":
    sys.exit(main())
