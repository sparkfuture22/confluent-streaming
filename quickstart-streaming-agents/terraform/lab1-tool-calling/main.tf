# Reference to core infrastructure
data "terraform_remote_state" "core" {
  backend = "local"
  config = {
    path = "../core/terraform.tfstate"
  }
}

# Use cloud_provider and cloud_region from core infrastructure
locals {
  cloud_provider = data.terraform_remote_state.core.outputs.cloud_provider
  cloud_region   = data.terraform_remote_state.core.outputs.cloud_region

  # Remote MCP backend selection. Endpoints are hard-coded so users can't point
  # Flink at an arbitrary MCP server via tfvars. Nango is the exception because
  # Confluent's MCP connection supports bearer auth but not Nango's extra hosted
  # headers, so the endpoint must be a purpose-built Nango MCP gateway. Pipedream
  # supports required routing values as query parameters.
  mcp_lambda_endpoint          = "https://z04yuqut2a.execute-api.us-east-1.amazonaws.com/mcp"
  mcp_zapier_endpoint          = "https://mcp.zapier.com/api/v1/connect"
  mcp_pipedream_endpoint       = "${var.pipedream_mcp_endpoint}?projectId=${urlencode(var.pipedream_project_id)}&environment=${urlencode(var.pipedream_environment)}&externalUserId=${urlencode(var.pipedream_external_user_id)}&app=${urlencode(var.pipedream_app_slug)}"
  mcp_pipedream_http_endpoint  = "${var.pipedream_mcp_endpoint}?projectId=${urlencode(var.pipedream_project_id)}&environment=${urlencode(var.pipedream_environment)}&externalUserId=${urlencode(var.pipedream_external_user_id)}&app=${urlencode(var.pipedream_http_app_slug)}"
  mcp_pipedream_email_endpoint = "${var.pipedream_mcp_endpoint}?projectId=${urlencode(var.pipedream_project_id)}&environment=${urlencode(var.pipedream_environment)}&externalUserId=${urlencode(var.pipedream_external_user_id)}&app=${urlencode(var.pipedream_email_app_slug)}"
  mcp_endpoints = {
    lambda      = local.mcp_lambda_endpoint
    zapier      = local.mcp_zapier_endpoint
    nango       = var.nango_mcp_gateway_endpoint
    pipedream   = local.mcp_pipedream_http_endpoint
    custom      = var.custom_mcp_endpoint
    "azure-mcp" = var.custom_mcp_endpoint
  }
  mcp_tokens = {
    lambda      = var.mcp_token
    zapier      = var.zapier_token
    nango       = var.nango_mcp_gateway_token
    pipedream   = var.pipedream_mcp_token
    custom      = var.custom_mcp_token
    "azure-mcp" = var.custom_mcp_token
  }
  effective_mcp_endpoint = local.mcp_endpoints[var.mcp_backend]
  effective_mcp_token    = local.mcp_tokens[var.mcp_backend]
}

# Random ID for unique resource names for this lab
resource "random_id" "lab_suffix" {
  byte_length = 4
}

# Pipedream scopes each developer MCP connection to one app slug. Lab 1 needs
# both HTTP requests and email, so create a second connection for Gmail when the
# Pipedream backend is selected.
resource "confluent_flink_statement" "pipedream_email_mcp_connection" {
  count = var.mcp_backend == "pipedream" ? 1 : 0

  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "pipedream-email-mcp-connection-create"

  statement = <<-EOT
    CREATE CONNECTION IF NOT EXISTS `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`pipedream-email-mcp-connection`
    WITH (
      'type' = 'MCP_SERVER',
      'endpoint' = '${local.mcp_pipedream_email_endpoint}',
      'token' = '${var.pipedream_mcp_token}',
      'transport-type' = 'STREAMABLE_HTTP'
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name
  }

  lifecycle {
    ignore_changes = [statement]
  }

  depends_on = [
    data.terraform_remote_state.core
  ]
}

# ------------------------------------------------------
# UNIFIED RESOURCES FOR LAB1-TOOL-CALLING
# ------------------------------------------------------

# Lab1 uses the shared LLM infrastructure from core
# LLM connection and model are now available via: data.terraform_remote_state.core.outputs.llm_connection_name

# Get organization data
data "confluent_organization" "main" {}

# Get Flink region data
data "confluent_flink_region" "lab1_flink_region" {
  cloud  = upper(local.cloud_provider)
  region = local.cloud_region
}

# Create remote MCP connection using Flink SQL
resource "confluent_flink_statement" "remote_mcp_connection" {
  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "remote-mcp-connection-create"

  statement = <<-EOT
    CREATE CONNECTION IF NOT EXISTS `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`remote-mcp-connection`
    WITH (
      'type' = 'MCP_SERVER',
      'endpoint' = '${local.effective_mcp_endpoint}',
      'token' = '${local.effective_mcp_token}',
      'transport-type' = 'STREAMABLE_HTTP'
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name
  }

  lifecycle {
    ignore_changes = [statement]
  }

  depends_on = [
    data.terraform_remote_state.core
  ]
}

# Create the remote MCP Model via Flink SQL (AWS/Bedrock)
resource "confluent_flink_statement" "remote_mcp_model_aws" {
  count = local.cloud_provider == "aws" ? 1 : 0

  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "remote-mcp-model-create"

  statement = <<-EOT
    CREATE MODEL IF NOT EXISTS `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`remote_mcp_model`
    INPUT (prompt STRING)
    OUTPUT (response STRING)
    WITH (
      'provider' = 'bedrock',
      'task' = 'text_generation',
      'bedrock.connection' = '${data.terraform_remote_state.core.outputs.llm_connection_name}',
      'bedrock.params.max_tokens' = '50000',
      'mcp.connection' = 'remote-mcp-connection'
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = "default"
  }

  depends_on = [
    confluent_flink_statement.remote_mcp_connection
  ]
}

# Create the remote MCP Model via Flink SQL (Azure/OpenAI)
resource "confluent_flink_statement" "remote_mcp_model_azure" {
  count = local.cloud_provider == "azure" ? 1 : 0

  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "remote-mcp-model-create"

  statement = <<-EOT
    CREATE MODEL IF NOT EXISTS `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`remote_mcp_model`
    INPUT (prompt STRING)
    OUTPUT (response STRING)
    WITH (
      'provider' = 'azureopenai',
      'task' = 'text_generation',
      'azureopenai.connection' = '${data.terraform_remote_state.core.outputs.llm_connection_name}',
      'mcp.connection' = 'remote-mcp-connection'
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = "default"
  }

  # Ensure MCP connection is created first
  depends_on = [
    confluent_flink_statement.remote_mcp_connection
  ]
}

# Create an email-specific MCP Model for Pipedream Gmail direct tool tests.
# Pipedream scopes MCP connections by app slug, so gmail-send-email is not
# available through the primary helper_functions connection.
resource "confluent_flink_statement" "pipedream_email_mcp_model_aws" {
  count = local.cloud_provider == "aws" && var.mcp_backend == "pipedream" ? 1 : 0

  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "pipedream-email-mcp-model-create"

  statement = <<-EOT
    CREATE MODEL IF NOT EXISTS `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`pipedream_email_mcp_model`
    INPUT (prompt STRING)
    OUTPUT (response STRING)
    WITH (
      'provider' = 'bedrock',
      'task' = 'text_generation',
      'bedrock.connection' = '${data.terraform_remote_state.core.outputs.llm_connection_name}',
      'bedrock.params.max_tokens' = '50000',
      'mcp.connection' = 'pipedream-email-mcp-connection'
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = "default"
  }

  depends_on = [
    confluent_flink_statement.pipedream_email_mcp_connection
  ]
}

resource "confluent_flink_statement" "pipedream_email_mcp_model_azure" {
  count = local.cloud_provider == "azure" && var.mcp_backend == "pipedream" ? 1 : 0

  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "pipedream-email-mcp-model-create"

  statement = <<-EOT
    CREATE MODEL IF NOT EXISTS `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`pipedream_email_mcp_model`
    INPUT (prompt STRING)
    OUTPUT (response STRING)
    WITH (
      'provider' = 'azureopenai',
      'task' = 'text_generation',
      'azureopenai.connection' = '${data.terraform_remote_state.core.outputs.llm_connection_name}',
      'mcp.connection' = 'pipedream-email-mcp-connection'
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = "default"
  }

  depends_on = [
    confluent_flink_statement.pipedream_email_mcp_connection
  ]
}

# Generate Flink SQL command summary
resource "null_resource" "generate_flink_sql_summary" {
  # Trigger regeneration when key resources change
  triggers = {
    mcp_connection        = confluent_flink_statement.remote_mcp_connection.id
    mcp_email_connection  = var.mcp_backend == "pipedream" ? confluent_flink_statement.pipedream_email_mcp_connection[0].id : ""
    mcp_model_aws         = local.cloud_provider == "aws" ? confluent_flink_statement.remote_mcp_model_aws[0].id : ""
    mcp_model_azure       = local.cloud_provider == "azure" ? confluent_flink_statement.remote_mcp_model_azure[0].id : ""
    mcp_email_model_aws   = local.cloud_provider == "aws" && var.mcp_backend == "pipedream" ? confluent_flink_statement.pipedream_email_mcp_model_aws[0].id : ""
    mcp_email_model_azure = local.cloud_provider == "azure" && var.mcp_backend == "pipedream" ? confluent_flink_statement.pipedream_email_mcp_model_azure[0].id : ""
  }

  provisioner "local-exec" {
    command     = "cd ${path.module}/../.. && uv run generate_summaries ${local.cloud_provider}"
    working_dir = path.module
  }

  depends_on = [
    confluent_flink_statement.remote_mcp_connection,
    confluent_flink_statement.pipedream_email_mcp_connection,
    confluent_flink_statement.remote_mcp_model_aws,
    confluent_flink_statement.remote_mcp_model_azure,
    confluent_flink_statement.pipedream_email_mcp_model_aws,
    confluent_flink_statement.pipedream_email_mcp_model_azure,
    confluent_flink_statement.orders_table,
    confluent_flink_statement.customers_table,
    confluent_flink_statement.products_table
  ]
}

# ------------------------------------------------------
# CREATE KAFKA TABLES FOR LAB1 DATAGEN
# ------------------------------------------------------

# Create orders table
resource "confluent_flink_statement" "orders_table" {
  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "orders-create-table"

  statement = <<-EOT
    CREATE TABLE `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`orders` (
      `order_id` STRING NOT NULL,
      `customer_id` STRING NOT NULL,
      `product_id` STRING NOT NULL,
      `price` DOUBLE NOT NULL,
      `order_ts` TIMESTAMP(3) WITH LOCAL TIME ZONE NOT NULL
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name
  }

  depends_on = [
    confluent_flink_statement.remote_mcp_model_aws,
    confluent_flink_statement.remote_mcp_model_azure
  ]
}

# Create products table
resource "confluent_flink_statement" "products_table" {
  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "products-create-table"

  statement = <<-EOT
    CREATE TABLE `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`products` (
      `product_id` STRING NOT NULL,
      `product_name` STRING NOT NULL,
      `price` DOUBLE NOT NULL,
      `department` STRING NOT NULL,
      `updated_at` TIMESTAMP(3) WITH LOCAL TIME ZONE NOT NULL
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name
  }

  depends_on = [
    confluent_flink_statement.remote_mcp_model_aws,
    confluent_flink_statement.remote_mcp_model_azure
  ]
}

# Create customers table
resource "confluent_flink_statement" "customers_table" {
  organization {
    id = data.confluent_organization.main.id
  }
  environment {
    id = data.terraform_remote_state.core.outputs.confluent_environment_id
  }
  compute_pool {
    id = data.terraform_remote_state.core.outputs.confluent_flink_compute_pool_id
  }
  principal {
    id = data.terraform_remote_state.core.outputs.app_manager_service_account_id
  }
  rest_endpoint = data.confluent_flink_region.lab1_flink_region.rest_endpoint
  credentials {
    key    = data.terraform_remote_state.core.outputs.app_manager_flink_api_key
    secret = data.terraform_remote_state.core.outputs.app_manager_flink_api_secret
  }

  statement_name = "customers-create-table"

  statement = <<-EOT
    CREATE TABLE `${data.terraform_remote_state.core.outputs.confluent_environment_display_name}`.`${data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name}`.`customers` (
      `customer_id` STRING NOT NULL,
      `customer_email` STRING NOT NULL,
      `customer_name` STRING NOT NULL,
      `state` STRING NOT NULL,
      `updated_at` TIMESTAMP(3) WITH LOCAL TIME ZONE NOT NULL
    );
  EOT

  properties = {
    "sql.current-catalog"  = data.terraform_remote_state.core.outputs.confluent_environment_display_name
    "sql.current-database" = data.terraform_remote_state.core.outputs.confluent_kafka_cluster_display_name
  }

  depends_on = [
    confluent_flink_statement.remote_mcp_model_aws,
    confluent_flink_statement.remote_mcp_model_azure
  ]
}
