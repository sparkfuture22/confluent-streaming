variable "mongodb_connection_string_lab3" {
  description = "MongoDB connection string for Lab3 vector search (leave empty to use cloud-specific default)"
  type        = string
  sensitive   = true
  default     = ""
}

variable "mongodb_username_lab3" {
  description = "MongoDB username for Lab3 vector search (leave empty to use cloud-specific default)"
  type        = string
  sensitive   = true
  default     = ""
}

variable "mongodb_password_lab3" {
  description = "MongoDB password for Lab3 vector search (leave empty to use cloud-specific default)"
  type        = string
  sensitive   = true
  default     = ""
}

variable "mcp_backend" {
  description = "Remote MCP server backend: 'lambda' (Confluent-hosted remote MCP server), 'zapier', 'nango' (Nango MCP gateway), 'pipedream', 'custom', or 'azure-mcp'"
  type        = string
  default     = "lambda"

  validation {
    condition     = contains(["lambda", "zapier", "nango", "pipedream", "custom", "azure-mcp"], var.mcp_backend)
    error_message = "mcp_backend must be 'lambda', 'zapier', 'nango', 'pipedream', 'custom', or 'azure-mcp'."
  }
}

variable "mcp_token" {
  description = "Bearer token for the Confluent-hosted remote MCP server"
  type        = string
  default     = ""
  sensitive   = true
}

variable "zapier_token" {
  description = "Bearer token for the Zapier Remote MCP server"
  type        = string
  default     = ""
  sensitive   = true
}

variable "nango_mcp_gateway_endpoint" {
  description = "Public HTTPS endpoint for a Nango MCP gateway that injects Nango's required provider-config-key and connection-id headers"
  type        = string
  default     = ""
}

variable "nango_mcp_gateway_token" {
  description = "Bearer token accepted by the Nango MCP gateway"
  type        = string
  default     = ""
  sensitive   = true
}

variable "pipedream_mcp_endpoint" {
  description = "Pipedream developer MCP base endpoint. Required query parameters are added by Terraform."
  type        = string
  default     = "https://remote.mcp.pipedream.net/v3"
}

variable "pipedream_mcp_token" {
  description = "Pipedream MCP access token generated from Pipedream Connect OAuth client credentials"
  type        = string
  default     = ""
  sensitive   = true
}

variable "pipedream_project_id" {
  description = "Pipedream project ID, for example proj_xxxxxxx"
  type        = string
  default     = ""
}

variable "pipedream_environment" {
  description = "Pipedream project environment"
  type        = string
  default     = "development"

  validation {
    condition     = contains(["development", "production"], var.pipedream_environment)
    error_message = "pipedream_environment must be 'development' or 'production'."
  }
}

variable "pipedream_external_user_id" {
  description = "External user ID that Pipedream uses to resolve connected accounts"
  type        = string
  default     = ""
}

variable "pipedream_app_slug" {
  description = "Pipedream app slug to expose through MCP, for example gmail, slack, github, or http"
  type        = string
  default     = ""
}

variable "pipedream_http_app_slug" {
  description = "Pipedream app slug used for HTTP requests"
  type        = string
  default     = "helper_functions"
}

variable "pipedream_email_app_slug" {
  description = "Pipedream app slug used for email sending"
  type        = string
  default     = "gmail"
}

variable "custom_mcp_endpoint" {
  description = "Custom MCP server Streamable HTTP endpoint"
  type        = string
  default     = ""
}

variable "custom_mcp_token" {
  description = "Bearer token for the custom MCP server"
  type        = string
  default     = ""
  sensitive   = true
}
