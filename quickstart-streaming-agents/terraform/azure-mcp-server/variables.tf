variable "resource_group_name" {
  description = "Existing Azure resource group where the MCP server resources will be deployed."
  type        = string
}

variable "location" {
  description = "Azure region for the MCP server resources."
  type        = string
  default     = "eastus2"
}

variable "name_prefix" {
  description = "Prefix for Azure MCP server resource names."
  type        = string
  default     = "streaming-agents-mcp"
}

variable "mcp_bearer_token" {
  description = "Static bearer token Confluent uses when calling the Azure-hosted MCP server."
  type        = string
  sensitive   = true
}

variable "smtp_host" {
  description = "SMTP host used by the send_email MCP tool."
  type        = string
  default     = ""
}

variable "smtp_port" {
  description = "SMTP port used by the send_email MCP tool."
  type        = string
  default     = "587"
}

variable "smtp_username" {
  description = "SMTP username used by the send_email MCP tool."
  type        = string
  default     = ""
  sensitive   = true
}

variable "smtp_password" {
  description = "SMTP password or app password used by the send_email MCP tool."
  type        = string
  default     = ""
  sensitive   = true
}

variable "smtp_from" {
  description = "From address used by the send_email MCP tool."
  type        = string
  default     = ""
}

variable "allowed_url_prefixes" {
  description = "Comma-separated URL prefixes the http_get/http_post tools are allowed to call."
  type        = string
  default     = "http://river-retail-resellers.s3-website-us-east-1.amazonaws.com/,https://river-retail-resellers.s3-website-us-east-1.amazonaws.com/,https://p8jrtzaj78.execute-api.us-east-1.amazonaws.com/"
}
