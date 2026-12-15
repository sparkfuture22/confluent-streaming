output "mcp_endpoint" {
  description = "Public Streamable HTTP MCP endpoint for Confluent Flink."
  value       = "https://${azurerm_container_app.mcp.ingress[0].fqdn}/mcp"
}

output "mcp_health_endpoint" {
  description = "Health endpoint for the Azure-hosted MCP server."
  value       = "https://${azurerm_container_app.mcp.ingress[0].fqdn}/healthz"
}

output "mcp_token" {
  description = "Static bearer token expected by the Azure-hosted MCP server."
  value       = var.mcp_bearer_token
  sensitive   = true
}

output "resource_group_name" {
  description = "Resource group containing the Azure-hosted MCP server."
  value       = data.azurerm_resource_group.mcp.name
}

output "container_app_name" {
  description = "Azure Container App name for the MCP server."
  value       = azurerm_container_app.mcp.name
}
