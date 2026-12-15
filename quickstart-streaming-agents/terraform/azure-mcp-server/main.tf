data "azurerm_resource_group" "mcp" {
  name = var.resource_group_name
}

resource "random_id" "suffix" {
  byte_length = 3
}

locals {
  safe_prefix     = substr(lower(replace(var.name_prefix, "_", "-")), 0, 32)
  suffix          = random_id.suffix.hex
  app_source_hash = substr(sha256(join("", [filesha256("${path.module}/app/app.py"), filesha256("${path.module}/app/requirements.txt"), filesha256("${path.module}/app/Dockerfile")])), 0, 12)
  acr_name        = substr(replace("${local.safe_prefix}${local.suffix}", "-", ""), 0, 50)
  image_tag       = "${azurerm_container_registry.mcp.login_server}/confluent-lab-mcp:${local.app_source_hash}"
}

resource "azurerm_log_analytics_workspace" "mcp" {
  name                = "${local.safe_prefix}-logs-${local.suffix}"
  location            = data.azurerm_resource_group.mcp.location
  resource_group_name = data.azurerm_resource_group.mcp.name
  sku                 = "PerGB2018"
  retention_in_days   = 30
}

resource "azurerm_container_registry" "mcp" {
  name                = local.acr_name
  resource_group_name = data.azurerm_resource_group.mcp.name
  location            = data.azurerm_resource_group.mcp.location
  sku                 = "Basic"
  admin_enabled       = true
}

resource "null_resource" "acr_build" {
  triggers = {
    app_py             = filesha256("${path.module}/app/app.py")
    requirements_txt   = filesha256("${path.module}/app/requirements.txt")
    dockerfile         = filesha256("${path.module}/app/Dockerfile")
    container_registry = azurerm_container_registry.mcp.name
    image_tag          = local.image_tag
  }

  provisioner "local-exec" {
    command     = "az acr login --name ${azurerm_container_registry.mcp.name} && docker build --platform linux/amd64 -t ${local.image_tag} ${path.module}/app && docker push ${local.image_tag}"
    working_dir = path.module
  }

  depends_on = [azurerm_container_registry.mcp]
}

resource "azurerm_container_app_environment" "mcp" {
  name                       = "${local.safe_prefix}-env-${local.suffix}"
  location                   = data.azurerm_resource_group.mcp.location
  resource_group_name        = data.azurerm_resource_group.mcp.name
  logs_destination           = "log-analytics"
  log_analytics_workspace_id = azurerm_log_analytics_workspace.mcp.id
}

resource "azurerm_container_app" "mcp" {
  name                         = "${local.safe_prefix}-${local.suffix}"
  container_app_environment_id = azurerm_container_app_environment.mcp.id
  resource_group_name          = data.azurerm_resource_group.mcp.name
  revision_mode                = "Single"

  secret {
    name  = "acr-password"
    value = azurerm_container_registry.mcp.admin_password
  }

  secret {
    name  = "mcp-bearer-token"
    value = var.mcp_bearer_token
  }

  secret {
    name  = "smtp-username"
    value = var.smtp_username
  }

  secret {
    name  = "smtp-password"
    value = var.smtp_password
  }

  registry {
    server               = azurerm_container_registry.mcp.login_server
    username             = azurerm_container_registry.mcp.admin_username
    password_secret_name = "acr-password"
  }

  ingress {
    external_enabled = true
    target_port      = 8080

    traffic_weight {
      latest_revision = true
      percentage      = 100
    }
  }

  template {
    min_replicas = 1
    max_replicas = 1

    container {
      name   = "mcp"
      image  = local.image_tag
      cpu    = 0.25
      memory = "0.5Gi"

      env {
        name        = "MCP_BEARER_TOKEN"
        secret_name = "mcp-bearer-token"
      }

      env {
        name  = "SMTP_HOST"
        value = var.smtp_host
      }

      env {
        name  = "SMTP_PORT"
        value = var.smtp_port
      }

      env {
        name        = "SMTP_USERNAME"
        secret_name = "smtp-username"
      }

      env {
        name        = "SMTP_PASSWORD"
        secret_name = "smtp-password"
      }

      env {
        name  = "SMTP_FROM"
        value = var.smtp_from
      }

      env {
        name  = "ALLOWED_URL_PREFIXES"
        value = var.allowed_url_prefixes
      }
    }
  }

  depends_on = [null_resource.acr_build]
}
