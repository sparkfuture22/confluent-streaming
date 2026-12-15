variable "cloud_provider" {
  description = "Cloud provider for deployment (aws or azure)"
  type        = string

  validation {
    condition     = contains(["aws", "azure"], var.cloud_provider)
    error_message = "cloud_provider must be 'aws' or 'azure'."
  }
}

variable "cloud_region" {
  description = "Cloud region for deployment (must support MongoDB Atlas M0 free tier)"
  type        = string
  default     = "us-east-1"
}

variable "confluent_cloud_api_key" {
  description = "Confluent Cloud API Key"
  type        = string
  sensitive   = true
}

variable "confluent_cloud_api_secret" {
  description = "Confluent Cloud API Secret"
  type        = string
  sensitive   = true
}


# AWS Bedrock credentials (used when cloud_provider == "aws")
variable "aws_bedrock_access_key" {
  description = "AWS Access Key ID for Bedrock"
  type        = string
  sensitive   = true
  default     = ""
}

variable "aws_bedrock_secret_key" {
  description = "AWS Secret Access Key for Bedrock"
  type        = string
  sensitive   = true
  default     = ""
}

variable "aws_session_token" {
  description = "AWS Session Token for temporary credentials (required when access key starts with ASIA)"
  type        = string
  sensitive   = true
  default     = ""
}

# Azure OpenAI credentials (used when cloud_provider == "azure")
variable "azure_openai_api_key" {
  description = "Azure OpenAI API Key"
  type        = string
  sensitive   = true
  default     = ""
}

variable "azure_openai_endpoint_raw" {
  description = "Azure OpenAI Endpoint URL"
  type        = string
  default     = ""
}

variable "enable_flink" {
  description = "Enable creation of Confluent Flink connections and model statements"
  type        = bool
  default     = true
}

variable "confluent_flink_max_cfu" {
  description = "Maximum CFU for Confluent Flink compute pool. Azure supports 5, 10, 20, 30, 40, or 50."
  type        = number
  default     = 10

  validation {
    condition     = contains([5, 10, 20, 30, 40, 50], var.confluent_flink_max_cfu)
    error_message = "confluent_flink_max_cfu must be one of 5, 10, 20, 30, 40, or 50."
  }
}

variable "azure_openai_max_completion_tokens" {
  description = "Max completion tokens to request from Azure OpenAI deployments (lower reduces cost)."
  type        = number
  default     = 2048
}

variable "bedrock_max_tokens" {
  description = "Max tokens to request from Bedrock models (lower reduces cost)."
  type        = number
  default     = 2048
}

variable "embedding_batch_size" {
  description = "Suggested embedding request batch size for client batching (not used directly in Terraform)."
  type        = number
  default     = 16
}
