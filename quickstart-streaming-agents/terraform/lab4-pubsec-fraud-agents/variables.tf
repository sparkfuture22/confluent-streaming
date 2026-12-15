variable "enable_testing_sql" {
  description = "Whether to execute testing-only SQL statements (anomaly detection, fraud analysis)"
  type        = bool
  default     = false
}

variable "mongodb_connection_string" {
  description = "MongoDB Atlas connection URI used for Lab 4 RAG storage and retrieval"
  type        = string
}

variable "mongodb_username" {
  description = "MongoDB Atlas username used by Lab 4 Flink"
  type        = string
  sensitive   = true
}

variable "mongodb_password" {
  description = "MongoDB Atlas password used by Lab 4 Flink"
  type        = string
  sensitive   = true
}
