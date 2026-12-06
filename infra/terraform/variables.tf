variable "project_name" {
  type        = string
  default     = "realtime-chat"
  description = "Prefix for AWS resources"
}

variable "aws_region" {
  type        = string
  default     = "us-east-1"
  description = "Target AWS region"
}

variable "db_username" {
  type        = string
  default     = "chatapp"
  description = "PostgreSQL master username"
}

variable "db_password" {
  type        = string
  sensitive   = true
  description = "PostgreSQL master password (pass via TF_VAR_db_password or secrets)"
}

variable "jwt_secret" {
  type        = string
  sensitive   = true
  description = "JWT signing secret (pass via TF_VAR_jwt_secret)"
}

variable "queue_mode" {
  type        = string
  default     = "sqs"
  description = "Message queue mode: sqs or streams"
}

variable "server_desired_count" {
  type        = number
  default     = 2
  description = "Number of Fargate WebSocket/REST server tasks behind the ALB"
}

variable "alert_email" {
  type        = string
  default     = ""
  description = "Optional email for billing and CloudWatch alarm notifications"
}

variable "monthly_budget_usd" {
  type        = string
  default     = "15"
  description = "Monthly AWS budget threshold in USD"
}
