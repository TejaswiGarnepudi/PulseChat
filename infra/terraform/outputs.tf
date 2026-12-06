output "cloudfront_url" {
  value       = "https://${aws_cloudfront_distribution.cdn.domain_name}"
  description = "Public HTTPS URL for the chat app (SPA + /api + /ws)"
}

output "alb_dns_name" {
  value       = aws_lb.main.dns_name
  description = "ALB DNS name for direct load testing"
}

output "ecr_repository_url" {
  value       = aws_ecr_repository.server.repository_url
  description = "ECR URL for pushing server and worker Docker images"
}

output "frontend_bucket" {
  value       = aws_s3_bucket.frontend.bucket
  description = "S3 bucket for uploading client/dist"
}

output "sqs_queue_url" {
  value       = aws_sqs_queue.messages.id
  description = "SQS queue URL"
}

output "sqs_dlq_url" {
  value       = aws_sqs_queue.messages_dlq.id
  description = "SQS Dead-Letter Queue URL"
}
