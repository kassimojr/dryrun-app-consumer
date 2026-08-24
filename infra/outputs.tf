output "ecr_repository_url" {
  description = "URL do repositório ECR dryrun-consumer"
  value       = aws_ecr_repository.consumer.repository_url
}

output "consumer_role_arn" {
  description = "ARN da role IRSA do consumer"
  value       = aws_iam_role.consumer.arn
}
