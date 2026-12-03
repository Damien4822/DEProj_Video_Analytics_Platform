# Read by the ephemeral stack (terraform_remote_state on this folder's local state) and by you.

output "region" {
  value = var.region
}

output "bucket" {
  description = "Set S3_BUCKET to this and S3_ENDPOINT to an empty string on the instances."
  value       = aws_s3_bucket.data.bucket
}

output "ecr_repositories" {
  description = "Image name -> repository URL, for docker tag/push."
  value       = { for k, r in aws_ecr_repository.images : k => r.repository_url }
}

output "ecr_registry" {
  description = "For `docker login`."
  value       = "${local.account_id}.dkr.ecr.${var.region}.amazonaws.com"
}

output "vpc_id" {
  value = aws_vpc.main.id
}

output "subnet_ids" {
  value = aws_subnet.public[*].id
}

output "security_group_id" {
  value = aws_security_group.workers.id
}

output "instance_profile_name" {
  value = aws_iam_instance_profile.worker.name
}
