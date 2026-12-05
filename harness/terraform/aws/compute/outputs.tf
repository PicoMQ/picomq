output "repository_url" {
  value = one(aws_ecr_repository.pico[*].repository_url)
}

output "instance_ids" {
  value = { for key, instance in aws_instance.node : key => instance.id }
}

output "log_group" {
  value = aws_cloudwatch_log_group.pico.name
}

output "volume_attachments" {
  value = { for key, attachment in local.attachments : key => attachment.node }
}
