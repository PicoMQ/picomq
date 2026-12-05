output "repository_url" {
  value = one(aws_ecr_repository.this[*].repository_url)
}

output "instance_ids" {
  value = module.instances.ids
}

output "log_group" {
  value = aws_cloudwatch_log_group.nodes.name
}

output "wal_attachments" {
  value = local.zone_owners
}
