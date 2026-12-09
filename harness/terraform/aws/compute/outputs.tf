output "repository_url" {
  value = one(aws_ecr_repository.this[*].repository_url)
}

output "instance_ids" {
  value = module.instances.ids
}

output "wal_devices" {
  value = local.wal_devices
}

output "log_group" {
  value = aws_cloudwatch_log_group.nodes.name
}
