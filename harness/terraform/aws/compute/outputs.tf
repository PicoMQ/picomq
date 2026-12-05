output "repository_url" {
  value = one(aws_ecr_repository.this[*].repository_url)
}

output "instance_ids" {
  value = module.instances.ids
}

output "admin_endpoints" {
  value = { for key, ip in module.instances.private_ips : key => "http://${ip}:${var.ports.admin}" }
}

output "log_group" {
  value = aws_cloudwatch_log_group.nodes.name
}

output "wal_attachments" {
  value = local.zone_owners
}
