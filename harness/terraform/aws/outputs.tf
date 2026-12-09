output "endpoints" {
  value = { for key, node in module.network.nodes : key => node.endpoint }
}

output "http_dns_name" {
  value = module.network.http_dns_name
}

output "kafka_bootstrap" {
  value = "${module.network.kafka_host}:${module.network.ports.kafka}"
}

output "kafka_brokers" {
  value = { for key, node in module.network.nodes : key => node.kafka_advertise }
}

output "kafka_dns_name" {
  value = module.network.kafka_dns_name
}

output "vpc_id" {
  value = module.network.vpc_id
}

output "private_subnet_ids" {
  value = module.network.private_subnet_ids
}

output "bucket" {
  value = module.storage.bucket
}

output "postgres_address" {
  value = module.storage.postgres_address
}

output "bootstrap_secret_arn" {
  value = module.storage.bootstrap_secret_arn
}

output "node_security_group" {
  value = module.network.node_security_group
}

output "admin_endpoints" {
  value = { for key, node in module.network.nodes : key => node.admin_endpoint }
}

output "log_group" {
  value = module.compute.log_group
}

