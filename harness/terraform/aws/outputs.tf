output "endpoints" {
  value = { for key, node in module.network.nodes : key => "http://${node.host}" }
}

output "zones" {
  value = { for key, node in module.network.nodes : key => node.zone }
}

output "alb_dns_name" {
  value = module.network.alb_dns_name
}

output "kafka_bootstrap" {
  value = "${module.network.kafka_host}:${module.network.ports.kafka}"
}

output "kafka_brokers" {
  value = { for key, node in module.network.nodes : key => node.kafka_advertise }
}

output "kafka_nlb_dns_name" {
  value = module.network.kafka_nlb_dns_name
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

output "wal_volumes" {
  value = { for key, volume in module.storage.wal_volumes : key => volume.id }
}

output "repository_url" {
  value = module.compute.repository_url
}

output "node_instance_ids" {
  value = module.compute.instance_ids
}

output "log_group" {
  value = module.compute.log_group
}

output "client_instance_id" {
  value = module.clients.client_instance_id
}
