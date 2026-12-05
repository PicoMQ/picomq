output "vpc_id" {
  value = local.vpc_id
}

output "private_subnet_ids" {
  value = local.private_subnet_ids

  depends_on = [aws_route.private_nat, aws_route_table_association.private, aws_vpc_endpoint.s3]
}

output "nodes" {
  value = local.nodes

  depends_on = [aws_route.private_nat, aws_route_table_association.private, aws_vpc_endpoint.s3]
}

output "ports" {
  value = local.ports
}

output "node_security_group" {
  value = aws_security_group.node.id
}

output "postgres_security_group" {
  value = one(aws_security_group.postgres[*].id)
}

output "client_security_group" {
  value = one(aws_security_group.client[*].id)
}

output "node_target_group_arns" {
  value = { for key, group in aws_lb_target_group.node : key => group.arn }

  depends_on = [aws_lb_listener_rule.node]
}

output "kafka_target_group_arns" {
  value = { for key, group in aws_lb_target_group.kafka : key => group.arn }

  depends_on = [aws_lb_listener.kafka]
}

output "alb_dns_name" {
  value = aws_lb.this.dns_name
}

output "kafka_host" {
  value = local.kafka_host
}

output "kafka_nlb_dns_name" {
  value = aws_lb.kafka.dns_name
}
