moved {
  from = aws_lb.this
  to   = module.network.aws_lb.this
}

moved {
  from = aws_lb_listener.http
  to   = module.network.aws_lb_listener.http
}

moved {
  from = aws_lb_target_group.node
  to   = module.network.aws_lb_target_group.node
}

moved {
  from = aws_lb_listener_rule.node
  to   = module.network.aws_lb_listener_rule.node
}

moved {
  from = aws_lb.kafka
  to   = module.network.aws_lb.kafka
}

moved {
  from = aws_lb_target_group.kafka
  to   = module.network.aws_lb_target_group.kafka
}

moved {
  from = aws_lb_listener.kafka
  to   = module.network.aws_lb_listener.kafka
}

moved {
  from = aws_route53_zone.this
  to   = module.network.aws_route53_zone.this
}

moved {
  from = aws_route53_record.node
  to   = module.network.aws_route53_record.node
}

moved {
  from = aws_route53_record.kafka
  to   = module.network.aws_route53_record.kafka
}

moved {
  from = aws_vpc.this
  to   = module.network.aws_vpc.this
}

moved {
  from = aws_internet_gateway.this
  to   = module.network.aws_internet_gateway.this
}

moved {
  from = aws_subnet.public
  to   = module.network.aws_subnet.public
}

moved {
  from = aws_subnet.private
  to   = module.network.aws_subnet.private
}

moved {
  from = aws_eip.nat
  to   = module.network.aws_eip.nat
}

moved {
  from = aws_nat_gateway.this
  to   = module.network.aws_nat_gateway.this
}

moved {
  from = aws_route_table.public
  to   = module.network.aws_route_table.public
}

moved {
  from = aws_route.public_internet
  to   = module.network.aws_route.public_internet
}

moved {
  from = aws_route_table_association.public
  to   = module.network.aws_route_table_association.public
}

moved {
  from = aws_route_table.private
  to   = module.network.aws_route_table.private
}

moved {
  from = aws_route.private_nat
  to   = module.network.aws_route.private_nat
}

moved {
  from = aws_route_table_association.private
  to   = module.network.aws_route_table_association.private
}

moved {
  from = aws_vpc_endpoint.s3
  to   = module.network.aws_vpc_endpoint.s3
}

moved {
  from = aws_security_group.alb
  to   = module.network.aws_security_group.alb
}

moved {
  from = aws_security_group.task
  to   = module.network.aws_security_group.node
}

moved {
  from = aws_security_group.rds
  to   = module.network.aws_security_group.postgres[0]
}

moved {
  from = aws_s3_bucket.data
  to   = module.storage.aws_s3_bucket.data[0]
}

moved {
  from = aws_s3_bucket_public_access_block.data
  to   = module.storage.aws_s3_bucket_public_access_block.data[0]
}

moved {
  from = aws_s3_bucket_server_side_encryption_configuration.data
  to   = module.storage.aws_s3_bucket_server_side_encryption_configuration.data[0]
}

moved {
  from = aws_s3_bucket_ownership_controls.data
  to   = module.storage.aws_s3_bucket_ownership_controls.data[0]
}

moved {
  from = aws_db_subnet_group.meta
  to   = module.storage.aws_db_subnet_group.meta[0]
}

moved {
  from = aws_db_parameter_group.meta
  to   = module.storage.aws_db_parameter_group.meta[0]
}

moved {
  from = aws_db_instance.meta
  to   = module.storage.aws_db_instance.meta[0]
}

moved {
  from = random_bytes.bootstrap_secret
  to   = module.storage.random_bytes.bootstrap_secret
}

moved {
  from = aws_secretsmanager_secret.bootstrap
  to   = module.storage.aws_secretsmanager_secret.bootstrap
}

moved {
  from = aws_secretsmanager_secret_version.bootstrap
  to   = module.storage.aws_secretsmanager_secret_version.bootstrap
}

moved {
  from = aws_cloudwatch_log_group.pico
  to   = module.compute.aws_cloudwatch_log_group.nodes
}

moved {
  from = aws_ecs_cluster.this
  to   = module.compute.aws_ecs_cluster.this[0]
}

moved {
  from = aws_ecs_task_definition.node
  to   = module.compute.aws_ecs_task_definition.node
}

moved {
  from = aws_ecs_service.node
  to   = module.compute.aws_ecs_service.node
}

moved {
  from = aws_iam_role.execution
  to   = module.compute.aws_iam_role.execution[0]
}

moved {
  from = aws_iam_role_policy_attachment.execution_ecs
  to   = module.compute.aws_iam_role_policy_attachment.execution_ecs[0]
}

moved {
  from = aws_iam_role_policy.execution_secrets
  to   = module.compute.aws_iam_role_policy.execution["secrets"]
}

moved {
  from = aws_iam_role.task
  to   = module.compute.aws_iam_role.task[0]
}

moved {
  from = aws_iam_role_policy.task_s3
  to   = module.compute.aws_iam_role_policy.task["s3"]
}

moved {
  from = aws_iam_role_policy.task_exec
  to   = module.compute.aws_iam_role_policy.task["exec"]
}
