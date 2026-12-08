resource "aws_ecs_cluster" "this" {
  count = var.fargate ? 1 : 0

  name = var.project

  setting {
    name  = "containerInsights"
    value = "enabled"
  }

  tags = {
    Name = var.project
  }
}

resource "aws_service_discovery_private_dns_namespace" "admin" {
  count = var.fargate ? 1 : 0

  name = var.admin_domain
  vpc  = var.vpc_id

  tags = {
    Name = "${var.project}-admin"
  }
}

resource "aws_service_discovery_service" "admin" {
  for_each = local.fargate_nodes

  name          = each.value.admin_name
  force_destroy = var.force_destroy

  dns_config {
    namespace_id   = aws_service_discovery_private_dns_namespace.admin[0].id
    routing_policy = "MULTIVALUE"

    dns_records {
      ttl  = local.admin_ttl
      type = "A"
    }
  }

  tags = {
    Name = "${var.project}-${each.key}"
  }
}

resource "aws_ecs_task_definition" "node" {
  for_each = local.fargate_nodes

  family                   = "${var.project}-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = tostring(var.task_cpu)
  memory                   = tostring(var.task_memory)
  execution_role_arn       = aws_iam_role.execution[0].arn
  task_role_arn            = aws_iam_role.task[0].arn

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = var.cpu_architecture
  }

  container_definitions = jsonencode([
    {
      name      = local.container
      image     = var.image
      essential = true
      portMappings = [
        for port in values(var.ports) : { containerPort = port, hostPort = port, protocol = "tcp" }
      ]
      environment = [for name, value in local.environment[each.key] : { name = name, value = value }]
      secrets     = [for name, secret in var.secrets : { name = name, valueFrom = secret }]
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          "awslogs-group"         = aws_cloudwatch_log_group.nodes.name
          "awslogs-region"        = var.region
          "awslogs-stream-prefix" = "node-${each.key}"
        }
      }
    }
  ])

  tags = {
    Name = "${var.project}-${each.key}"
  }
}

resource "aws_ecs_service" "node" {
  for_each = local.fargate_nodes

  name            = "${var.project}-${each.key}"
  cluster         = aws_ecs_cluster.this[0].id
  task_definition = aws_ecs_task_definition.node[each.key].arn
  desired_count   = 1
  launch_type     = "FARGATE"

  platform_version = "LATEST"

  enable_execute_command = true

  deployment_minimum_healthy_percent = 0
  deployment_maximum_percent         = 100

  deployment_circuit_breaker {
    enable   = true
    rollback = true
  }

  network_configuration {
    subnets          = [each.value.subnet_id]
    security_groups  = [var.node_security_group]
    assign_public_ip = false
  }

  service_registries {
    registry_arn = aws_service_discovery_service.admin[each.key].arn
  }

  load_balancer {
    target_group_arn = var.node_target_group_arns[each.key]
    container_name   = local.container
    container_port   = var.ports.http
  }

  load_balancer {
    target_group_arn = var.kafka_target_group_arns[each.key]
    container_name   = local.container
    container_port   = var.ports.kafka
  }

  depends_on = [aws_iam_role_policy.execution, aws_iam_role_policy.task]

  tags = {
    Name = "${var.project}-${each.key}"
  }
}
