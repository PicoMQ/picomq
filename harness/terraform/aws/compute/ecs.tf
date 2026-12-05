resource "aws_cloudwatch_log_group" "pico" {
  name              = "/${var.project}/nodes"
  retention_in_days = 30

  tags = {
    Name = var.project
  }
}

resource "aws_ecs_cluster" "this" {
  count = local.fargate ? 1 : 0

  name = var.project

  setting {
    name  = "containerInsights"
    value = "enabled"
  }

  tags = {
    Name = var.project
  }
}
