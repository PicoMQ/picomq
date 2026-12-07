resource "aws_cloudwatch_log_group" "nodes" {
  name              = "/${var.project}/nodes"
  retention_in_days = 30

  tags = {
    Name = var.project
  }
}
