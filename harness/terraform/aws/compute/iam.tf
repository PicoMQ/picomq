data "aws_iam_policy_document" "ecs_task_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "execution" {
  count = var.fargate ? 1 : 0

  name               = "${var.project}-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_task_assume.json

  tags = {
    Name = "${var.project}-execution"
  }
}

resource "aws_iam_role_policy_attachment" "execution_ecs" {
  count = var.fargate ? 1 : 0

  role       = aws_iam_role.execution[0].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "execution" {
  for_each = var.fargate ? var.execution_policies : {}

  name   = each.key
  role   = aws_iam_role.execution[0].id
  policy = each.value
}

resource "aws_iam_role" "task" {
  count = var.fargate ? 1 : 0

  name               = "${var.project}-task"
  assume_role_policy = data.aws_iam_policy_document.ecs_task_assume.json

  tags = {
    Name = "${var.project}-task"
  }
}

data "aws_iam_policy_document" "task_exec" {
  statement {
    actions = [
      "ssmmessages:CreateControlChannel",
      "ssmmessages:CreateDataChannel",
      "ssmmessages:OpenControlChannel",
      "ssmmessages:OpenDataChannel",
    ]
    resources = ["*"]
  }
}

resource "aws_iam_role_policy" "task" {
  for_each = var.fargate ? merge(var.task_policies, { exec = data.aws_iam_policy_document.task_exec.json }) : {}

  name   = each.key
  role   = aws_iam_role.task[0].id
  policy = each.value
}

data "aws_iam_policy_document" "instance_logs" {
  statement {
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.nodes.arn}:*"]
  }
}
