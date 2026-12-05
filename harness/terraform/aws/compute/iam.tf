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
  count = local.fargate ? 1 : 0

  name               = "${var.project}-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_task_assume.json

  tags = {
    Name = "${var.project}-execution"
  }
}

resource "aws_iam_role_policy_attachment" "execution_ecs" {
  count = local.fargate ? 1 : 0

  role       = aws_iam_role.execution[0].name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AmazonECSTaskExecutionRolePolicy"
}

resource "aws_iam_role_policy" "execution" {
  for_each = local.fargate ? var.execution_policies : {}

  name   = each.key
  role   = aws_iam_role.execution[0].id
  policy = each.value
}

resource "aws_iam_role" "task" {
  count = local.fargate ? 1 : 0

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
  for_each = local.fargate ? merge(var.task_policies, { exec = data.aws_iam_policy_document.task_exec.json }) : {}

  name   = each.key
  role   = aws_iam_role.task[0].id
  policy = each.value
}

data "aws_iam_policy_document" "instance_assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

data "aws_iam_policy_document" "instance_logs" {
  statement {
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.pico.arn}:*"]
  }
}

resource "aws_iam_role" "instance" {
  count = local.fargate ? 0 : 1

  name               = "${var.project}-node"
  assume_role_policy = data.aws_iam_policy_document.instance_assume.json

  tags = {
    Name = "${var.project}-node"
  }
}

resource "aws_iam_role_policy_attachment" "instance_ssm" {
  count = local.fargate ? 0 : 1

  role       = aws_iam_role.instance[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy_attachment" "instance_ecr" {
  count = local.fargate || var.ecr_registry == null ? 0 : 1

  role       = aws_iam_role.instance[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

resource "aws_iam_role_policy" "instance" {
  for_each = local.fargate ? {} : merge(
    var.task_policies,
    var.execution_policies,
    { logs = data.aws_iam_policy_document.instance_logs.json },
  )

  name   = each.key
  role   = aws_iam_role.instance[0].id
  policy = each.value
}

resource "aws_iam_instance_profile" "node" {
  count = local.fargate ? 0 : 1

  name = "${var.project}-node"
  role = aws_iam_role.instance[0].name
}
