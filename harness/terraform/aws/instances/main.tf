locals {
  create = length(var.instances) > 0

  setup = templatefile("${path.module}/setup.sh.tftpl", {
    region = var.region
    image  = var.image
    ecr    = var.ecr
  })
}

data "aws_ec2_instance_type" "this" {
  count = local.create ? 1 : 0

  instance_type = var.instance_type
}

data "aws_ssm_parameter" "ami" {
  count = local.create ? 1 : 0

  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-6.12-${contains(data.aws_ec2_instance_type.this[0].supported_architectures, "arm64") ? "arm64" : "x86_64"}"
}

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]

    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "this" {
  count = local.create ? 1 : 0

  name               = var.name
  assume_role_policy = data.aws_iam_policy_document.assume.json

  tags = {
    Name = var.name
  }
}

resource "aws_iam_role_policy_attachment" "ssm" {
  count = local.create ? 1 : 0

  role       = aws_iam_role.this[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy_attachment" "ecr" {
  count = local.create && var.ecr != null ? 1 : 0

  role       = aws_iam_role.this[0].name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

resource "aws_iam_role_policy" "this" {
  for_each = local.create ? var.policies : {}

  name   = each.key
  role   = aws_iam_role.this[0].id
  policy = each.value
}

resource "aws_iam_instance_profile" "this" {
  count = local.create ? 1 : 0

  name = var.name
  role = aws_iam_role.this[0].name
}

resource "aws_instance" "this" {
  for_each = var.instances

  ami                    = data.aws_ssm_parameter.ami[0].value
  instance_type          = var.instance_type
  subnet_id              = each.value.subnet_id
  vpc_security_group_ids = [var.security_group]
  iam_instance_profile   = aws_iam_instance_profile.this[0].name

  metadata_options {
    http_tokens = "required"
  }

  root_block_device {
    volume_size = 20
    encrypted   = true
  }

  user_data_replace_on_change = true
  user_data                   = join("\n", [local.setup, each.value.user_data])

  depends_on = [
    aws_iam_role_policy.this,
    aws_iam_role_policy_attachment.ssm,
    aws_iam_role_policy_attachment.ecr,
  ]

  tags = {
    Name = each.value.name
  }

  lifecycle {
    ignore_changes = [ami]
  }
}
