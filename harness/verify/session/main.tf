terraform {
  required_version = ">= 1.15.8"

  backend "s3" {}

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.61.0"
    }
  }
}

provider "aws" {
  region = var.region
}

locals {
  project = "picomq-verify-${var.wal}"
}

module "harness" {
  source = "../../terraform/aws"

  project           = local.project
  region            = var.region
  image             = var.node_image
  node_count        = 3
  launch_type       = "EC2"
  instance_type     = "m7i.large"
  wal               = var.wal
  wal_volume_size   = 8
  postgres_multi_az = false
  force_destroy     = true

  settings = {
    PICO_HEARTBEAT_INTERVAL_SEC = "1"
    PICO_NODE_TIMEOUT_SEC       = "10"
  }
}

data "aws_instance" "node" {
  for_each = module.harness.endpoints

  filter {
    name   = "tag:Name"
    values = ["${local.project}-${each.key}"]
  }

  filter {
    name   = "instance-state-name"
    values = ["running"]
  }

  depends_on = [module.harness]
}

locals {
  nodes = sort(keys(module.harness.endpoints))

  environment = {
    AWS_REGION            = var.region
    PICO_ENDPOINT         = module.harness.endpoints[local.nodes[0]]
    PICO_ADMIN_ENDPOINT   = module.harness.admin_endpoints[local.nodes[0]]
    PICO_ADMINS           = join(",", [for key in local.nodes : module.harness.admin_endpoints[key]])
    PICO_KAFKA            = module.harness.kafka_bootstrap
    PICO_NODE_INSTANCES   = join(",", [for key in local.nodes : "${key}=${data.aws_instance.node[key].id}"])
    PICO_WAL              = var.wal
    PICO_FAULTS           = "/usr/local/bin/faults.sh"
    PICO_AUTH             = "required"
    PICO_NODE_TIMEOUT_SEC = "10"
  }
}

data "aws_ssm_parameter" "ami" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-6.12-x86_64"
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

data "aws_iam_policy_document" "tester" {
  statement {
    actions   = ["ssm:SendCommand", "ssm:GetCommandInvocation", "ssm:ListCommandInvocations"]
    resources = ["*"]
  }

  statement {
    actions   = ["ec2:StopInstances", "ec2:StartInstances", "ec2:DescribeInstances"]
    resources = ["*"]
  }

  statement {
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [module.harness.bootstrap_secret_arn]
  }

  statement {
    actions   = ["s3:PutObject"]
    resources = ["arn:aws:s3:::${module.harness.bucket}/verify/*"]
  }

  statement {
    actions   = ["s3:GetBucketLocation"]
    resources = ["arn:aws:s3:::${module.harness.bucket}"]
  }
}

resource "aws_iam_role" "tester" {
  name               = "${local.project}-tester"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.tester.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy_attachment" "ecr" {
  role       = aws_iam_role.tester.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonEC2ContainerRegistryReadOnly"
}

resource "aws_iam_role_policy" "tester" {
  name   = "tester"
  role   = aws_iam_role.tester.id
  policy = data.aws_iam_policy_document.tester.json
}

resource "aws_iam_instance_profile" "tester" {
  name = "${local.project}-tester"
  role = aws_iam_role.tester.name
}

resource "aws_security_group" "tester" {
  name_prefix = "${local.project}-tester-"
  vpc_id      = module.harness.vpc_id

  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "tester" {
  ami                    = data.aws_ssm_parameter.ami.value
  instance_type          = "c7i.2xlarge"
  subnet_id              = module.harness.private_subnet_ids[0]
  vpc_security_group_ids = [aws_security_group.tester.id]
  iam_instance_profile   = aws_iam_instance_profile.tester.name

  instance_initiated_shutdown_behavior = "terminate"

  metadata_options {
    http_tokens                 = "required"
    http_put_response_hop_limit = 2
  }

  user_data = templatefile("${path.module}/tester.sh.tftpl", {
    lifetime    = var.lifetime
    region      = var.region
    image       = var.checks_image
    registry    = split("/", var.checks_image)[0]
    secret      = module.harness.bootstrap_secret_arn
    environment = local.environment
  })

  user_data_replace_on_change = true

  tags = { Name = "${local.project}-tester" }

  depends_on = [aws_iam_role_policy_attachment.ssm, aws_iam_role_policy_attachment.ecr]
}
