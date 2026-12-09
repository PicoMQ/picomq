terraform {
  required_version = ">= 1.15.8"

  backend "s3" {
    bucket       = "picomq-terraform-state"
    key          = "verify/access.tfstate"
    region       = "us-east-1"
    encrypt      = true
    use_lockfile = true
  }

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

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "repository" {
  type    = string
  default = "PicoMQ@299949434/picomq@1330399989"
}

variable "environment" {
  type    = string
  default = "aws-verify"
}

data "aws_caller_identity" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
}

resource "aws_iam_openid_connect_provider" "github" {
  url            = "https://token.actions.githubusercontent.com"
  client_id_list = ["sts.amazonaws.com"]
}

data "aws_iam_policy_document" "trust" {
  statement {
    actions = ["sts:AssumeRoleWithWebIdentity"]

    principals {
      type        = "Federated"
      identifiers = [aws_iam_openid_connect_provider.github.arn]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:aud"
      values   = ["sts.amazonaws.com"]
    }

    condition {
      test     = "StringEquals"
      variable = "token.actions.githubusercontent.com:sub"
      values   = ["repo:${var.repository}:environment:${var.environment}"]
    }
  }
}

resource "aws_iam_role" "verify" {
  name                 = "picomq-verify-github"
  assume_role_policy   = data.aws_iam_policy_document.trust.json
  max_session_duration = 14400
}

resource "aws_iam_role_policy_attachment" "verify" {
  role       = aws_iam_role.verify.name
  policy_arn = "arn:aws:iam::aws:policy/PowerUserAccess"
}

data "aws_iam_policy_document" "roles" {
  statement {
    actions = ["iam:*"]
    resources = [
      "arn:aws:iam::${local.account}:role/picomq-verify-*",
      "arn:aws:iam::${local.account}:instance-profile/picomq-verify-*",
    ]
  }

  statement {
    effect    = "Deny"
    actions   = ["iam:*"]
    resources = [aws_iam_role.verify.arn]
  }
}

resource "aws_iam_role_policy" "roles" {
  name   = "roles"
  role   = aws_iam_role.verify.id
  policy = data.aws_iam_policy_document.roles.json
}

resource "aws_ecr_repository" "verify" {
  name         = "picomq-verify"
  force_delete = true
}

resource "aws_ecr_lifecycle_policy" "verify" {
  repository = aws_ecr_repository.verify.name

  policy = jsonencode({
    rules = [{
      rulePriority = 1
      description  = "Keep the images of the last ten runs"
      selection = {
        tagStatus   = "any"
        countType   = "imageCountMoreThan"
        countNumber = 20
      }
      action = { type = "expire" }
    }]
  })
}

output "role_arn" {
  value = aws_iam_role.verify.arn
}

output "repository_url" {
  value = aws_ecr_repository.verify.repository_url
}
