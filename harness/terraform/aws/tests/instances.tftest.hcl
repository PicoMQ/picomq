mock_provider "aws" {
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  override_data {
    target = data.aws_ec2_instance_type.this
    values = { supported_architectures = ["arm64"] }
  }
}

variables {
  name           = "picomq-node"
  region         = "us-east-1"
  instance_type  = "m7g.large"
  security_group = "sg-0123456789abcdef0"
  image          = "ghcr.io/picomq/picomq:latest"
  ecr            = null
  policies       = { bucket = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  instances = {
    one = {
      name      = "picomq-1"
      subnet_id = "subnet-1"
      user_data = "echo started"
    }
  }
}

run "no_instances_create_no_role" {
  command = plan

  module {
    source = "./instances"
  }

  variables {
    instances = {}
  }

  assert {
    condition     = length(aws_iam_role.this) == 0 && length(aws_iam_role_policy.this) == 0 && length(aws_instance.this) == 0
    error_message = "expected nothing to be created"
  }
}

run "the_image_follows_the_architecture_of_the_instance_type" {
  command = plan

  module {
    source = "./instances"
  }

  assert {
    condition     = endswith(data.aws_ssm_parameter.ami[0].name, "-arm64")
    error_message = "expected the arm64 image"
  }
}

run "user_data_sets_the_host_up_before_the_given_script" {
  command = plan

  module {
    source = "./instances"
  }

  assert {
    condition     = startswith(aws_instance.this["one"].user_data, "#!/bin/bash") && endswith(aws_instance.this["one"].user_data, "echo started")
    error_message = "expected the setup script first and the given script last"
  }
  assert {
    condition     = !strcontains(aws_instance.this["one"].user_data, "docker login")
    error_message = "expected no registry login for an image outside ECR"
  }
  assert {
    condition     = length(aws_iam_role_policy_attachment.ecr) == 0
    error_message = "expected no ECR policy for an image outside ECR"
  }
}

run "an_ecr_image_is_pulled_after_a_login_in_the_region_of_its_registry" {
  command = plan

  module {
    source = "./instances"
  }

  variables {
    image = "111111111111.dkr.ecr.eu-west-1.amazonaws.com/picomq:branch"
    ecr = {
      registry = "111111111111.dkr.ecr.eu-west-1.amazonaws.com"
      region   = "eu-west-1"
    }
  }

  assert {
    condition = strcontains(
      aws_instance.this["one"].user_data,
      "aws ecr get-login-password --region eu-west-1 | docker login --username AWS --password-stdin 111111111111.dkr.ecr.eu-west-1.amazonaws.com",
    )
    error_message = "expected a login to the registry in its own region"
  }
  assert {
    condition     = length(aws_iam_role_policy_attachment.ecr) == 1
    error_message = "expected the ECR read policy"
  }
}
