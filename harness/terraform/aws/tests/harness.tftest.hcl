mock_provider "aws" {
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  override_data {
    target = module.network.data.aws_availability_zones.available
    values = { names = ["us-east-1a", "us-east-1b", "us-east-1c"] }
  }
  override_data {
    target = module.network.data.aws_vpc.selected
    values = { cidr_block = "10.42.0.0/16" }
  }
  override_data {
    target = module.compute.module.instances.data.aws_ec2_instance_type.this
    values = { supported_architectures = ["x86_64"] }
  }
  override_data {
    target = module.compute.module.instances.data.aws_ssm_parameter.ami
    values = { value = "ami-0123456789abcdef0" }
  }
  override_data {
    target = module.client.module.instances.data.aws_ec2_instance_type.this
    values = { supported_architectures = ["x86_64"] }
  }
  override_data {
    target = module.client.module.instances.data.aws_ssm_parameter.ami
    values = { value = "ami-0123456789abcdef0" }
  }
}

mock_provider "random" {}

run "defaults_are_one_fargate_node_with_an_object_wal" {
  command = plan

  assert {
    condition     = length(output.endpoints) == 1 && length(output.node_instance_ids) == 0 && length(output.wal_volume_ids) == 0
    error_message = "expected one Fargate node and no instances or volumes"
  }
  assert {
    condition     = output.repository_url == null
    error_message = "expected no repository"
  }
}

run "nodes_alternate_over_the_zones_of_the_created_subnets" {
  command = plan

  variables {
    node_count = 4
  }

  assert {
    condition     = output.zones == { "1" = "us-east-1a", "2" = "us-east-1b", "3" = "us-east-1a", "4" = "us-east-1b" }
    error_message = "expected nodes to alternate over the two zones"
  }
}

run "an_instance_node_with_an_object_wal_gets_no_volume" {
  command = plan

  variables {
    launch_type = "EC2"
    node_count  = 2
  }

  assert {
    condition     = length(output.node_instance_ids) == 2 && length(output.wal_volume_ids) == 0
    error_message = "expected two instances and no volumes"
  }
}

run "a_disk_wal_gives_every_node_one_volume" {
  command = plan

  variables {
    launch_type = "EC2"
    wal         = "disk"
    node_count  = 3
  }

  assert {
    condition     = length(output.node_instance_ids) == 3
    error_message = "expected three instances"
  }
  assert {
    condition     = join(",", keys(output.wal_volume_ids)) == "1,2,3"
    error_message = "expected one volume for each node"
  }
}

run "a_disk_wal_on_fargate_is_rejected" {
  command = plan

  variables {
    wal = "disk"
  }

  expect_failures = [var.wal]
}

run "a_wal_volume_type_other_than_gp3_or_io2_is_rejected" {
  command = plan

  variables {
    launch_type     = "EC2"
    wal             = "disk"
    wal_volume_type = "st1"
  }

  expect_failures = [var.wal_volume_type]
}
