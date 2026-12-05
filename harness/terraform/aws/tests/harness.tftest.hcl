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
    target = module.compute.data.aws_ec2_instance_type.node
    values = { supported_architectures = ["x86_64"] }
  }
  override_data {
    target = module.compute.data.aws_ssm_parameter.node_ami
    values = { value = "ami-0123456789abcdef0" }
  }
  override_data {
    target = module.clients.data.aws_ec2_instance_type.client
    values = { supported_architectures = ["x86_64"] }
  }
  override_data {
    target = module.clients.data.aws_ssm_parameter.client_ami
    values = { value = "ami-0123456789abcdef0" }
  }
}

mock_provider "random" {}

run "defaults_are_one_fargate_node_with_an_object_wal" {
  command = plan

  assert {
    condition     = length(output.endpoints) == 1 && length(output.node_instance_ids) == 0 && length(output.wal_volumes) == 0
    error_message = "expected one Fargate node and no instances or volumes"
  }
  assert {
    condition     = output.repository_url == null
    error_message = "expected no repository"
  }
}

run "nodes_spread_over_every_zone_by_default" {
  command = plan

  variables {
    node_count = 4
  }

  assert {
    condition     = output.zones == { "1" = "us-east-1a", "2" = "us-east-1b", "3" = "us-east-1a", "4" = "us-east-1b" }
    error_message = "expected nodes to alternate over the two zones"
  }
}

run "a_block_wal_zone_shares_every_volume" {
  command = plan

  variables {
    launch_type   = "EC2"
    wal           = "block"
    node_count    = 3
    zone_count    = 1
    create_client = true
    settings      = { PICO_NODE_TIMEOUT_SEC = "10" }
  }

  assert {
    condition     = output.zones == { "1" = "us-east-1a", "2" = "us-east-1a", "3" = "us-east-1a" }
    error_message = "expected one zone"
  }
  assert {
    condition     = length(output.node_instance_ids) == 3 && length(output.wal_volumes) == 3
    error_message = "expected three instances and three volumes"
  }
  assert {
    condition     = length(module.compute.volume_attachments) == 9
    error_message = "expected every volume attached to every node"
  }
}

run "two_block_wal_zones_share_volumes_only_inside_a_zone" {
  command = plan

  variables {
    launch_type = "EC2"
    wal         = "block"
    node_count  = 5
    zone_count  = 2
  }

  assert {
    condition     = length(module.compute.volume_attachments) == 13
    error_message = "expected 3x3 attachments in one zone and 2x2 in the other"
  }
}

run "a_block_wal_on_fargate_is_rejected" {
  command = plan

  variables {
    wal = "block"
  }

  expect_failures = [var.wal]
}

run "more_zones_than_subnets_is_rejected" {
  command = plan

  variables {
    zone_count = 3
  }

  expect_failures = [var.zone_count]
}

run "an_existing_postgres_and_bucket_create_neither" {
  command = plan

  variables {
    postgres_url = "postgres://picomq:secret@db.example.com:5432/picomq"
    bucket       = "existing-bucket"
  }

  assert {
    condition     = output.bucket == "existing-bucket" && output.postgres_address == null
    error_message = "expected the given bucket and no database"
  }
}
