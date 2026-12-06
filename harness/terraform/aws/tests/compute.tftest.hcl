mock_provider "aws" {
  mock_data "aws_iam_policy_document" {
    defaults = { json = "{\"Version\":\"2012-10-17\",\"Statement\":[]}" }
  }
  override_data {
    target = module.instances.data.aws_ec2_instance_type.this
    values = { supported_architectures = ["x86_64"] }
  }
  override_data {
    target = module.instances.data.aws_ssm_parameter.ami
    values = { value = "ami-0123456789abcdef0" }
  }
}

variables {
  project                 = "picomq"
  region                  = "us-east-1"
  image                   = "ghcr.io/picomq/picomq:latest"
  ecr                     = null
  create_repository       = false
  fargate                 = false
  cpu_architecture        = "X86_64"
  task_cpu                = 512
  task_memory             = 1024
  instance_type           = "m7i.large"
  force_destroy           = true
  ports                   = { http = 4437, admin = 9090, kafka = 9092 }
  node_security_group     = "sg-0123456789abcdef0"
  node_target_group_arns  = { for i in range(1, 18) : tostring(i) => "arn:aws:elasticloadbalancing:us-east-1:111111111111:targetgroup/node-${i}/0123456789abcdef" }
  kafka_target_group_arns = { for i in range(1, 18) : tostring(i) => "arn:aws:elasticloadbalancing:us-east-1:111111111111:targetgroup/kafka-${i}/0123456789abcdef" }
  settings                = {}
  secrets                 = {}
  execution_policies      = {}
  task_policies           = {}
}

run "a_block_wal_zone_of_sixteen_nodes_is_accepted" {
  command = plan

  module {
    source = "./compute"
  }

  variables {
    nodes = { for i in range(1, 17) : tostring(i) => {
      id              = i
      endpoint        = "http://pico-${i}.picomq.internal"
      kafka_advertise = "kafka.picomq.internal:${9091 + i}"
      subnet_id       = "subnet-1"
      zone            = "us-east-1a"
    } }
    wal_volumes = { for i in range(1, 17) : tostring(i) => {
      id   = format("vol-%017d", i)
      zone = "us-east-1a"
    } }
  }

  assert {
    condition     = output.wal_attachments["16"] == [for i in range(1, 17) : tostring(i)]
    error_message = "expected node 16 to attach all sixteen volumes in node order"
  }
}

run "a_block_wal_zone_of_seventeen_nodes_is_rejected" {
  command = plan

  module {
    source = "./compute"
  }

  variables {
    nodes = { for i in range(1, 18) : tostring(i) => {
      id              = i
      endpoint        = "http://pico-${i}.picomq.internal"
      kafka_advertise = "kafka.picomq.internal:${9091 + i}"
      subnet_id       = "subnet-1"
      zone            = "us-east-1a"
    } }
    wal_volumes = { for i in range(1, 18) : tostring(i) => {
      id   = format("vol-%017d", i)
      zone = "us-east-1a"
    } }
  }

  expect_failures = [aws_volume_attachment.wal]
}

run "a_block_wal_node_alone_in_its_zone_is_rejected" {
  command = plan

  module {
    source = "./compute"
  }

  variables {
    nodes = { for i in range(1, 4) : tostring(i) => {
      id              = i
      endpoint        = "http://pico-${i}.picomq.internal"
      kafka_advertise = "kafka.picomq.internal:${9091 + i}"
      subnet_id       = "subnet-${i}"
      zone            = i == 2 ? "us-east-1b" : "us-east-1a"
    } }
    wal_volumes = { for i in range(1, 4) : tostring(i) => {
      id   = format("vol-%017d", i)
      zone = i == 2 ? "us-east-1b" : "us-east-1a"
    } }
  }

  expect_failures = [aws_volume_attachment.wal]
}
