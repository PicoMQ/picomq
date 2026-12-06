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
  node_target_group_arns  = { for i in range(1, 4) : tostring(i) => "arn:aws:elasticloadbalancing:us-east-1:111111111111:targetgroup/node-${i}/0123456789abcdef" }
  kafka_target_group_arns = { for i in range(1, 4) : tostring(i) => "arn:aws:elasticloadbalancing:us-east-1:111111111111:targetgroup/kafka-${i}/0123456789abcdef" }
  settings                = {}
  secrets                 = {}
  execution_policies      = {}
  task_policies           = {}
}

run "a_node_attaches_its_own_wal_volume_only" {
  command = plan

  module {
    source = "./compute"
  }

  variables {
    nodes = { for i in range(1, 4) : tostring(i) => {
      id              = i
      endpoint        = "http://pico-${i}.picomq.internal"
      kafka_advertise = "kafka.picomq.internal:${9091 + i}"
      subnet_id       = "subnet-1"
      zone            = "us-east-1a"
    } }
    wal_volumes = { for i in range(1, 4) : tostring(i) => format("vol-%017d", i) }
  }

  assert {
    condition     = keys(aws_volume_attachment.wal) == tolist(["1", "2", "3"])
    error_message = "expected one attachment for each node"
  }
  assert {
    condition     = alltrue([for key, attachment in aws_volume_attachment.wal : attachment.volume_id == format("vol-%017d", tonumber(key))])
    error_message = "expected a node to attach the volume of its own id"
  }
}

run "a_node_without_a_wal_volume_attaches_none" {
  command = plan

  module {
    source = "./compute"
  }

  variables {
    nodes = { for i in range(1, 3) : tostring(i) => {
      id              = i
      endpoint        = "http://pico-${i}.picomq.internal"
      kafka_advertise = "kafka.picomq.internal:${9091 + i}"
      subnet_id       = "subnet-1"
      zone            = "us-east-1a"
    } }
    wal_volumes = {}
  }

  assert {
    condition     = length(aws_volume_attachment.wal) == 0
    error_message = "expected no attachment"
  }
}
