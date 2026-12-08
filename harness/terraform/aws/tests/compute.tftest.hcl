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
  vpc_id                  = "vpc-0123456789abcdef0"
  zone_id                 = "Z0123456789ABCDEFGHIJ"
  admin_domain            = "admin.picomq.internal"
  node_security_group     = "sg-0123456789abcdef0"
  node_target_group_arns  = { for i in range(1, 4) : tostring(i) => "arn:aws:elasticloadbalancing:us-east-1:111111111111:targetgroup/node-${i}/0123456789abcdef" }
  kafka_target_group_arns = { for i in range(1, 4) : tostring(i) => "arn:aws:elasticloadbalancing:us-east-1:111111111111:targetgroup/kafka-${i}/0123456789abcdef" }
  settings                = {}
  secrets                 = {}
  execution_policies      = {}
  task_policies           = {}
}

run "a_node_attaches_its_wal_volume" {
  command = plan

  module {
    source = "./compute"
  }

  variables {
    nodes = { for i in range(1, 4) : tostring(i) => {
      id              = i
      endpoint        = "http://pico-${i}.picomq.internal"
      admin_name      = "pico-${i}"
      admin_host      = "pico-${i}.admin.picomq.internal"
      admin_endpoint  = "http://pico-${i}.admin.picomq.internal:9090"
      kafka_advertise = "kafka.picomq.internal:${9091 + i}"
      subnet_id       = "subnet-1"
    } }
    wal_volume_ids = { for i in range(1, 4) : tostring(i) => format("vol-%017d", i) }
  }

  assert {
    condition     = join(",", keys(aws_volume_attachment.wal)) == "1,2,3"
    error_message = "expected one attachment for each node"
  }
  assert {
    condition     = local.wal_devices["2"] == "/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_vol00000000000000002"
    error_message = "expected a node to find its volume by the volume id"
  }
  assert {
    condition     = alltrue([for key in ["1", "2", "3"] : local.environment[key].PICO_WAL == "0@disk:///dev/wal"])
    error_message = "expected every node with a volume to keep its WAL on it"
  }
  assert {
    condition     = local.environment["2"].PICO_ADMIN_ADDRESS == "http://pico-2.admin.picomq.internal:9090"
    error_message = "expected a node to advertise its admin name"
  }
  assert {
    condition     = join(",", keys(aws_route53_record.admin)) == "1,2,3"
    error_message = "expected an admin record for every instance node"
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
      admin_name      = "pico-${i}"
      admin_host      = "pico-${i}.admin.picomq.internal"
      admin_endpoint  = "http://pico-${i}.admin.picomq.internal:9090"
      kafka_advertise = "kafka.picomq.internal:${9091 + i}"
      subnet_id       = "subnet-1"
    } }
    wal_volume_ids = {}
  }

  assert {
    condition     = length(aws_volume_attachment.wal) == 0
    error_message = "expected no attachment"
  }
  assert {
    condition     = !contains(keys(local.environment["1"]), "PICO_WAL")
    error_message = "expected a node without a volume to keep its WAL in the bucket"
  }
}
