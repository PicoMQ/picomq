data "aws_ec2_instance_type" "node" {
  count = local.fargate ? 0 : 1

  instance_type = var.instance_type
}

data "aws_ssm_parameter" "node_ami" {
  count = local.fargate ? 0 : 1

  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-6.12-${data.aws_ec2_instance_type.node[0].supported_architectures[0]}"
}

resource "aws_instance" "node" {
  for_each = local.instance_nodes

  ami                    = data.aws_ssm_parameter.node_ami[0].value
  instance_type          = var.instance_type
  subnet_id              = each.value.subnet_id
  vpc_security_group_ids = [var.node_security_group]
  iam_instance_profile   = aws_iam_instance_profile.node[0].name

  metadata_options {
    http_tokens = "required"
  }

  root_block_device {
    volume_size = 20
    encrypted   = true
  }

  user_data_replace_on_change = true
  user_data = templatefile("${path.module}/node.sh.tftpl", {
    image        = var.image
    region       = var.region
    ecr_registry = var.ecr_registry
    environment  = local.environment[each.key]
    secrets      = var.secrets
    log_group    = aws_cloudwatch_log_group.pico.name
    log_stream   = "node-${each.key}"
    devices = {
      for owner, volume in local.zone_volumes[each.key] : local.wal_devices[owner] => replace(volume.id, "-", "")
    }
  })

  depends_on = [aws_iam_role_policy.instance]

  tags = {
    Name = "${var.project}-${each.key}"
  }
}

resource "aws_volume_attachment" "wal" {
  for_each = local.attachments

  device_name = each.value.device_name
  volume_id   = each.value.volume_id
  instance_id = aws_instance.node[each.value.node].id
}

resource "aws_lb_target_group_attachment" "node" {
  for_each = local.instance_nodes

  target_group_arn = var.node_target_group_arns[each.key]
  target_id        = aws_instance.node[each.key].private_ip
  port             = var.ports.http
}

resource "aws_lb_target_group_attachment" "kafka" {
  for_each = local.instance_nodes

  target_group_arn = var.kafka_target_group_arns[each.key]
  target_id        = aws_instance.node[each.key].private_ip
  port             = var.ports.kafka
}
