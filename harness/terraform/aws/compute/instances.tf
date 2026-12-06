module "instances" {
  source = "../instances"

  name           = "${var.project}-node"
  region         = var.region
  instance_type  = var.instance_type
  security_group = var.node_security_group
  image          = var.image
  ecr            = var.ecr

  policies = var.fargate ? {} : merge(
    var.task_policies,
    var.execution_policies,
    { logs = data.aws_iam_policy_document.instance_logs.json },
  )

  instances = {
    for key, node in local.instance_nodes : key => {
      name      = "${var.project}-${key}"
      subnet_id = node.subnet_id
      user_data = templatefile("${path.module}/node.sh.tftpl", {
        image       = var.image
        container   = local.container
        region      = var.region
        environment = local.environment[key]
        secrets     = var.secrets
        log_group   = aws_cloudwatch_log_group.nodes.name
        log_stream  = "node-${key}"
        devices     = local.zone_devices[key]
      })
    }
  }
}

resource "aws_volume_attachment" "wal" {
  for_each = local.attachments

  device_name = each.value.device_name
  volume_id   = each.value.volume_id
  instance_id = module.instances.ids[each.value.node]

  stop_instance_before_detaching = true

  lifecycle {
    precondition {
      condition     = length(local.zone_owners[each.value.node]) >= 2
      error_message = "A block WAL node needs another node in its zone to take its WAL over. Raise node_count or lower zone_count so that every zone has at least two nodes."
    }

    precondition {
      condition     = length(local.zone_owners[each.value.node]) <= length(local.attachment_names)
      error_message = "A block WAL shares each volume with every node of its zone, and a volume attaches to at most 16 instances."
    }
  }
}

resource "aws_lb_target_group_attachment" "node" {
  for_each = local.instance_nodes

  target_group_arn = var.node_target_group_arns[each.key]
  target_id        = module.instances.private_ips[each.key]
  port             = var.ports.http
}

resource "aws_lb_target_group_attachment" "kafka" {
  for_each = local.instance_nodes

  target_group_arn = var.kafka_target_group_arns[each.key]
  target_id        = module.instances.private_ips[each.key]
  port             = var.ports.kafka
}
