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
        wal_path    = local.wal_path
        wal_device  = lookup(local.wal_devices, key, null)
      })
    }
  }
}

resource "aws_volume_attachment" "wal" {
  for_each = var.wal_volume_ids

  device_name = "/dev/sdf"
  volume_id   = each.value
  instance_id = module.instances.ids[each.key]

  stop_instance_before_detaching = true
}

resource "aws_route53_record" "admin" {
  for_each = local.instance_nodes

  zone_id = var.zone_id
  name    = each.value.admin_host
  type    = "A"
  ttl     = local.admin_ttl
  records = [module.instances.private_ips[each.key]]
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

data "aws_iam_policy_document" "instance_logs" {
  statement {
    actions = [
      "logs:CreateLogStream",
      "logs:PutLogEvents",
    ]
    resources = ["${aws_cloudwatch_log_group.nodes.arn}:*"]
  }
}
