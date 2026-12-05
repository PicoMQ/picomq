locals {
  create_network     = var.vpc_id == null
  create_s3_endpoint = local.create_network || var.create_s3_endpoint

  vpc_id             = local.create_network ? aws_vpc.this[0].id : var.vpc_id
  private_subnet_ids = local.create_network ? aws_subnet.private[*].id : var.private_subnet_ids
  allowed_cidrs      = length(var.allowed_cidrs) > 0 ? var.allowed_cidrs : [data.aws_vpc.selected.cidr_block]

  subnet_zones = local.create_network ? (
    slice(data.aws_availability_zones.available[0].names, 0, 2)
    ) : (
    data.aws_subnet.existing_private[*].availability_zone
  )
  zone_count = coalesce(var.zone_count, length(local.subnet_zones))

  kafka_host = "kafka.${var.domain}"

  nodes = {
    for i in range(1, var.node_count + 1) : tostring(i) => {
      id              = i
      host            = var.node_count == 1 ? var.domain : "pico-${i}.${var.domain}"
      kafka_port      = local.ports.kafka + i - 1
      kafka_advertise = "${local.kafka_host}:${local.ports.kafka + i - 1}"
      subnet_id       = local.private_subnet_ids[(i - 1) % local.zone_count]
      zone            = local.subnet_zones[(i - 1) % local.zone_count]
    }
  }

  routing = var.node_count == 1 ? "local" : "redirect"

  ports = {
    http  = 4437
    admin = 9090
    kafka = 9092
  }
}
