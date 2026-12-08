locals {
  fargate_nodes  = var.fargate ? var.nodes : {}
  instance_nodes = var.fargate ? {} : var.nodes

  container = "picomq"
  routing   = length(var.nodes) == 1 ? "local" : "redirect"
  admin_ttl = 10

  wal_path = "/dev/wal"
  wal_devices = {
    for key, id in var.wal_volume_ids :
    key => "/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_${replace(id, "-", "")}"
  }

  environment = {
    for key, node in var.nodes : key => merge(
      {
        PICO_NODE_ID            = tostring(node.id)
        PICO_LISTEN             = "0.0.0.0:${var.ports.http}"
        PICO_ADMIN_LISTEN       = "0.0.0.0:${var.ports.admin}"
        PICO_HTTP_ADDRESS       = node.endpoint
        PICO_ADMIN_ADDRESS      = "http://${node.admin_host}:${var.ports.admin}"
        PICO_KAFKA_LISTEN       = "0.0.0.0:${var.ports.kafka}"
        PICO_KAFKA_ADVERTISE    = node.kafka_advertise
        PICO_ROUTING            = local.routing
        PICO_SHUTDOWN_DRAIN_SEC = "5"
        PICO_AUTH               = "required"
      },
      contains(keys(var.wal_volume_ids), key) ? { PICO_WAL = "0@disk://${local.wal_path}" } : {},
      var.settings,
    )
  }
}
