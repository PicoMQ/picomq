locals {
  fargate_nodes  = var.fargate ? var.nodes : {}
  instance_nodes = var.fargate ? {} : var.nodes

  container = "picomq"
  routing   = length(var.nodes) == 1 ? "local" : "redirect"

  wal_device = "/dev/wal"

  environment = {
    for key, node in var.nodes : key => merge(
      {
        PICO_NODE_ID            = tostring(node.id)
        PICO_LISTEN             = "0.0.0.0:${var.ports.http}"
        PICO_ADMIN_LISTEN       = "0.0.0.0:${var.ports.admin}"
        PICO_HTTP_ADDRESS       = node.endpoint
        PICO_KAFKA_LISTEN       = "0.0.0.0:${var.ports.kafka}"
        PICO_KAFKA_ADVERTISE    = node.kafka_advertise
        PICO_ROUTING            = local.routing
        PICO_SHUTDOWN_DRAIN_SEC = "5"
        PICO_AUTH               = "required"
      },
      contains(keys(var.wal_volumes), key) ? { PICO_WAL = "0@disk://${local.wal_device}" } : {},
      var.settings,
    )
  }

  devices = {
    for key, node in local.instance_nodes : key => {
      for owner, id in var.wal_volumes :
      local.wal_device => "/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_${replace(id, "-", "")}" if owner == key
    }
  }
}
