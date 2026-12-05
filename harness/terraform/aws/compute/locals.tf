locals {
  fargate = var.launch_type == "FARGATE"

  fargate_nodes  = local.fargate ? var.nodes : {}
  instance_nodes = local.fargate ? {} : var.nodes

  wal_devices = { for key, volume in var.wal_volumes : key => "/dev/wal-${key}" }

  environment = {
    for key, node in var.nodes : key => merge(
      {
        PICO_NODE_ID            = tostring(node.id)
        PICO_LISTEN             = "0.0.0.0:${var.ports.http}"
        PICO_ADMIN_LISTEN       = "0.0.0.0:${var.ports.admin}"
        PICO_HTTP_ADDRESS       = "http://${node.host}"
        PICO_KAFKA_LISTEN       = "0.0.0.0:${var.ports.kafka}"
        PICO_KAFKA_ADVERTISE    = node.kafka_advertise
        PICO_ROUTING            = var.routing
        PICO_SHUTDOWN_DRAIN_SEC = "5"
        PICO_AUTH               = "required"
        PICO_ZONE               = node.zone
      },
      contains(keys(local.wal_devices), key) ? { PICO_WAL = "0@block://${local.wal_devices[key]}" } : {},
      var.settings,
    )
  }

  zone_volumes = {
    for key, node in local.instance_nodes : key => {
      for owner, volume in var.wal_volumes : owner => volume if volume.zone == node.zone
    }
  }

  attachments = merge([
    for key, volumes in local.zone_volumes : {
      for index, owner in sort(keys(volumes)) : "${owner}-${key}" => {
        node        = key
        volume_id   = volumes[owner].id
        device_name = "/dev/sd${substr("fghijklmnopqrstu", index, 1)}"
      }
    }
  ]...)
}
