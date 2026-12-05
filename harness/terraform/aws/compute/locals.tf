locals {
  fargate_nodes  = var.fargate ? var.nodes : {}
  instance_nodes = var.fargate ? {} : var.nodes

  container = "picomq"
  routing   = length(var.nodes) == 1 ? "local" : "redirect"

  wal_devices = { for key, volume in var.wal_volumes : key => "/dev/wal-${key}" }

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

  zone_devices = {
    for key, volumes in local.zone_volumes : key => {
      for owner, volume in volumes :
      local.wal_devices[owner] => "/dev/disk/by-id/nvme-Amazon_Elastic_Block_Store_${replace(volume.id, "-", "")}"
    }
  }

  zone_owners = {
    for key, volumes in local.zone_volumes :
    key => [for padded in sort(formatlist("%04d", keys(volumes))) : tostring(tonumber(padded))]
  }

  attachment_names = "fghijklmnopqrstu"

  attachments = merge([
    for key, owners in local.zone_owners : {
      for index, owner in owners : "${owner}-${key}" => {
        node        = key
        volume_id   = local.zone_volumes[key][owner].id
        device_name = "/dev/sd${substr(local.attachment_names, index, 1)}"
      }
    }
  ]...)
}
