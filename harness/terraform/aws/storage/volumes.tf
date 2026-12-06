resource "aws_ebs_volume" "wal" {
  for_each = var.create_wal_volumes ? var.nodes : {}

  availability_zone = each.value.zone
  type              = var.wal_volume_type
  size              = var.wal_volume_size
  iops              = var.wal_volume_iops
  encrypted         = true

  tags = {
    Name = "${var.project}-wal-${each.key}"
  }
}
