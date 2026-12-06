module "instances" {
  source = "../instances"

  name           = "${var.project}-client"
  region         = var.region
  instance_type  = var.client_instance_type
  security_group = var.client_security_group
  image          = var.image
  ecr            = var.ecr
  policies       = var.create_client ? var.client_policies : {}

  instances = var.create_client ? {
    client = {
      name      = "${var.project}-client"
      subnet_id = var.private_subnet_ids[0]
      user_data = templatefile("${path.module}/client.sh.tftpl", {
        image            = var.image
        endpoint         = var.endpoint
        admin_endpoint   = var.admin_endpoint
        bootstrap_secret = var.bootstrap_secret_arn
      })
    }
  } : {}
}
