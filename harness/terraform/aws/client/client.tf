module "instances" {
  source = "../instances"

  name           = "${var.project}-client"
  region         = var.region
  instance_type  = var.instance_type
  security_group = var.security_group
  image          = var.image
  ecr            = var.ecr
  policies       = var.create ? var.policies : {}

  instances = var.create ? {
    client = {
      name      = "${var.project}-client"
      subnet_id = var.private_subnet_ids[0]
      user_data = templatefile("${path.module}/client.sh.tftpl", {
        image                = var.image
        endpoint             = var.endpoint
        admin_endpoint       = var.admin_endpoint
        bootstrap_secret_arn = var.bootstrap_secret_arn
      })
    }
  } : {}
}
