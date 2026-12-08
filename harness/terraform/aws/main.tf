locals {
  create_postgres = nonsensitive(var.postgres_url == null)

  ecr = try(
    regex("^(?P<registry>[0-9]+\\.dkr\\.ecr\\.(?P<region>[a-z0-9-]+)\\.amazonaws\\.com)/", var.image),
    null,
  )
}

module "network" {
  source = "./network"

  project            = var.project
  region             = var.region
  vpc_id             = var.vpc_id
  private_subnet_ids = var.private_subnet_ids
  create_s3_endpoint = var.create_s3_endpoint
  allowed_cidrs      = var.allowed_cidrs
  domain             = var.domain
  node_count         = var.node_count
  create_postgres    = local.create_postgres
  create_client      = var.create_client
}

module "storage" {
  source = "./storage"

  project                 = var.project
  region                  = var.region
  create_postgres         = local.create_postgres
  postgres_url            = var.postgres_url
  postgres_instance_class = var.postgres_instance_class
  postgres_multi_az       = var.postgres_multi_az
  bucket                  = var.bucket
  bootstrap_token         = var.bootstrap_token
  create_wal_volumes      = var.wal == "disk"
  wal_volume_type         = var.wal_volume_type
  wal_volume_size         = var.wal_volume_size
  wal_volume_iops         = var.wal_volume_iops
  force_destroy           = var.force_destroy
  nodes                   = module.network.nodes
  private_subnet_ids      = module.network.private_subnet_ids
  postgres_security_group = module.network.postgres_security_group
}

module "compute" {
  source = "./compute"

  project                 = var.project
  region                  = var.region
  image                   = var.image
  ecr                     = local.ecr
  create_repository       = var.create_repository
  fargate                 = var.launch_type == "FARGATE"
  cpu_architecture        = var.cpu_architecture
  task_cpu                = var.task_cpu
  task_memory             = var.task_memory
  instance_type           = var.instance_type
  force_destroy           = var.force_destroy
  nodes                   = module.network.nodes
  ports                   = module.network.ports
  vpc_id                  = module.network.vpc_id
  zone_id                 = module.network.zone_id
  admin_domain            = module.network.admin_domain
  node_security_group     = module.network.node_security_group
  node_target_group_arns  = module.network.node_target_group_arns
  kafka_target_group_arns = module.network.kafka_target_group_arns
  wal_volume_ids          = module.storage.wal_volume_ids
  settings                = merge(module.storage.settings, var.settings)
  secrets                 = module.storage.secrets
  execution_policies      = { secrets = module.storage.policies.secrets }
  task_policies           = { s3 = module.storage.policies.s3 }
}

module "client" {
  source = "./client"

  project              = var.project
  region               = var.region
  create               = var.create_client
  instance_type        = var.client_instance_type
  image                = var.image
  ecr                  = local.ecr
  endpoint             = module.network.nodes["1"].endpoint
  admin_endpoint       = lookup(module.compute.admin_endpoints, "1", null)
  bootstrap_secret_arn = module.storage.bootstrap_secret_arn
  private_subnet_ids   = module.network.private_subnet_ids
  security_group       = module.network.client_security_group
  policies             = { bootstrap = module.storage.policies.bootstrap }
}
