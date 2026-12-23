# UC schemas for D2 (contract §8: one schema per architecture, plus _staging).
#   sqllb_d2          LFC destination streaming tables (orders, probe)
#   sqllb_d2_staging  LFC staging volume (data_staging_options) and the
#                     synced-table pipeline's storage schema
# Objects inside them (pipelines, streaming tables, volumes, synced tables) are
# created by archs/d2/setup.sh; destroy them first (archs/d2/teardown.sh).

resource "databricks_schema" "d2" {
  provider      = databricks.workspace
  catalog_name  = var.uc_catalog
  name          = var.uc_schema
  comment       = "Arch D2: LFC integrated CDC (continuous) destination. Managed by infra/stacks/arch-d2."
  properties    = local.databricks_custom_tags
  force_destroy = true
}

resource "databricks_schema" "d2_staging" {
  provider      = databricks.workspace
  catalog_name  = var.uc_catalog
  name          = var.uc_staging_schema
  comment       = "Arch D2: LFC staging volume and synced-table pipeline storage. Managed by infra/stacks/arch-d2."
  properties    = local.databricks_custom_tags
  force_destroy = true
}
