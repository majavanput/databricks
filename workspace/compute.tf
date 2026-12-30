data "databricks_node_type" "smallest_general_purpose" {
  category   = "General Purpose"
  local_disk = true
}

data "databricks_spark_version" "latest_lts" {
  long_term_support = true
}

resource "databricks_cluster" "general_compute" {
  cluster_name            = "Python General Compute"
  spark_version           = data.databricks_spark_version.latest_lts.id
  node_type_id            = data.databricks_node_type.smallest_general_purpose.id
  autotermination_minutes = 10
  data_security_mode      = "DATA_SECURITY_MODE_STANDARD"
  is_single_node          = true
  kind                    = "CLASSIC_PREVIEW"
}

resource "databricks_permissions" "general_compute" {
  cluster_id = databricks_cluster.general_compute.id

  access_control {
    group_name       = "users"
    permission_level = "CAN_RESTART"
  }
}
