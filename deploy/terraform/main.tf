terraform {
  required_version = ">= 1.7, < 2.0"
  required_providers {
    grafana = {
      source  = "grafana/grafana"
      version = "5.3.0"
    }
  }
}

# Use GRAFANA_URL and GRAFANA_AUTH for a separate, team-managed Grafana.
# Compose already provisions a local copy from the same dashboard JSON.
provider "grafana" {}

variable "prometheus_uid" {
  description = "UID of the target Grafana's existing Prometheus data source"
  type        = string
  default     = "relay-prom"
  validation {
    condition     = can(regex("^[a-zA-Z0-9_-]{1,40}$", var.prometheus_uid))
    error_message = "Specify a Grafana data source UID of 1 to 40 letters, digits, underscores or hyphens."
  }
}

locals {
  dashboard = jsondecode(replace(
    file("${path.module}/../grafana/dashboards/relay.json"),
    "\"relay-prom\"", jsonencode(var.prometheus_uid)
  ))
}

resource "grafana_folder" "telemetry" {
  title = "Relay"
  uid   = "relay-security"
}

resource "grafana_dashboard" "stream" {
  folder      = grafana_folder.telemetry.uid
  config_json = jsonencode(local.dashboard)
  overwrite   = false
}

output "dashboard_uid" {
  value       = local.dashboard.uid
  description = "Open /d/<dashboard_uid> on the target instance."
}
