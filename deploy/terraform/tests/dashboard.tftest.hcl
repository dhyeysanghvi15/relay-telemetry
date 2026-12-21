mock_provider "grafana" {}

run "dashboard_contract" {
  command = plan
  variables {
    prometheus_uid = "test-metrics"
  }

  assert {
    condition     = output.dashboard_uid == "relay-stream"
    error_message = "The demo link relies on the stable dashboard UID."
  }

  assert {
    condition = alltrue([
      for p in jsondecode(grafana_dashboard.stream.config_json).panels :
      p.datasource.uid == "test-metrics" && length(p.targets) > 0
    ])
    error_message = "Every panel must reference the configured data source and contain a query."
  }
}

run "bad_uid" {
  command = plan
  variables {
    prometheus_uid = "bad/name"
  }
  expect_failures = [var.prometheus_uid]
}
