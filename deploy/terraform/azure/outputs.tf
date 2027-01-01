output "resource_group" {
  value = azurerm_resource_group.rotor.name
}

output "aks_name" {
  value = azurerm_kubernetes_cluster.rotor.name
}

output "acr_name" {
  value = azurerm_container_registry.rotor.name
}

output "kubernetes_namespace" {
  value = var.kubernetes_namespace
}

output "helm_values" {
  description = "Values for deploy/helm/rotor that match these resources."
  value = yamlencode({
    image = {
      repository = "${azurerm_container_registry.rotor.login_server}/rotor"
    }
    storage = {
      serviceUri = trimsuffix(azurerm_storage_account.rotor.primary_blob_endpoint, "/")
      container  = azurerm_storage_container.rotor.name
    }
    serviceAccount = {
      name = var.service_account_name
      annotations = {
        "azure.workload.identity/client-id" = azurerm_user_assigned_identity.rotor.client_id
      }
    }
    podLabels = {
      "azure.workload.identity/use" = "true"
    }
  })
}

output "gateway_dns_label" {
  description = "Azure DNS label for the Gateway's public IP."
  value       = azurerm_container_registry.rotor.name
}

output "gateway_hostname" {
  description = "Hostname the Gateway gets from the DNS label."
  value       = "${azurerm_container_registry.rotor.name}.${var.location}.cloudapp.azure.com"
}

output "loadtest_storage_account_name" {
  value = azurerm_storage_account.loadtest.name
}

output "loadtest_storage_container_name" {
  value = azurerm_storage_container.loadtest.name
}

output "loadtest_storage_connection_string" {
  value     = azurerm_storage_account.loadtest.primary_connection_string
  sensitive = true
}
