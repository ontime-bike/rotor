# Registry and storage account names are global.
resource "random_string" "suffix" {
  length  = 6
  special = false
  upper   = false
}

resource "azurerm_resource_group" "rotor" {
  name     = "${var.name}-rg"
  location = var.location
  tags     = var.tags
}

resource "azurerm_kubernetes_cluster" "rotor" {
  name                      = "${var.name}-aks"
  location                  = azurerm_resource_group.rotor.location
  resource_group_name       = azurerm_resource_group.rotor.name
  dns_prefix                = var.name
  kubernetes_version        = var.kubernetes_version
  oidc_issuer_enabled       = true
  workload_identity_enabled = true
  tags                      = var.tags

  default_node_pool {
    name       = "default"
    node_count = var.node_count
    vm_size    = var.node_vm_size

    upgrade_settings {
      max_surge = "10%"
    }
  }

  identity {
    type = "SystemAssigned"
  }
}

resource "azurerm_container_registry" "rotor" {
  name                = "${var.name}${random_string.suffix.result}"
  location            = azurerm_resource_group.rotor.location
  resource_group_name = azurerm_resource_group.rotor.name
  sku                 = "Standard"
  admin_enabled       = false
  tags                = var.tags
}

resource "azurerm_role_assignment" "acr_pull" {
  scope                            = azurerm_container_registry.rotor.id
  role_definition_name             = "AcrPull"
  principal_id                     = azurerm_kubernetes_cluster.rotor.kubelet_identity[0].object_id
  skip_service_principal_aad_check = true
}

resource "azurerm_storage_account" "rotor" {
  name                            = "${var.name}${random_string.suffix.result}"
  location                        = azurerm_resource_group.rotor.location
  resource_group_name             = azurerm_resource_group.rotor.name
  account_tier                    = "Standard"
  account_replication_type        = var.storage_replication
  shared_access_key_enabled       = false
  default_to_oauth_authentication = true
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  tags                            = var.tags
}

# Created through Resource Manager, which needs no data-plane access.
resource "azurerm_storage_container" "rotor" {
  name               = var.container_name
  storage_account_id = azurerm_storage_account.rotor.id
}

# For load tests run from outside Azure, which have no managed identity and sign in with the account key.
resource "azurerm_storage_account" "loadtest" {
  name                            = "${var.name}lt${random_string.suffix.result}"
  location                        = azurerm_resource_group.rotor.location
  resource_group_name             = azurerm_resource_group.rotor.name
  account_kind                    = "BlockBlobStorage"
  account_tier                    = "Premium"
  account_replication_type        = var.loadtest_storage_replication
  shared_access_key_enabled       = true
  allow_nested_items_to_be_public = false
  min_tls_version                 = "TLS1_2"
  tags                            = var.tags
}

resource "azurerm_storage_container" "loadtest" {
  name               = var.container_name
  storage_account_id = azurerm_storage_account.loadtest.id
}

resource "azurerm_user_assigned_identity" "rotor" {
  name                = "${var.name}-storage"
  location            = azurerm_resource_group.rotor.location
  resource_group_name = azurerm_resource_group.rotor.name
  tags                = var.tags
}

resource "azurerm_role_assignment" "blob_contributor" {
  scope                = azurerm_storage_container.rotor.id
  role_definition_name = "Storage Blob Data Contributor"
  principal_id         = azurerm_user_assigned_identity.rotor.principal_id
  principal_type       = "ServicePrincipal"
}

resource "azurerm_federated_identity_credential" "rotor" {
  name                      = "rotor-service-account"
  user_assigned_identity_id = azurerm_user_assigned_identity.rotor.id
  issuer                    = azurerm_kubernetes_cluster.rotor.oidc_issuer_url
  subject                   = "system:serviceaccount:${var.kubernetes_namespace}:${var.service_account_name}"
  audience                  = ["api://AzureADTokenExchange"]
}
