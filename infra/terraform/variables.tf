variable "prefix" {
  description = "Short prefix for all resource names (lowercase, no spaces)."
  type        = string
  default     = "retaildev"

  validation {
    condition     = can(regex("^[a-z0-9]{3,12}$", var.prefix))
    error_message = "prefix must be 3-12 lowercase alphanumeric characters."
  }
}

variable "location" {
  description = "Azure region."
  type        = string
  default     = "westeurope"
}

variable "tags" {
  description = "Tags applied to every resource."
  type        = map(string)
  default = {
    project     = "azure-lakehouse-platform"
    managed_by  = "terraform"
    environment = "dev"
  }
}
