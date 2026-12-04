variable "namespace_name" {
  type = string
}

variable "workgroup_name" {
  type = string
}

variable "database_name" {
  type = string
}

variable "admin_username" {
  type    = string
  default = "admin"
}

variable "subnet_ids" {
  type    = list(string)
  default = []
}

variable "security_group_ids" {
  type    = list(string)
  default = []
}