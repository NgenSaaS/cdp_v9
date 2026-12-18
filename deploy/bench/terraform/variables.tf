variable "region" {
  description = "AWS Hyderabad. The instance type and the price below must be checked for the region you change this to."
  type        = string
  default     = "ap-south-2"
}

variable "instance_type" {
  description = "Only types with a known price are allowed (see locals.prices_inr_per_hour). 16 vCPU / 64 GB is enough; m6a.8xlarge is the default."
  type        = string
  default     = "m6a.8xlarge"
  validation {
    condition     = contains(["m6a.4xlarge", "m6a.8xlarge", "m6a.16xlarge"], var.instance_type)
    error_message = "instance_type must be m6a.4xlarge, m6a.8xlarge or m6a.16xlarge. Add a price in locals before allowing another."
  }
}

variable "max_hours" {
  description = "Hard run-time limit. The instance shuts itself down (and, because it is set to terminate on shutdown, is deleted with its disk) after this many hours, whatever the run is doing. The three full runs need 12 to 14 hours."
  type        = number
  default     = 24
  validation {
    condition     = var.max_hours >= 14 && var.max_hours <= 30
    error_message = "max_hours must be between 14 (the three runs need 12 to 14) and 30."
  }
}

variable "max_cost_inr" {
  description = "The plan is REFUSED if its estimated worst-case cost is above this. Estimate = hourly price x max_hours + the disk and the other allowance."
  type        = number
  default     = 2800
}

variable "disk_gb" {
  type    = number
  default = 300
  validation {
    condition     = var.disk_gb >= 150 && var.disk_gb <= 400
    error_message = "disk_gb must be between 150 and 400."
  }
}

variable "other_allowance_inr" {
  description = "Allowance for the disk, data transfer, S3 and anything else small, added to the estimate."
  type        = number
  default     = 300
}

variable "alert_email" {
  description = "Receives the AWS Budget alerts (50%, 80%, 100% of max_cost_inr; AWS billing data lags by hours, so this is a second line, not the first)."
  type        = string
}

variable "repo_url" {
  description = "Public repository to clone onto the instance."
  type        = string
  default     = "https://github.com/NgenSaaS/cdp_v9"
}

variable "git_ref" {
  description = "Branch or tag to run. Use a tag or a commit for a reproducible run."
  type        = string
  default     = "main"
}

variable "budget_usd_per_inr" {
  description = "INR to USD for the AWS Budget (AWS Budgets are in USD). Rough; only used for the alert."
  type        = number
  default     = 0.0118
}
