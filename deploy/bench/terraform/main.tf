locals {
  # On-demand prices in INR per hour, as the founder read them for AWS Hyderabad on 18 Dec 2026.
  # Keep these honest: the cost check below is only as good as this table.
  prices_inr_per_hour = {
    "m6a.4xlarge"  = 42.0 # not quoted; half of m6a.8xlarge, an estimate
    "m6a.8xlarge"  = 83.08
    "m6a.16xlarge" = 166.15
  }
  hourly_inr      = local.prices_inr_per_hour[var.instance_type]
  estimated_inr   = local.hourly_inr * var.max_hours + var.other_allowance_inr
  results_bucket  = "cdp-bench-${data.aws_caller_identity.me.account_id}-${random_id.suffix.hex}"
  deadline_minute = var.max_hours * 60
}

data "aws_caller_identity" "me" {}
resource "random_id" "suffix" { byte_length = 4 }

# --- the hard cost rule: a plan that could cost more than max_cost_inr does not apply -----------
resource "terraform_data" "cost_guard" {
  lifecycle {
    precondition {
      condition     = local.estimated_inr <= var.max_cost_inr
      error_message = "Estimated worst case ₹${local.estimated_inr} is above max_cost_inr ₹${var.max_cost_inr}. Lower max_hours or the instance size, or raise the limit on purpose."
    }
  }
}

# --- a subnet in an availability zone that actually offers the instance type ----------------------
data "aws_vpc" "default" { default = true }

data "aws_ec2_instance_type_offerings" "here" {
  filter {
    name   = "instance-type"
    values = [var.instance_type]
  }
  location_type = "availability-zone"
}

data "aws_subnets" "usable" {
  filter {
    name   = "vpc-id"
    values = [data.aws_vpc.default.id]
  }
  filter {
    name   = "availability-zone"
    values = data.aws_ec2_instance_type_offerings.here.locations
  }
  filter {
    name   = "default-for-az"
    values = ["true"]
  }
}

data "aws_ami" "ubuntu" {
  most_recent = true
  owners      = ["099720109477"] # Canonical
  filter {
    name   = "name"
    values = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]
  }
}

# --- no inbound at all: the instance is reached through SSM if you want to look, and it uploads its
# results to S3 itself. No key pair, no open port, no NAT gateway, no Elastic IP. -------------------
resource "aws_security_group" "bench" {
  name_prefix = "cdp-bench-"
  vpc_id      = data.aws_vpc.default.id
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_s3_bucket" "results" {
  bucket        = local.results_bucket
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "results" {
  bucket                  = aws_s3_bucket.results.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "results" {
  bucket = aws_s3_bucket.results.id
  rule {
    id     = "expire"
    status = "Enabled"
    filter {}
    expiration { days = 14 }
  }
}

data "aws_iam_policy_document" "assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ec2.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "bench" {
  name_prefix        = "cdp-bench-"
  assume_role_policy = data.aws_iam_policy_document.assume.json
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.bench.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

resource "aws_iam_role_policy" "results" {
  role = aws_iam_role.bench.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = ["s3:PutObject"], Resource = "${aws_s3_bucket.results.arn}/*" }]
  })
}

resource "aws_iam_instance_profile" "bench" {
  name_prefix = "cdp-bench-"
  role        = aws_iam_role.bench.name
}

resource "aws_instance" "bench" {
  depends_on                           = [terraform_data.cost_guard]
  ami                                  = data.aws_ami.ubuntu.id
  instance_type                        = var.instance_type
  subnet_id                            = sort(data.aws_subnets.usable.ids)[0]
  vpc_security_group_ids               = [aws_security_group.bench.id]
  iam_instance_profile                 = aws_iam_instance_profile.bench.name
  associate_public_ip_address          = true # needed to reach GitHub and the package mirrors; no inbound is allowed
  instance_initiated_shutdown_behavior = "terminate"
  # On-demand only: no instance_market_options (Spot could be reclaimed in the middle of the soak).
  metadata_options {
    http_tokens = "required"
  }
  root_block_device {
    volume_type           = "gp3"
    volume_size           = var.disk_gb
    iops                  = 6000
    throughput            = 500
    delete_on_termination = true
    encrypted             = true
  }
  user_data = templatefile("${path.module}/user_data.sh.tftpl", {
    repo_url     = var.repo_url
    git_ref      = var.git_ref
    bucket       = aws_s3_bucket.results.id
    max_minutes  = local.deadline_minute
    region       = var.region
  })
  user_data_replace_on_change = true
  tags                        = { Name = "cdp-bench" }
  lifecycle {
    precondition {
      condition     = length(data.aws_subnets.usable.ids) > 0
      error_message = "No default subnet in ${var.region} is in an availability zone that offers ${var.instance_type}. Try another instance_type."
    }
  }
}

# --- second line: an AWS Budget that emails you. Billing data lags by hours, so the instance's own
# deadline above is the rule that actually stops the spend. ---------------------------------------
resource "aws_budgets_budget" "bench" {
  name         = "cdp-bench-${random_id.suffix.hex}"
  budget_type  = "COST"
  limit_amount = tostring(ceil(var.max_cost_inr * var.budget_usd_per_inr))
  limit_unit   = "USD"
  time_unit    = "MONTHLY"
  cost_filter {
    name   = "TagKeyValue"
    values = ["user:project$cdp-bench"]
  }
  dynamic "notification" {
    for_each = [50, 80, 100]
    content {
      comparison_operator        = "GREATER_THAN"
      threshold                  = notification.value
      threshold_type             = "PERCENTAGE"
      notification_type          = "ACTUAL"
      subscriber_email_addresses = [var.alert_email]
    }
  }
}

output "estimated_worst_case_inr" { value = local.estimated_inr }
output "instance_id" { value = aws_instance.bench.id }
output "results_bucket" { value = aws_s3_bucket.results.id }
output "fetch_results" {
  value = "aws s3 sync s3://${aws_s3_bucket.results.id}/ ./bench-results --region ${var.region}"
}
output "look_inside" {
  value = "aws ssm start-session --target ${aws_instance.bench.id} --region ${var.region}   (then: sudo tail -f /var/log/cdp-bench.log)"
}
