# Provision the full-size benchmark machine on AWS (Terraform)

What it creates, in Hyderabad (`ap-south-2`): one On-Demand `m6a.8xlarge` (Ubuntu 24.04, 300 GB gp3, no
inbound ports, no key pair, no NAT gateway, no Elastic IP, never Spot), an S3 bucket for the results
(expires in 14 days), its instance role, and an AWS Budget that emails you. On first boot the instance
installs the tools, clones this repository and runs `deploy/bench/run_all.sh` (E23-7, E19-8, E21-10 at the
planned sizes), uploads results to S3 every 10 minutes and at the end, then shuts itself down.

## The cost rules (hard, in this order)

1. **A plan that could cost more than `max_cost_inr` (default ₹2,800) does not apply.** The estimate is
   hourly price x `max_hours` + an allowance (default 24 h x ₹83.08 + ₹300 = about ₹2,294). The price table
   is in `main.tf`; keep it right.
2. **The instance arms a deadline first thing**: `shutdown -h +<max_hours*60>`, and it is set to terminate
   on shutdown, so the instance and its disk are deleted at the deadline even if the run hangs or fails.
3. **It also shuts itself down the moment the runs finish** (or fail), so you pay for the real time.
4. Variables are range-checked: only three instance types, `max_hours` 14 to 30, disk 150 to 400 GB.
5. (Needs one step from you: in AWS Billing → Cost allocation tags, activate the user tag `project`, or the Budget, which filters on it, sees nothing.) An AWS Budget emails you at 50, 80 and 100 percent of the cap. AWS billing data lags by hours, so this
   is a warning, not the stop; rules 2 and 3 are the stop. No tool can promise a bill never exceeds a number;
   these rules bound the instance's life, and the rest (S3, transfer) is a few rupees.

## Use it

1. Make an IAM user for this only with `iam-policy.json` (restricts EC2 to `ap-south-2`, IAM to
   `cdp-bench-*` names, S3 to `cdp-bench-*` buckets). Create an access key for it.
2. `cp .env.example .env`, fill in the key, the secret and your email. **`.env` is gitignored and stays on
   your computer. Never paste it anywhere.**
3. `./run.sh plan`, check it, then `./run.sh apply`. Confirm the Budget subscription email AWS sends.
4. Wait (about 12 to 14 hours). Watch with `./run.sh results` (partial results arrive every 10 minutes) or
   `aws ssm start-session` (the exact command is printed as `look_inside`).
5. When the instance has stopped: `./run.sh results`, send me `bench-results/`, then `./run.sh destroy` to
   remove the bucket, role and budget.

## What it has not been through

Written without access to AWS or Terraform here: it is syntax-checked only, never planned or applied.
The first `plan` may show a fault (an argument name, an IAM permission missing from the policy). Fix by
the message, or send it to me.
