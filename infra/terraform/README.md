# AWS Deployment Guide (Phase 4)

Before provisioning any AWS resources:
1. Enable **MFA** on your AWS root and IAM user accounts.
2. Confirm your **AWS Free Tier / credit terms** and provide `alert_email` + `monthly_budget_usd` in `terraform.tfvars` so AWS Budgets alerts you before unexpected spend.

## 1. Configure Variables
```bash
cd infra/terraform
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars with strong db_password and jwt_secret (never commit this file)
```

## 2. Provision Infrastructure
```bash
terraform init
terraform plan
terraform apply
```

Note the outputs: `ecr_repository_url`, `frontend_bucket`, `cloudfront_url`, and `alb_dns_name`.

## 3. Build & Push Server/Worker Image to ECR
```bash
AWS_REGION=us-east-1
ECR_URL=$(terraform output -raw ecr_repository_url)

aws ecr get-login-password --region $AWS_REGION | docker login --username AWS --password-stdin $ECR_URL
docker build -t $ECR_URL:latest ../../server
docker push $ECR_URL:latest

# Force ECS services to pull the newly pushed image
aws ecs update-service --cluster realtime-chat-cluster --service realtime-chat-server --force-new-deployment
aws ecs update-service --cluster realtime-chat-cluster --service realtime-chat-worker --force-new-deployment
```

## 4. Initialize PostgreSQL Schema on RDS
Run `server/db/schema.sql` against your RDS instance (for example via an ECS one-off task or bastion in the VPC using the `DATABASE_URL` secret):
```bash
psql "$DATABASE_URL" -f ../../server/db/schema.sql
```

## 5. Build & Deploy React Frontend to S3 + CloudFront
```bash
cd ../../client
npm ci
npm run build

BUCKET=$(cd ../infra/terraform && terraform output -raw frontend_bucket)
aws s3 sync dist/ "s3://$BUCKET/" --delete
```

Open the `cloudfront_url` output in two browsers/devices to chat over HTTPS + WSS!

## 6. Load Test & Teardown
Run `k6` against the deployment, record numbers in the root `README.md`, and **tear down hourly resources** when finished so you don't accrue ongoing RDS/ElastiCache/NAT/Fargate/ALB charges:
```bash
cd infra/terraform
terraform destroy
```
