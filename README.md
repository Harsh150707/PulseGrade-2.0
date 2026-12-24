# PulseGuard

Serverless uptime and incident response monitor built with an **Always-Free-first** architecture: no application S3 buckets, provisioned DynamoDB throughput (`5 RCU / 5 WCU`), Lambda Function URL wiring, `localStorage` offline fallback, and CSV/JSON incident exports.

## Repository Contents

* `index.html` — Static dashboard with live API integration (`GET`/`POST`), `localStorage` fallback, incident timeline, and CSV/JSON export
* `lambda_function.py` — Python 3.12 (`arm64`) AWS Lambda handler supporting Function URL requests and EventBridge schedules, with DynamoDB persistence and `/tmp/monitors.json` fallback
* `template.yaml` — AWS SAM template provisioning `PulseGuardMonitors` (DynamoDB), `PulseGuardIncidents` (SQS), `PulseGuardAlerts` (SNS), `PulseGuardAPI` (Lambda + Function URL + 15-minute schedule), and `/aws/lambda/PulseGuardAPI` log retention (14 days)
* `ARCHITECTURE.md` — System diagram notes, data flow, and sandbox vs. standard account trade-offs
* `amplify.yml` — Static build artifact manifest (`index.html`)
* `.github/workflows/pulseguard-heartbeat.yml` — Scheduled GitHub Actions endpoint probe (`*/30 * * * *`) and manual dispatch
* `.gitignore` — Excludes `.aws-sam/`, Python caches, zip archives, and temporary invoke outputs

## Architecture Summary

* **Frontend:** GitHub Pages static hosting calling `API_URL` when configured, falling back to browser storage when offline or restricted.
* **Backend:** AWS Lambda (`python3.12`, `arm64`, outside VPC to avoid NAT Gateway costs) emitting custom `PulseGuard/Uptime` metrics to CloudWatch.
* **Persistence & Alerts:** DynamoDB (`PROVISIONED`, 5 RCU / 5 WCU), SQS for incident queuing, and SNS for transition/failure notifications.
* **Sandbox Note:** In restricted sandbox roles (such as `WSParticipantRole`), table creation, role creation, and Function URL creation may be denied; `lambda_function.py` degrades to `/tmp/monitors.json` for warm invocations.

## Deployment Steps

1. **Set a billing guardrail:** Configure an AWS Budgets / Free Tier alert before deploying.
2. **Package & deploy the AWS stack:**
   ```bash
   sam build
   sam deploy --guided
