# PulseGuard Architecture (Zero-S3-App)

- **Frontend:** Static `index.html` on GitHub Pages with `localStorage` offline fallback and CSV/JSON export.
- **API & Compute:** AWS Lambda (`python3.12`, `arm64`) exposed via Function URL (`GET`/`POST`/`OPTIONS`).
- **State & Alerting:** DynamoDB (`PulseGuardMonitors`), EventBridge 15-minute heartbeat, SQS (`PulseGuardIncidents`), SNS (`PulseGuardAlerts`), CloudWatch metrics + 14-day log retention.