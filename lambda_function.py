import base64
import json
import os
import time
import urllib.error
import urllib.request
import boto3

TABLE_NAME = os.environ.get("TABLE_NAME", "PulseGuardMonitors")
SNS_TOPIC_ARN = os.environ.get("SNS_TOPIC_ARN", "")
SQS_QUEUE_URL = os.environ.get("SQS_QUEUE_URL", "")
METRIC_NAMESPACE = os.environ.get("METRIC_NAMESPACE", "PulseGuard/Uptime")
TMP_FILE = "/tmp/monitors.json"

CORS_HEADERS = {
    "Access-Control-Allow-Origin": "*",
    "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
    "Content-Type": "application/json",
}

dynamodb = boto3.client("dynamodb")
sns = boto3.client("sns")
sqs = boto3.client("sqs")
cw = boto3.client("cloudwatch")


def classify_probe(url: str):
    start = time.time()
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "PulseGuard/2.0"})
        with urllib.request.urlopen(req, timeout=8) as resp:
            latency_ms = int((time.time() - start) * 1000)
            code = resp.getcode()
            status = "UP" if 200 <= code < 400 else "DEGRADED"
            return status, code, latency_ms, "OK"
    except urllib.error.HTTPError as e:
        return "DEGRADED", e.code, int((time.time() - start) * 1000), f"HTTP_{e.code}"
    except urllib.error.URLError as e:
        return "DOWN", 0, int((time.time() - start) * 1000), f"NET_{type(e.reason).__name__}"
    except Exception as e:
        return "DOWN", 0, int((time.time() - start) * 1000), f"ERR_{type(e).__name__}"


def load_all():
    try:
        resp = dynamodb.scan(TableName=TABLE_NAME)
        items = []
        for raw in resp.get("Items", []):
            items.append({
                "id": raw["monitorId"]["S"],
                "name": raw["name"]["S"],
                "url": raw["url"]["S"],
                "status": raw.get("status", {}).get("S", "UNKNOWN"),
                "httpCode": int(raw.get("httpCode", {}).get("N", "0")),
                "latencyMs": int(raw.get("latencyMs", {}).get("N", "0")),
                "reason": raw.get("reason", {}).get("S", "OK"),
                "streakFailures": int(raw.get("streakFailures", {}).get("N", "0")),
                "lastChecked": raw.get("lastChecked", {}).get("S", ""),
            })
        return items, "dynamodb"
    except Exception:
        try:
            with open(TMP_FILE, "r", encoding="utf-8") as f:
                return json.load(f), "tmp"
        except Exception:
            return [], "tmp"


def save_item(item: dict, mode: str):
    if mode == "dynamodb":
        try:
            dynamodb.put_item(
                TableName=TABLE_NAME,
                Item={
                    "monitorId": {"S": item["id"]},
                    "name": {"S": item["name"]},
                    "url": {"S": item["url"]},
                    "status": {"S": item["status"]},
                    "httpCode": {"N": str(item["httpCode"])},
                    "latencyMs": {"N": str(item["latencyMs"])},
                    "reason": {"S": item["reason"]},
                    "streakFailures": {"N": str(item["streakFailures"])},
                    "lastChecked": {"S": item["lastChecked"]},
                },
            )
            return
        except Exception:
            pass
    try:
        existing, _ = load_all()
        by_id = {m["id"]: m for m in existing}
        by_id[item["id"]] = item
        with open(TMP_FILE, "w", encoding="utf-8") as f:
            json.dump(list(by_id.values()), f)
    except Exception:
        pass


def emit_metrics(monitors: list):
    total = len(monitors)
    up = sum(1 for m in monitors if m["status"] == "UP")
    avg_latency = int(sum(m["latencyMs"] for m in monitors) / total) if total else 0
    try:
        cw.put_metric_data(
            Namespace=METRIC_NAMESPACE,
            MetricData=[
                {"MetricName": "MonitorsTotal", "Value": total, "Unit": "Count"},
                {"MetricName": "MonitorsUp", "Value": up, "Unit": "Count"},
                {"MetricName": "AvgLatencyMs", "Value": avg_latency, "Unit": "Milliseconds"},
            ],
        )
    except Exception:
        pass


def notify_down(item: dict):
    payload = {
        "monitorId": item["id"],
        "name": item["name"],
        "url": item["url"],
        "reason": item["reason"],
        "streakFailures": item["streakFailures"],
        "lastChecked": item["lastChecked"],
    }
    if SQS_QUEUE_URL:
        try:
            sqs.send_message(QueueUrl=SQS_QUEUE_URL, MessageBody=json.dumps(payload))
        except Exception:
            pass
    if SNS_TOPIC_ARN:
        try:
            sns.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"[PulseGuard ALERT] {item['name']} is {item['status']}",
                Message=json.dumps(payload, indent=2),
            )
        except Exception:
            pass


def lambda_handler(event, context):
    is_schedule = event.get("source") == "aws.events"
    method = (
        "POST" if is_schedule
        else event.get("requestContext", {}).get("http", {}).get("method", "GET")
    )
    if method == "OPTIONS":
        return {"statusCode": 200, "headers": CORS_HEADERS, "body": ""}

    monitors, mode = load_all()
    now_utc = time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime())

    if method == "POST":
        if is_schedule:
            data = {"action": "check"}
        else:
            raw = event.get("body") or "{}"
            if event.get("isBase64Encoded"):
                raw = base64.b64decode(raw).decode("utf-8")
            data = json.loads(raw)

        action = data.get("action", "check")

        if action == "add":
            name = (data.get("name") or "").strip()
            url = (data.get("url") or "").strip()
            if name and url:
                status, code, latency, reason = classify_probe(url)
                item = {
                    "id": str(int(time.time() * 1000)),
                    "name": name,
                    "url": url,
                    "status": status,
                    "httpCode": code,
                    "latencyMs": latency,
                    "reason": reason,
                    "streakFailures": 0 if status == "UP" else 1,
                    "lastChecked": now_utc,
                }
                save_item(item, mode)
                if status != "UP":
                    notify_down(item)
                monitors, mode = load_all()

        elif action == "check":
            for m in monitors:
                prev_status = m["status"]
                status, code, latency, reason = classify_probe(m["url"])
                m["status"] = status
                m["httpCode"] = code
                m["latencyMs"] = latency
                m["reason"] = reason
                m["streakFailures"] = 0 if status == "UP" else m.get("streakFailures", 0) + 1
                m["lastChecked"] = now_utc
                save_item(m, mode)
                if status != "UP" and (prev_status == "UP" or m["streakFailures"] in (2, 5)):
                    notify_down(m)

    emit_metrics(monitors)

    total = len(monitors)
    up = sum(1 for m in monitors if m["status"] == "UP")
    down = total - up
    avg_latency = int(sum(m["latencyMs"] for m in monitors) / total) if total else 0

    return {
        "statusCode": 200,
        "headers": CORS_HEADERS,
        "body": json.dumps({
            "storageMode": mode,
            "summary": {
                "total": total,
                "up": up,
                "down": down,
                "avgLatencyMs": avg_latency,
            },
            "monitors": monitors,
        }),
    }
