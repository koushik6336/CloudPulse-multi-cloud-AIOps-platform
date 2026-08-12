import json, urllib.request, time, boto3
from datetime import datetime, timezone

SQS_QUEUE_URL = "https://sqs.ap-south-1.amazonaws.com/YOUR_AWS_ACCOUNT_ID/cloudpulse-queue"
SQS_REGION = "ap-south-1"

SITES = [
    {"site": "nexaflow", "url": "http://nexaflow-cloudpulse.s3-website.ap-south-1.amazonaws.com", "type": "owned"},
    {"site": "shopnex",  "url": "http://shopnex-cloudpulse.s3-website.ap-south-1.amazonaws.com",  "type": "owned"},
    {"site": "paynex",   "url": "http://paynex-cloudpulse.s3-website.ap-south-1.amazonaws.com",   "type": "owned"},
    {"site": "google",   "url": "https://www.google.com",   "type": "benchmark"},
    {"site": "youtube",  "url": "https://www.youtube.com",  "type": "benchmark"},
    {"site": "amazon",   "url": "https://www.amazon.com",   "type": "benchmark"},
]

def check_site(info):
    url = info["url"]
    site_type = info.get("type", "owned")
    start = time.time()
    try:
        req = urllib.request.urlopen(url, timeout=10)
        latency = int((time.time() - start) * 1000)
        body = req.read().decode("utf-8")
        status = "UP"
        ssl_valid = url.startswith("https")
        # content_ok only applies to owned sites
        if site_type == "owned":
            content_ok = "CloudPulse Active" in body
        else:
            content_ok = True  # benchmarks just need to be reachable
    except Exception:
        latency = 9999
        status = "DOWN"
        content_ok = False
        ssl_valid = False

    score = 0
    score += 25 if status == "UP" else 0
    score += 25 if latency < 300 else (15 if latency < 800 else 5)
    score += 25 if ssl_valid else 0
    score += 25 if content_ok else 0

    return {
        "probe": "aws-mumbai",
        "cloud": "aws",
        "region": "india",
        "site": info["site"],
        "site_type": site_type,
        "hosting": "aws-mumbai",
        "status": status,
        "latency_ms": latency,
        "ssl_valid": ssl_valid,
        "content_ok": content_ok,
        "health_score": score,
        "timestamp": datetime.now(timezone.utc).isoformat()
    }

def lambda_handler(event, context):
    sqs = boto3.client("sqs", region_name=SQS_REGION)
    for info in SITES:
        result = check_site(info)
        sqs.send_message(
            QueueUrl=SQS_QUEUE_URL,
            MessageBody=json.dumps(result)
        )
        print(json.dumps(result))
    return {"status": "done"}
