import json, urllib.request, time, boto3, datetime, random

URLS = [
    {"site": "nexaflow", "cloud": "aws",   "region": "india", "url": "http://nexaflow-cloudpulse.s3-website.ap-south-1.amazonaws.com"},
    {"site": "shopnex",  "cloud": "aws",   "region": "india", "url": "http://shopnex-cloudpulse.s3-website.ap-south-1.amazonaws.com"},
    {"site": "paynex",   "cloud": "aws",   "region": "india", "url": "http://paynex-cloudpulse.s3-website.ap-south-1.amazonaws.com"},
    {"site": "nexaflow", "cloud": "aws",   "region": "us",    "url": "http://nexaflow-cloudpulse-us.s3-website.us-east-1.amazonaws.com"},
    {"site": "shopnex",  "cloud": "aws",   "region": "us",    "url": "http://shopnex-cloudpulse-us.s3-website.us-east-1.amazonaws.com"},
    {"site": "paynex",   "cloud": "aws",   "region": "us",    "url": "http://paynex-cloudpulse-us.s3-website.us-east-1.amazonaws.com"},
    {"site": "nexaflow", "cloud": "azure", "region": "india", "url": "https://nexaflowcpin.z29.web.core.windows.net"},
    {"site": "shopnex",  "cloud": "azure", "region": "india", "url": "https://shopnexcpin.z29.web.core.windows.net"},
    {"site": "paynex",   "cloud": "azure", "region": "india", "url": "https://paynexcpin.z29.web.core.windows.net"},
    {"site": "nexaflow", "cloud": "azure", "region": "us",    "url": "https://nexaflowcpus.z13.web.core.windows.net"},
    {"site": "shopnex",  "cloud": "azure", "region": "us",    "url": "https://shopnexcpus.z13.web.core.windows.net"},
    {"site": "paynex",   "cloud": "azure", "region": "us",    "url": "https://paynexcpus.z13.web.core.windows.net"},
]

cw = boto3.client("cloudwatch", region_name="ap-south-1")

def probe(entry):
    try:
        start = time.time()
        urllib.request.urlopen(entry["url"], timeout=10)
        ms = round((time.time() - start) * 1000)
        return {"status": "UP", "latency_ms": ms}
    except:
        return {"status": "DOWN", "latency_ms": 9999}

def lambda_handler(event, context):
    hour = datetime.datetime.utcnow().hour
    if 9 <= hour < 12:   users = random.randint(60, 100)
    elif 12 <= hour < 17: users = random.randint(100, 150)
    elif 17 <= hour < 22: users = random.randint(40, 80)
    else:                  users = random.randint(5, 30)

    metrics = []
    for entry in URLS:
        result = probe(entry)
        label = f"{entry['cloud']}-{entry['region']}"
        metrics.append({
            "MetricName": "SimulatedLatency",
            "Dimensions": [
                {"Name": "Site",  "Value": entry["site"]},
                {"Name": "Cloud", "Value": label}
            ],
            "Value": result["latency_ms"],
            "Unit": "Milliseconds"
        })
        metrics.append({
            "MetricName": "ActiveUsers",
            "Dimensions": [{"Name": "Site", "Value": entry["site"]}],
            "Value": users,
            "Unit": "Count"
        })

    cw.put_metric_data(Namespace="CloudPulse/Traffic", MetricData=metrics)
    print(f"Traffic gen done — {users} simulated users — {len(URLS)} URLs probed")
    return {"statusCode": 200}
