import json, boto3, time, datetime

dynamodb   = boto3.resource("dynamodb", region_name="ap-south-1")
comparison = dynamodb.Table("cloudpulse-comparison")
routing    = dynamodb.Table("cloudpulse-routing")

def lambda_handler(event, context):
    sites = ["nexaflow", "shopnex", "paynex"]
    today = datetime.datetime.utcnow().strftime("%Y-%m-%d")

    for site in sites:
        resp = comparison.get_item(Key={"date": today, "site": site})
        if "Item" not in resp:
            print(f"{site} → no comparison data for {today}")
            continue

        item = resp["Item"]
        india_aws   = int(item.get("india_aws_ms",   9999))
        india_azure = int(item.get("india_azure_ms", 9999))
        us_aws      = int(item.get("us_aws_ms",      9999))
        us_azure    = int(item.get("us_azure_ms",    9999))

        def decide(aws_ms, azure_ms):
            if aws_ms == 0 and azure_ms == 0:
                return "aws", "no data — keeping aws"
            if azure_ms == 0:
                return "aws", "azure no data"
            if aws_ms == 0:
                return "azure", "aws no data"
            if azure_ms < aws_ms * 0.8:
                pct = round((aws_ms - azure_ms) / aws_ms * 100, 1)
                return "azure", f"azure faster by {pct}%"
            if aws_ms < azure_ms * 0.8:
                pct = round((azure_ms - aws_ms) / azure_ms * 100, 1)
                return "aws", f"aws faster by {pct}%"
            return "aws", "within 20% — keeping aws"

        india_route, india_reason = decide(india_aws, india_azure)
        us_route,    us_reason    = decide(us_aws,    us_azure)

        ts  = datetime.datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
        ttl = int(time.time()) + 30 * 86400

        routing.put_item(Item={
            "site":          site,
            "timestamp":     ts,
            "india_route":   india_route,
            "us_route":      us_route,
            "india_reason":  india_reason,
            "us_reason":     us_reason,
            "india_aws_ms":  str(india_aws),
            "india_azure_ms":str(india_azure),
            "us_aws_ms":     str(us_aws),
            "us_azure_ms":   str(us_azure),
            "ttl":           ttl
        })
        print(f"{site} → India:{india_route} ({india_reason}) | US:{us_route} ({us_reason})")

    return {"statusCode": 200}
