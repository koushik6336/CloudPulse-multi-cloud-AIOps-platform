import boto3
import json
import time
import random
from datetime import datetime, timezone

s3 = boto3.client('s3')
dynamodb = boto3.resource('dynamodb')

HEALING_TABLE = 'cloudpulse-healing'
BACKUP_BUCKET = 'cloudpulse-dashboard-YOUR_AWS_ACCOUNT_ID'
ONE_YEAR_TTL = 365 * 24 * 3600

CHAOS_TARGETS = [
    {'site': 'nexaflow', 'bucket': 'nexaflow-cloudpulse',    'region': 'ap-south-1', 'label': 'aws-mumbai'},
    {'site': 'nexaflow', 'bucket': 'nexaflow-cloudpulse-us', 'region': 'us-east-1',  'label': 'aws-useast'},
    {'site': 'shopnex',  'bucket': 'shopnex-cloudpulse',     'region': 'ap-south-1', 'label': 'aws-mumbai'},
    {'site': 'shopnex',  'bucket': 'shopnex-cloudpulse-us',  'region': 'us-east-1',  'label': 'aws-useast'},
    {'site': 'paynex',   'bucket': 'paynex-cloudpulse',      'region': 'ap-south-1', 'label': 'aws-mumbai'},
    {'site': 'paynex',   'bucket': 'paynex-cloudpulse-us',   'region': 'us-east-1',  'label': 'aws-useast'},
]

ERROR_HTML = """<!DOCTYPE html>
<html>
<head><title>503 Error</title>
<style>
body{font-family:sans-serif;display:flex;align-items:center;justify-content:center;
height:100vh;margin:0;background:#0f172a;color:#fff;}
.box{text-align:center;padding:40px;}
h1{font-size:2rem;color:#ef4444;margin-bottom:12px;}
p{color:#94a3b8;}
</style></head>
<body><div class="box">
<h1>503 Service Unavailable</h1>
<p>This site is currently experiencing issues.</p>
<p>CHAOS ENGINEERING TEST IN PROGRESS</p>
</div></body></html>"""

def get_ttl():
    return int(time.time()) + ONE_YEAR_TTL

def log_chaos(site, action, detail):
    table = dynamodb.Table(HEALING_TABLE)
    action_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    table.put_item(Item={
        'site':        site,
        'action_time': action_time,
        'action':      action,
        'verdict':     'CHAOS',
        'detail':      detail,
        'ttl':         get_ttl(),
    })
    print(f"Chaos logged: {site} | {action}")

def inject_error(target):
    s3r = boto3.client('s3', region_name=target['region'])
    backup_key = f"chaos-backup/{target['site']}_{target['bucket']}_chaos.html"
    try:
        obj = s3r.get_object(Bucket=target['bucket'], Key='index.html')
        content = obj['Body'].read()
        s3.put_object(
            Bucket=BACKUP_BUCKET,
            Key=backup_key,
            Body=content,
            ContentType='text/html',
        )
        print(f"Chaos backup saved: {backup_key}")
    except Exception as e:
        print(f"Chaos backup failed: {e}")

    s3r.put_object(
        Bucket=target['bucket'],
        Key='index.html',
        Body=ERROR_HTML.encode(),
        ContentType='text/html',
    )
    print(f"Error page injected into {target['bucket']}")

def restore_original(target):
    s3r = boto3.client('s3', region_name=target['region'])
    backup_key = f"chaos-backup/{target['site']}_{target['bucket']}_chaos.html"
    try:
        obj = s3.get_object(
            Bucket=BACKUP_BUCKET,
            Key=backup_key,
        )
        content = obj['Body'].read()
        s3r.put_object(
            Bucket=target['bucket'],
            Key='index.html',
            Body=content,
            ContentType='text/html',
        )
        print(f"Original restored to {target['bucket']}")
        return True
    except Exception as e:
        print(f"Chaos restore failed: {e}")
        return False

def lambda_handler(event, context):
    target = random.choice(CHAOS_TARGETS)
    site   = target['site']
    bucket = target['bucket']
    label  = target['label']
    wait_seconds = 120

    print(f"CHAOS TARGET: {site} on {label} ({bucket})")
    print(f"Injecting error for {wait_seconds} seconds...")

    inject_error(target)

    log_chaos(site, 'CHAOS_INJECTED',
              f'Error page deployed to {bucket} ({label}) for {wait_seconds}s')

    print(f"Waiting {wait_seconds} seconds for healer to detect...")
    time.sleep(wait_seconds)

    restored = restore_original(target)

    log_chaos(site, 'CHAOS_RESTORED',
              f'Original restored to {bucket} ({label}). Healer test complete. Restored={restored}')

    print(f"Chaos test complete for {site} on {label}")
    return {
        'statusCode': 200,
        'body': json.dumps({
            'chaos_target': f'{site} / {label}',
            'bucket':       bucket,
            'duration':     f'{wait_seconds}s',
            'restored':     restored,
        })
    }
