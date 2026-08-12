import boto3
import json
import time
from datetime import datetime, timezone

s3 = boto3.client('s3')
sns = boto3.client('sns')
dynamodb = boto3.resource('dynamodb')
cloudwatch = boto3.client('cloudwatch')

SNS_ARN = 'arn:aws:sns:ap-south-1:YOUR_AWS_ACCOUNT_ID:cloudpulse-alerts'
HEALING_TABLE = 'cloudpulse-healing'
BACKUP_BUCKET = 'cloudpulse-dashboard-YOUR_AWS_ACCOUNT_ID'
ONE_YEAR_TTL = 365 * 24 * 3600

SITE_BUCKETS = {
    'nexaflow': [
        {'bucket': 'nexaflow-cloudpulse',    'region': 'ap-south-1', 'label': 'aws-mumbai'},
        {'bucket': 'nexaflow-cloudpulse-us', 'region': 'us-east-1',  'label': 'aws-useast'},
    ],
    'shopnex': [
        {'bucket': 'shopnex-cloudpulse',    'region': 'ap-south-1', 'label': 'aws-mumbai'},
        {'bucket': 'shopnex-cloudpulse-us', 'region': 'us-east-1',  'label': 'aws-useast'},
    ],
    'paynex': [
        {'bucket': 'paynex-cloudpulse',    'region': 'ap-south-1', 'label': 'aws-mumbai'},
        {'bucket': 'paynex-cloudpulse-us', 'region': 'us-east-1',  'label': 'aws-useast'},
    ],
}

MAINTENANCE_HTML = """<!DOCTYPE html>
<html>
<head><title>Maintenance</title>
<style>
body{font-family:sans-serif;display:flex;align-items:center;justify-content:center;
height:100vh;margin:0;background:#0f172a;color:#fff;}
.box{text-align:center;padding:40px;}
h1{font-size:2rem;margin-bottom:12px;}
p{color:#94a3b8;}
</style></head>
<body><div class="box">
<h1>🔧 Under Maintenance</h1>
<p>We detected an issue and our self-healing system is working on it.</p>
<p>We will be back shortly.</p>
</div></body></html>"""

def get_ttl():
    return int(time.time()) + ONE_YEAR_TTL

def log_healing(site, action, verdict, detail):
    table = dynamodb.Table(HEALING_TABLE)
    action_time = datetime.now(timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ')
    table.put_item(Item={
        'site':        site,
        'action_time': action_time,
        'action':      action,
        'verdict':     verdict,
        'detail':      detail,
        'ttl':         get_ttl(),
    })
    print(f"Logged: {site} | {action} | {verdict}")

def push_cloudwatch(metric_name, value, unit='Count'):
    cloudwatch.put_metric_data(
        Namespace='CloudPulse/SelfHealing',
        MetricData=[{
            'MetricName': metric_name,
            'Value':      value,
            'Unit':       unit,
            'Dimensions': [],
        }]
    )
    print(f"CloudWatch: {metric_name} = {value}")

def backup_site(site, bucket, region):
    s3r = boto3.client('s3', region_name=region)
    date_str = datetime.now(timezone.utc).strftime('%Y-%m-%d-%H%M%S')
    backup_key = f'backups/{site}/{bucket}_{date_str}.html'
    try:
        obj = s3r.get_object(Bucket=bucket, Key='index.html')
        content = obj['Body'].read()
        s3.put_object(
            Bucket=BACKUP_BUCKET,
            Key=backup_key,
            Body=content,
            ContentType='text/html',
        )
        print(f"Backed up {bucket}/index.html to {backup_key}")
        return backup_key
    except Exception as e:
        print(f"Backup failed for {bucket}: {e}")
        return None

def deploy_maintenance(bucket, region):
    s3r = boto3.client('s3', region_name=region)
    try:
        s3r.put_object(
            Bucket=bucket,
            Key='index.html',
            Body=MAINTENANCE_HTML.encode(),
            ContentType='text/html',
        )
        print(f"Maintenance page deployed to {bucket}")
        return True
    except Exception as e:
        print(f"Deploy failed for {bucket}: {e}")
        return False

def restore_site(site, bucket, region):
    s3r = boto3.client('s3', region_name=region)
    prefix = f'backups/{site}/{bucket}_'
    try:
        resp = s3.list_objects_v2(Bucket=BACKUP_BUCKET, Prefix=prefix)
        if 'Contents' not in resp:
            print(f"No backup found for {bucket}")
            return False
        latest = sorted(resp['Contents'], key=lambda x: x['LastModified'], reverse=True)[0]
        backup_key = latest['Key']
        obj = s3.get_object(Bucket=BACKUP_BUCKET, Key=backup_key)
        content = obj['Body'].read()
        s3r.put_object(
            Bucket=bucket,
            Key='index.html',
            Body=content,
            ContentType='text/html',
        )
        print(f"Restored {bucket}/index.html from {backup_key}")
        return True
    except Exception as e:
        print(f"Restore failed for {bucket}: {e}")
        return False

def handle_warning_critical(site, verdict, timestamp):
    print(f"HEALING triggered: {site} is {verdict}")
    buckets = SITE_BUCKETS.get(site, [])

    for b in buckets:
        backup_site(site, b['bucket'], b['region'])
        deploy_maintenance(b['bucket'], b['region'])

    log_healing(site, 'HEAL_TRIGGERED', verdict,
                f'Maintenance deployed. Backup saved to {BACKUP_BUCKET}/backups/{site}/')

    sns.publish(
        TopicArn=SNS_ARN,
        Subject=f'CloudPulse Self-Healing: {site.upper()} {verdict}',
        Message=(
            f'Self-healing triggered for {site}\n'
            f'Verdict: {verdict}\n'
            f'Timestamp: {timestamp}\n'
            f'Action: Maintenance page deployed to all regions\n'
            f'Backup saved to s3://{BACKUP_BUCKET}/backups/{site}/'
        )
    )

    push_cloudwatch('HealingTriggered', 1)
    print(f"Healing complete for {site}")

def handle_healthy(site, timestamp):
    print(f"RECOVERY detected: {site} is HEALTHY - restoring")
    buckets = SITE_BUCKETS.get(site, [])
    restore_start = time.time()

    success_count = 0
    for b in buckets:
        if restore_site(site, b['bucket'], b['region']):
            success_count += 1

    recovery_time = int(time.time() - restore_start)

    log_healing(site, 'RECOVERY', 'HEALTHY',
                f'Original index.html restored to {success_count}/{len(buckets)} buckets')

    sns.publish(
        TopicArn=SNS_ARN,
        Subject=f'CloudPulse All-Clear: {site.upper()} RECOVERED',
        Message=(
            f'Self-healing complete for {site}\n'
            f'Status: RECOVERED\n'
            f'Timestamp: {timestamp}\n'
            f'Restored: {success_count}/{len(buckets)} buckets\n'
            f'Recovery time: {recovery_time}s'
        )
    )

    push_cloudwatch('HealingSuccess', 1)
    push_cloudwatch('RecoveryTime', recovery_time, 'Seconds')
    print(f"Recovery complete for {site}")

def lambda_handler(event, context):
    print(f"Received {len(event['Records'])} stream records")
    for record in event['Records']:
        if record['eventName'] not in ('INSERT', 'MODIFY'):
            continue
        new_image = record['dynamodb'].get('NewImage', {})
        site    = new_image.get('site',    {}).get('S', '')
        verdict = new_image.get('verdict', {}).get('S', '')
        ts      = new_image.get('timestamp', {}).get('S', '')

        if not site or not verdict:
            continue

        print(f"Processing: {site} -> {verdict}")

        if verdict in ('WARNING', 'CRITICAL'):
            handle_warning_critical(site, verdict, ts)
        elif verdict == 'HEALTHY':
            handle_healthy(site, ts)
        else:
            print(f"Verdict {verdict} - no action needed")

    return {'statusCode': 200, 'body': 'Healer done'}
