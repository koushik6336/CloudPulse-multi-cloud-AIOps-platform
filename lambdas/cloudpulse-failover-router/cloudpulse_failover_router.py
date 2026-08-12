import json
import boto3
import os
import urllib.request
import urllib.error
import time
from datetime import datetime, timezone
from decimal import Decimal
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource('dynamodb', region_name='ap-south-1')
lambda_client = boto3.client('lambda', region_name='ap-south-1')
sns = boto3.client('sns', region_name='ap-south-1')
cloudfront = boto3.client('cloudfront')

REALTIME_TABLE = 'cloudpulse-realtime'
ROUTING_TABLE = 'cloudpulse-routing'
FAILOVER_TABLE = 'cloudpulse-failover'
SNS_ARN = 'arn:aws:sns:ap-south-1:YOUR_AWS_ACCOUNT_ID:cloudpulse-alerts'
CLOUDFRONT_DIST_ID = 'EAX8YPNZS9N6K'
CLOUDFRONT_DOMAIN = 'd34jzgrv5xo6z2.cloudfront.net'
DASHBOARD_URL = 'http://cloudpulse-dashboard-YOUR_AWS_ACCOUNT_ID.s3-website.ap-south-1.amazonaws.com'

SITES = ['nexaflow', 'shopnex', 'paynex']

CLOUDFRONT_WIRED_REGIONS = {'india'}

ORIGINS = {
    'nexaflow': {
        'aws_india': 'nexaflow-cloudpulse.s3-website.ap-south-1.amazonaws.com',
        'azure_india': 'nexaflowcpin.z29.web.core.windows.net',
        'aws_us': 'nexaflow-cloudpulse-us.s3-website.us-east-1.amazonaws.com',
        'azure_us': 'nexaflowcpus.z13.web.core.windows.net'
    },
    'shopnex': {
        'aws_india': 'shopnex-cloudpulse.s3-website.ap-south-1.amazonaws.com',
        'azure_india': 'shopnexcpin.z29.web.core.windows.net',
        'aws_us': 'shopnex-cloudpulse-us.s3-website.us-east-1.amazonaws.com',
        'azure_us': 'shopnexcpus.z13.web.core.windows.net'
    },
    'paynex': {
        'aws_india': 'paynex-cloudpulse.s3-website.ap-south-1.amazonaws.com',
        'azure_india': 'paynexcpin.z29.web.core.windows.net',
        'aws_us': 'paynex-cloudpulse-us.s3-website.us-east-1.amazonaws.com',
        'azure_us': 'paynexcpus.z13.web.core.windows.net'
    }
}

ONE_YEAR_TTL = 365 * 24 * 3600

def get_latest_realtime(site):
    table = dynamodb.Table(REALTIME_TABLE)
    try:
        resp = table.query(
            KeyConditionExpression=Key('site').eq(site),
            ScanIndexForward=False,
            Limit=1
        )
        items = resp.get('Items', [])
        if items:
            return items[0]
        else:
            print(f"No realtime data found for {site}")
            return None
    except Exception as e:
        print(f"Error querying realtime for {site}: {e}")
        return None

def derive_verdict(latency_ms):
    if latency_ms is None:
        return 'UNKNOWN'
    latency_ms = int(latency_ms)
    if latency_ms >= 9999:
        return 'CRITICAL'
    elif latency_ms >= 500:
        return 'WARNING'
    elif latency_ms >= 300:
        return 'DEGRADED'
    else:
        return 'HEALTHY'

def get_cloud_verdicts(site):
    item = get_latest_realtime(site)
    if item is None:
        return {
            'aws_india': 'UNKNOWN',
            'azure_india': 'UNKNOWN',
            'aws_us': 'UNKNOWN',
            'azure_us': 'UNKNOWN'
        }

    top_verdict = item.get('verdict', 'UNKNOWN')
    cloud_compare = item.get('cloud_compare', {})
    india = cloud_compare.get('india', {})
    us = cloud_compare.get('us', {})

    aws_india_lat   = india.get('aws_latency')
    azure_india_lat = india.get('azure_latency')
    aws_us_lat      = us.get('aws_latency')
    azure_us_lat    = us.get('azure_latency')

    if aws_india_lat is None:
        aws_india_verdict = top_verdict if top_verdict != 'UNKNOWN' else 'UNKNOWN'
    else:
        aws_india_verdict = derive_verdict(aws_india_lat)

    return {
        'aws_india':   aws_india_verdict,
        'azure_india': derive_verdict(azure_india_lat),
        'aws_us':      derive_verdict(aws_us_lat),
        'azure_us':    derive_verdict(azure_us_lat)
    }

def is_down(verdict):
    return verdict in ['CRITICAL', 'WARNING', 'DOWN']

def send_sns(subject, message):
    try:
        sns.publish(TopicArn=SNS_ARN, Subject=subject, Message=message)
        print(f"SNS sent: {subject}")
        return True
    except Exception as e:
        print(f"SNS error: {e}")
        return False

def query_cloudfront_active_origin(site, region, timeout=5):
    if region not in CLOUDFRONT_WIRED_REGIONS:
        return {
            'confirmed_cloud': 'not_wired',
            'http_status': None,
            'latency_ms': None,
            'signal': 'no_cache_behavior_for_region',
            'error': None,
        }

    url = f"https://{CLOUDFRONT_DOMAIN}/{site}?_cf_probe={int(time.time()*1000)}"
    req = urllib.request.Request(url, method="GET")
    start = time.time()

    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            elapsed_ms = (time.time() - start) * 1000
            headers = {k.lower(): v for k, v in resp.getheaders()}
            return _classify_origin(headers, resp.status, elapsed_ms)
    except urllib.error.HTTPError as e:
        elapsed_ms = (time.time() - start) * 1000
        headers = {k.lower(): v for k, v in e.headers.items()} if e.headers else {}
        result = _classify_origin(headers, e.code, elapsed_ms)
        result['error'] = f"HTTPError {e.code}"
        return result
    except Exception as e:
        return {
            'confirmed_cloud': 'unknown',
            'http_status': None,
            'latency_ms': (time.time() - start) * 1000,
            'signal': 'exception',
            'error': str(e),
        }

def _classify_origin(headers, status, elapsed_ms):
    if any(h in headers for h in ('x-amz-request-id', 'x-amz-id-2', 'x-amz-server-side-encryption')):
        return {'confirmed_cloud': 'aws', 'http_status': status, 'latency_ms': elapsed_ms,
                'signal': 'x-amz-* header', 'error': None}
    if any(h in headers for h in ('x-ms-request-id', 'x-ms-version')):
        return {'confirmed_cloud': 'azure', 'http_status': status, 'latency_ms': elapsed_ms,
                'signal': 'x-ms-* header', 'error': None}

    server = headers.get('server', '').lower()
    if 'amazons3' in server:
        return {'confirmed_cloud': 'aws', 'http_status': status, 'latency_ms': elapsed_ms,
                'signal': 'Server header', 'error': None}
    if 'windows-azure-blob' in server:
        return {'confirmed_cloud': 'azure', 'http_status': status, 'latency_ms': elapsed_ms,
                'signal': 'Server header', 'error': None}

    return {'confirmed_cloud': 'unknown', 'http_status': status, 'latency_ms': elapsed_ms,
            'signal': 'no matching header', 'error': None}

def write_failover_record(site, region, event_type, failed_cloud, active_cloud,
                           reason, aws_verdict, azure_verdict, recovery_time_s, alert_sent,
                           cf_confirmed_cloud=None, cf_http_status=None,
                           cf_latency_ms=None, cf_signal=None):
    table = dynamodb.Table(FAILOVER_TABLE)
    now = datetime.now(timezone.utc)
    ttl_val = int(now.timestamp()) + ONE_YEAR_TTL
    item = {
        'site': site,
        'timestamp': now.isoformat(),
        'region': region,
        'event_type': event_type,
        'failed_cloud': failed_cloud,
        'active_cloud': active_cloud,
        'reason': reason,
        'aws_verdict': aws_verdict,
        'azure_verdict': azure_verdict,
        'recovery_time_s': Decimal(str(recovery_time_s)) if recovery_time_s else Decimal('0'),
        'alert_sent': alert_sent,
        'ttl': ttl_val,
        'cloudfront_confirmed_cloud': cf_confirmed_cloud or 'not_checked',
        'cloudfront_http_status': cf_http_status if cf_http_status is not None else 0,
        'cloudfront_probe_latency_ms': Decimal(str(cf_latency_ms)) if cf_latency_ms is not None else Decimal('0'),
        'cloudfront_signal': cf_signal or 'none',
    }
    table.put_item(Item=item)

def write_routing_record(site, region, active_cloud, failover_active, reason):
    table = dynamodb.Table(ROUTING_TABLE)
    now = datetime.now(timezone.utc)
    item = {
        'site': site,
        'timestamp': now.isoformat(),
        'region': region,
        'active_cloud': active_cloud,
        'failover_active': failover_active,
        'reason': reason,
        'ttl': int(now.timestamp()) + 30 * 24 * 3600
    }
    table.put_item(Item=item)

def handle_region(site, region, aws_key, azure_key, verdicts):
    aws_verdict   = verdicts[aws_key]
    azure_verdict = verdicts[azure_key]

    aws_down   = is_down(aws_verdict)
    azure_down = is_down(azure_verdict)

    if aws_verdict == 'UNKNOWN' and azure_verdict == 'UNKNOWN':
        print(f"SKIP: {site} {region} — no probe data for either cloud (UNKNOWN/UNKNOWN)")
        return

    now_ts = datetime.now(timezone.utc).isoformat()

    cf = query_cloudfront_active_origin(site, region)
    cf_kwargs = {
        'cf_confirmed_cloud': cf['confirmed_cloud'],
        'cf_http_status': cf['http_status'],
        'cf_latency_ms': cf['latency_ms'],
        'cf_signal': cf['signal'],
    }

    if aws_down and azure_down:
        subject = f"CloudPulse EMERGENCY — {site.upper()} {region.upper()} BOTH CLOUDS DOWN"
        body = f"""EMERGENCY ALERT — CloudPulse Active Failover

Site: {site}
Region: {region}
AWS Verdict: {aws_verdict}
Azure Verdict: {azure_verdict}
CloudFront Confirmed: {cf['confirmed_cloud']} (signal: {cf['signal']})
Timestamp: {now_ts}

IMMEDIATE ACTION REQUIRED — Both clouds are DOWN.
No automatic failover possible. Manual intervention needed.

Dashboard: {DASHBOARD_URL}
"""
        alert_sent = send_sns(subject, body)
        write_failover_record(site, region, 'EMERGENCY', 'both', 'none',
                               'Both clouds DOWN — EMERGENCY', aws_verdict, azure_verdict, 0, alert_sent,
                               **cf_kwargs)
        write_routing_record(site, region, 'none', True, 'EMERGENCY — both clouds DOWN')
        print(f"EMERGENCY: {site} {region}")

    elif aws_down and not azure_down:
        active = 'azure' if azure_verdict != 'UNKNOWN' else 'azure_pending'
        subject = f"CloudPulse FAILOVER — {site.upper()} {region.upper()} AWS DOWN"
        body = f"""FAILOVER ALERT — CloudPulse Active Failover

Site: {site}
Region: {region}
Failed Cloud: AWS
Active Cloud: {active}
AWS Verdict: {aws_verdict}
Azure Verdict: {azure_verdict}
CloudFront Confirmed: {cf['confirmed_cloud']} (signal: {cf['signal']})
Reason: AWS {region} is {aws_verdict} — failover triggered
Timestamp: {now_ts}

Dashboard: {DASHBOARD_URL}
"""
        alert_sent = send_sns(subject, body)
        write_failover_record(site, region, 'FAILOVER', 'aws', active,
                               f'AWS {region} {aws_verdict} — failover triggered',
                               aws_verdict, azure_verdict, 0, alert_sent, **cf_kwargs)
        write_routing_record(site, region, active, True, f'AWS {region} DOWN — failover triggered')
        print(f"FAILOVER: {site} {region} — AWS {aws_verdict}, Azure {azure_verdict}")

    elif azure_down and not aws_down:
        subject = f"CloudPulse FAILOVER — {site.upper()} {region.upper()} Azure DOWN staying on AWS"
        body = f"""FAILOVER ALERT — CloudPulse Active Failover

Site: {site}
Region: {region}
Failed Cloud: Azure
Active Cloud: AWS
AWS Verdict: {aws_verdict}
Azure Verdict: {azure_verdict}
CloudFront Confirmed: {cf['confirmed_cloud']} (signal: {cf['signal']})
Reason: Azure {region} {azure_verdict} — staying on AWS {region}
Timestamp: {now_ts}

Dashboard: {DASHBOARD_URL}
"""
        alert_sent = send_sns(subject, body)
        write_failover_record(site, region, 'FAILOVER', 'azure', 'aws',
                               f'Azure {region} {azure_verdict} — staying on AWS {region}',
                               aws_verdict, azure_verdict, 0, alert_sent, **cf_kwargs)
        write_routing_record(site, region, 'aws', True, f'Azure {region} DOWN — staying on AWS')
        print(f"FAILOVER to AWS: {site} {region}")

    else:
        write_failover_record(site, region, 'NORMAL', 'none', 'aws',
                               'Both clouds healthy — performance routing active',
                               aws_verdict, azure_verdict, 0, False, **cf_kwargs)
        write_routing_record(site, region, 'aws', False, 'Both clouds healthy — performance routing active')
        print(f"NORMAL: {site} {region} — aws:{aws_verdict} azure:{azure_verdict}")

    if cf['confirmed_cloud'] not in ('unknown', 'not_wired', None):
        derived_active = 'aws' if (not aws_down) else ('azure' if not azure_down else 'none')
        if derived_active in ('aws', 'azure') and cf['confirmed_cloud'] != derived_active:
            send_sns(
                subject=f"CloudPulse MISMATCH: {site}/{region}",
                message=(f"Latency-derived active cloud={derived_active} but CloudFront "
                          f"is actually serving from {cf['confirmed_cloud']} "
                          f"(signal: {cf['signal']}).")
            )

def lambda_handler(event, context):
    print("Layer 13 — cloudpulse-failover-router started")
    for site in SITES:
        verdicts = get_cloud_verdicts(site)
        print(f"{site} verdicts: {verdicts}")
        handle_region(site, 'india', 'aws_india', 'azure_india', verdicts)
        handle_region(site, 'us',    'aws_us',    'azure_us',    verdicts)
    print("Layer 13 — failover routing complete")
    return {'statusCode': 200, 'body': 'Failover routing complete'}
