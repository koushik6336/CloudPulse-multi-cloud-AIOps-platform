import json
import boto3
import os
from datetime import datetime, timezone
from decimal import Decimal

dynamodb = boto3.resource('dynamodb', region_name='ap-south-1')
cloudwatch = boto3.client('cloudwatch', region_name='ap-south-1')

SCALING_TABLE = 'cloudpulse-scaling'
ROUTING_TABLE = 'cloudpulse-routing'
REALTIME_TABLE = 'cloudpulse-realtime'

SITES = ['nexaflow', 'shopnex', 'paynex']

# Thresholds
SCALE_UP_USERS     = 100   # active users > 100 → scale up
SCALE_DOWN_USERS   = 20    # active users < 20  → scale down
LATENCY_THRESHOLD  = 500   # latency > 500ms    → scale up

def get_active_users(site):
    """Read active users from CloudWatch metrics (traffic gen pushes these)"""
    try:
        response = cloudwatch.get_metric_statistics(
            Namespace='CloudPulse/Traffic',
            MetricName='ActiveUsers',
            Dimensions=[{'Name': 'Site', 'Value': site}],
            StartTime=datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0),
            EndTime=datetime.now(timezone.utc),
            Period=300,
            Statistics=['Maximum']
        )
        datapoints = response.get('Datapoints', [])
        if datapoints:
            return int(max(d['Maximum'] for d in datapoints))
        return 0
    except Exception as e:
        print(f"Error getting active users for {site}: {e}")
        return 0

def get_latest_realtime(site):
    """Get latest record from cloudpulse-realtime for verdict + latency"""
    try:
        table = dynamodb.Table(REALTIME_TABLE)
        response = table.query(
            KeyConditionExpression=boto3.dynamodb.conditions.Key('site').eq(site),
            ScanIndexForward=False,
            Limit=1
        )
        items = response.get('Items', [])
        return items[0] if items else {}
    except Exception as e:
        print(f"Error reading realtime for {site}: {e}")
        return {}

def get_latest_routing(site):
    """Get latest routing decision for a site"""
    try:
        table = dynamodb.Table(ROUTING_TABLE)
        response = table.query(
            KeyConditionExpression=boto3.dynamodb.conditions.Key('site').eq(site),
            ScanIndexForward=False,
            Limit=1
        )
        items = response.get('Items', [])
        return items[0] if items else {}
    except Exception as e:
        print(f"Error reading routing for {site}: {e}")
        return {}

def save_scaling_event(site, action, reason, cloud, region, active_users, latency, current_scale, new_scale):
    """Save scaling event to cloudpulse-scaling table"""
    try:
        table = dynamodb.Table(SCALING_TABLE)
        now = datetime.now(timezone.utc)
        ttl = int(now.timestamp()) + (90 * 24 * 3600)  # 90 days TTL

        item = {
            'site':          site,
            'timestamp':     now.strftime('%Y-%m-%dT%H:%M:%SZ'),
            'action':        action,       # SCALE_UP / SCALE_DOWN / EMERGENCY_SCALE_UP / NO_ACTION
            'reason':        reason,
            'cloud':         cloud,        # aws / azure
            'region':        region,       # india / us / global
            'active_users':  Decimal(str(active_users)),
            'latency_ms':    Decimal(str(latency)),
            'scale_from':    Decimal(str(current_scale)),
            'scale_to':      Decimal(str(new_scale)),
            'ttl':           ttl
        }
        table.put_item(Item=item)
        print(f"  Saved: {action} for {site} on {cloud}/{region}")
    except Exception as e:
        print(f"Error saving scaling event: {e}")

def push_cloudwatch_metric(site, action, new_scale):
    """Push scaling metrics to CloudWatch"""
    try:
        cloudwatch.put_metric_data(
            Namespace='CloudPulse/AutoScaling',
            MetricData=[
                {
                    'MetricName': 'ScaleUpEvent',
                    'Dimensions': [{'Name': 'Site', 'Value': site}],
                    'Value': 1 if 'SCALE_UP' in action else 0,
                    'Unit': 'Count'
                },
                {
                    'MetricName': 'ScaleDownEvent',
                    'Dimensions': [{'Name': 'Site', 'Value': site}],
                    'Value': 1 if action == 'SCALE_DOWN' else 0,
                    'Unit': 'Count'
                },
                {
                    'MetricName': 'CurrentScale',
                    'Dimensions': [{'Name': 'Site', 'Value': site}],
                    'Value': float(new_scale),
                    'Unit': 'Count'
                }
            ]
        )
    except Exception as e:
        print(f"Error pushing CloudWatch metric: {e}")

def decide_scaling(site, active_users, verdict, avg_latency, routing):
    """
    Core scaling logic:
    - active_users > 100    → SCALE_UP on winning cloud
    - latency > 500ms       → SCALE_UP on that region
    - verdict = CRITICAL    → EMERGENCY_SCALE_UP immediately
    - active_users < 20     → SCALE_DOWN to save cost
    """
    events = []

    winning_cloud = routing.get('india_route', 'aws')
    india_latency  = float(routing.get('india_aws_ms', avg_latency) if winning_cloud == 'aws' else routing.get('india_azure_ms', avg_latency))
    us_latency     = float(routing.get('us_aws_ms', avg_latency) if routing.get('us_route', 'aws') == 'aws' else routing.get('us_azure_ms', avg_latency))

    # EMERGENCY — CRITICAL verdict
    if verdict == 'CRITICAL':
        events.append({
            'action': 'EMERGENCY_SCALE_UP',
            'reason': f'CRITICAL verdict — emergency scale up',
            'cloud':  winning_cloud,
            'region': 'global',
            'scale_from': 1, 'scale_to': 5
        })
        return events

    # High traffic → scale up winning cloud
    if active_users > SCALE_UP_USERS:
        events.append({
            'action': 'SCALE_UP',
            'reason': f'Active users {active_users} exceeded threshold {SCALE_UP_USERS}',
            'cloud':  winning_cloud,
            'region': 'global',
            'scale_from': 1, 'scale_to': 3
        })

    # High India latency → scale up India region
    if india_latency > LATENCY_THRESHOLD:
        events.append({
            'action': 'SCALE_UP',
            'reason': f'India latency {india_latency}ms exceeded {LATENCY_THRESHOLD}ms threshold',
            'cloud':  routing.get('india_route', 'aws'),
            'region': 'india',
            'scale_from': 1, 'scale_to': 2
        })

    # High US latency → scale up US region
    if us_latency > LATENCY_THRESHOLD:
        events.append({
            'action': 'SCALE_UP',
            'reason': f'US latency {us_latency}ms exceeded {LATENCY_THRESHOLD}ms threshold',
            'cloud':  routing.get('us_route', 'aws'),
            'region': 'us',
            'scale_from': 1, 'scale_to': 2
        })

    # Low traffic → scale down
    if active_users < SCALE_DOWN_USERS and active_users > 0:
        events.append({
            'action': 'SCALE_DOWN',
            'reason': f'Active users {active_users} below threshold {SCALE_DOWN_USERS} — saving cost',
            'cloud':  winning_cloud,
            'region': 'global',
            'scale_from': 3, 'scale_to': 1
        })

    # No action needed
    if not events:
        events.append({
            'action': 'NO_ACTION',
            'reason': f'Traffic normal — users={active_users}, latency={avg_latency}ms',
            'cloud':  winning_cloud,
            'region': 'global',
            'scale_from': 1, 'scale_to': 1
        })

    return events

def lambda_handler(event, context):
    print("CloudPulse Auto Scaler started")
    total_events = 0

    for site in SITES:
        print(f"\nChecking site: {site}")

        # Get data
        active_users = get_active_users(site)
        realtime     = get_latest_realtime(site)
        routing      = get_latest_routing(site)

        verdict     = realtime.get('verdict', 'HEALTHY')
        avg_latency = float(realtime.get('avg_latency', 0))

        print(f"  users={active_users}, verdict={verdict}, latency={avg_latency}ms")

        # Decide scaling
        events = decide_scaling(site, active_users, verdict, avg_latency, routing)

        # Save all events
        for ev in events:
            save_scaling_event(
                site         = site,
                action       = ev['action'],
                reason       = ev['reason'],
                cloud        = ev['cloud'],
                region       = ev['region'],
                active_users = active_users,
                latency      = avg_latency,
                current_scale= ev['scale_from'],
                new_scale    = ev['scale_to']
            )
            push_cloudwatch_metric(site, ev['action'], ev['scale_to'])
            total_events += 1

    print(f"\nScaler complete — {total_events} events written")
    return {'statusCode': 200, 'body': json.dumps({'events': total_events})}
