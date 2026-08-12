import json
import boto3
from boto3.dynamodb.conditions import Key
from decimal import Decimal

dynamodb = boto3.resource('dynamodb', region_name='ap-south-1')
table_realtime  = dynamodb.Table('cloudpulse-realtime')
table_incidents = dynamodb.Table('cloudpulse-incidents')
table_compare   = dynamodb.Table('cloudpulse-comparison')
table_routing   = dynamodb.Table('cloudpulse-routing')
table_costs     = dynamodb.Table('cloudpulse-costs')
table_scaling   = dynamodb.Table('cloudpulse-scaling')
table_failover  = dynamodb.Table('cloudpulse-failover')

CORS_HEADERS = {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Headers': 'Content-Type',
    'Access-Control-Allow-Methods': 'GET,OPTIONS',
    'Content-Type': 'application/json'
}

SITES = ['nexaflow', 'shopnex', 'paynex']

def get_status():
    results = []
    for site in SITES:
        try:
            response = table_realtime.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=1
            )
            items = response.get('Items', [])
            if items:
                item = items[0]
                results.append({
                    'site': item.get('site'), 'timestamp': str(item.get('timestamp')),
                    'verdict': item.get('verdict'), 'health_score': float(item.get('health_score', 0)),
                    'avg_latency': float(item.get('avg_latency', 0)), 'probe_count': int(item.get('probe_count', 0)),
                    'root_cause': item.get('root_cause'), 'prediction': item.get('prediction'),
                    'india_best_cloud': item.get('india_best_cloud'), 'us_best_cloud': item.get('us_best_cloud'),
                    'ai_summary': item.get('ai_summary'), 'cloud_compare': item.get('cloud_compare', {}),
                    'benchmark': item.get('benchmark', {})
                })
            else:
                results.append({'site': site, 'verdict': 'NO_DATA'})
        except Exception as e:
            results.append({'site': site, 'verdict': 'ERROR', 'error': str(e)})
    return results

def get_incidents():
    results = []
    for site in SITES:
        try:
            response = table_incidents.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=5
            )
            for item in response.get('Items', []):
                if str(item.get('incident_start', '')).startswith('ALERT_LOCK'):
                    continue
                results.append({
                    'site': item.get('site'), 'incident_start': str(item.get('incident_start')),
                    'verdict': item.get('verdict'), 'health_score': float(item.get('health_score', 0)),
                    'avg_latency': float(item.get('avg_latency', 0)),
                    'root_cause': item.get('root_cause'), 'prediction': item.get('prediction'),
                    'ai_summary': item.get('ai_summary')
                })
        except Exception as e:
            results.append({'site': site, 'error': str(e)})
    return results

def get_compare():
    results = []
    for site in SITES:
        try:
            response = table_compare.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=7
            )
            for item in response.get('Items', []):
                results.append({
                    'date': item.get('date'), 'site': item.get('site'),
                    'india_aws_ms': float(item.get('india_aws_ms', 0)),
                    'india_azure_ms': float(item.get('india_azure_ms', 0)),
                    'india_winner': item.get('india_winner'),
                    'india_faster_pct': float(item.get('india_faster_pct', 0)),
                    'us_aws_ms': float(item.get('us_aws_ms', 0)),
                    'us_azure_ms': float(item.get('us_azure_ms', 0)),
                    'us_winner': item.get('us_winner'),
                    'us_faster_pct': float(item.get('us_faster_pct', 0)),
                    'overall': item.get('overall'),
                    'benchmark': item.get('benchmark', {})
                })
        except Exception as e:
            results.append({'site': site, 'error': str(e)})
    return results

def get_routing():
    results = []
    for site in SITES:
        try:
            response = table_routing.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=1
            )
            items = response.get('Items', [])
            if items:
                item = items[0]
                results.append({
                    'site': item.get('site'), 'timestamp': str(item.get('timestamp')),
                    'india_route': item.get('india_route'), 'us_route': item.get('us_route'),
                    'india_reason': item.get('india_reason'), 'us_reason': item.get('us_reason'),
                    'india_aws_ms': str(item.get('india_aws_ms', 0)),
                    'india_azure_ms': str(item.get('india_azure_ms', 0)),
                    'us_aws_ms': str(item.get('us_aws_ms', 0)),
                    'us_azure_ms': str(item.get('us_azure_ms', 0))
                })
            else:
                results.append({'site': site, 'india_route': 'NO_DATA'})
        except Exception as e:
            results.append({'site': site, 'error': str(e)})
    return results

def get_costs():
    results = []
    for site in SITES:
        try:
            response = table_costs.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=5
            )
            items = response.get('Items', [])
            latest = items[0] if items else None
            results.append({
                'site': site,
                'latest': {
                    'timestamp': str(latest.get('timestamp')),
                    'aws_cost': float(latest.get('aws_cost', 0)),
                    'azure_cost': float(latest.get('azure_cost', 0)),
                    'winner': latest.get('winner')
                } if latest else None,
                'history': [
                    {
                        'timestamp': str(i.get('timestamp')),
                        'aws_cost': float(i.get('aws_cost', 0)),
                        'azure_cost': float(i.get('azure_cost', 0)),
                        'winner': i.get('winner')
                    } for i in items
                ]
            })
        except Exception as e:
            results.append({'site': site, 'error': str(e)})
    return results

def get_scaling():
    results = []
    for site in SITES:
        try:
            response = table_scaling.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=1
            )
            items = response.get('Items', [])
            latest = items[0] if items else None

            history_resp = table_scaling.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=5
            )
            history = history_resp.get('Items', [])

            results.append({
                'site': site,
                'action': latest.get('action') if latest else 'NO_DATA',
                'reason': latest.get('reason') if latest else '',
                'cloud': latest.get('cloud') if latest else '',
                'region': latest.get('region') if latest else '',
                'active_users': int(latest.get('active_users', 0)) if latest else 0,
                'latency_ms': int(latest.get('latency_ms', 0)) if latest else 0,
                'scale_from': int(latest.get('scale_from', 1)) if latest else 1,
                'scale_to': int(latest.get('scale_to', 1)) if latest else 1,
                'timestamp': str(latest.get('timestamp')) if latest else '',
                'history': [
                    {
                        'action': i.get('action'),
                        'reason': i.get('reason'),
                        'cloud': i.get('cloud'),
                        'region': i.get('region'),
                        'scale_to': int(i.get('scale_to', 1)),
                        'timestamp': str(i.get('timestamp'))
                    } for i in history
                ]
            })
        except Exception as e:
            results.append({'site': site, 'error': str(e)})
    return results

def get_failover():
    results = []
    for site in SITES:
        try:
            # Get latest record
            latest_resp = table_failover.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=1
            )
            latest_items = latest_resp.get('Items', [])
            latest = latest_items[0] if latest_items else None

            # Get last 50 records to find significant events
            history_resp = table_failover.query(
                KeyConditionExpression=Key('site').eq(site),
                ScanIndexForward=False, Limit=50
            )
            all_records = history_resp.get('Items', [])

            # Filter: keep FAILOVER and EMERGENCY events + latest NORMAL
            significant = []
            normal_added = False
            for e in all_records:
                et = e.get('event_type', 'NORMAL')
                if et in ['FAILOVER', 'EMERGENCY']:
                    significant.append(e)
                elif et == 'NORMAL' and not normal_added:
                    significant.append(e)
                    normal_added = True
                if len(significant) >= 5:
                    break

            # Determine current status from latest record
            current_status = 'NORMAL'
            if latest:
                event_type = latest.get('event_type', 'NORMAL')
                if event_type in ['FAILOVER', 'EMERGENCY']:
                    current_status = event_type

            results.append({
                'site': site,
                'failover_status': current_status,
                'active_cloud': latest.get('active_cloud', 'aws') if latest else 'aws',
                'failed_cloud': latest.get('failed_cloud', 'none') if latest else 'none',
                'reason': latest.get('reason', 'No data yet') if latest else 'No data yet',
                'failover_started': latest.get('timestamp', '') if latest else '',
                'aws_verdict': latest.get('aws_verdict', 'UNKNOWN') if latest else 'UNKNOWN',
                'azure_verdict': latest.get('azure_verdict', 'UNKNOWN') if latest else 'UNKNOWN',
                'region': latest.get('region', '') if latest else '',
                'cloudfront_confirmed_cloud': latest.get('cloudfront_confirmed_cloud', 'not_checked') if latest else 'not_checked',
                'cloudfront_signal': latest.get('cloudfront_signal', 'none') if latest else 'none',
                'cloudfront_http_status': int(latest.get('cloudfront_http_status', 0)) if latest else 0,
                'cloudfront_probe_latency_ms': float(latest.get('cloudfront_probe_latency_ms', 0)) if latest else 0,
                'last_5_events': [
                    {
                        'timestamp': str(e.get('timestamp')),
                        'event_type': e.get('event_type'),
                        'region': e.get('region'),
                        'failed_cloud': e.get('failed_cloud'),
                        'active_cloud': e.get('active_cloud'),
                        'reason': e.get('reason'),
                        'aws_verdict': e.get('aws_verdict'),
                        'azure_verdict': e.get('azure_verdict')
                    }
                    for e in significant
                ]
            })
        except Exception as e:
            results.append({'site': site, 'failover_status': 'ERROR', 'error': str(e)})
    return results

def handle_sla(event):
    from boto3.dynamodb.conditions import Key
    table = boto3.resource('dynamodb', region_name='ap-south-1').Table('cloudpulse-sla')
    sites = ['nexaflow', 'shopnex', 'paynex']
    results = []
    from datetime import datetime, timezone
    now = datetime.now(timezone.utc)
    months = []
    y, m = now.year, now.month
    for _ in range(3):
        months.append(f"{y}-{m:02d}")
        m -= 1
        if m == 0:
            m = 12
            y -= 1
    for site in sites:
        site_data = {'site': site, 'months': []}
        for month_str in months:
            try:
                resp = table.get_item(Key={'month': month_str, 'site': site})
                item = resp.get('Item')
                if item:
                    site_data['months'].append({
                        'month':            item.get('month'),
                        'uptime_pct':       float(item.get('uptime_pct', 0)),
                        'avg_latency_ms':   float(item.get('avg_latency_ms', 0)),
                        'best_latency_ms':  float(item.get('best_latency_ms', 0)),
                        'worst_latency_ms': float(item.get('worst_latency_ms', 0)),
                        'incident_count':   int(item.get('incident_count', 0)),
                        'sla_status':       item.get('sla_status', 'NO_DATA'),
                        'cloud_winner':     item.get('cloud_winner', 'unknown'),
                        'scale_up_events':  int(item.get('scale_up_events', 0)),
                        'total_cycles':     int(item.get('total_cycles', 0)),
                        'healthy_cycles':   int(item.get('healthy_cycles', 0)),
                        'aws_wins':         int(item.get('aws_wins', 0)),
                        'azure_wins':       int(item.get('azure_wins', 0)),
                    })
            except Exception as e:
                print(f"SLA fetch error {site} {month_str}: {e}")
        results.append(site_data)
    return results

def lambda_handler(event, context):
    print(f"API request: {json.dumps(event)}")
    http_method = event.get('httpMethod', 'GET')
    path = event.get('path', '/')
    if path == '/sla':
        data = handle_sla(event)
        return {
            'statusCode': 200,
            'headers': {'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*'},
            'body': json.dumps(data, default=str)
        }
    if http_method == 'OPTIONS':
        return {'statusCode': 200, 'headers': CORS_HEADERS, 'body': ''}
    try:
        if path == '/status':       data = get_status()
        elif path == '/incidents':  data = get_incidents()
        elif path == '/compare':    data = get_compare()
        elif path == '/routing':    data = get_routing()
        elif path == '/costs':      data = get_costs()
        elif path == '/scaling':    data = get_scaling()
        elif path == '/failover':   data = get_failover()
        else:                       data = {'error': 'Unknown path', 'path': path}
        return {'statusCode': 200, 'headers': CORS_HEADERS, 'body': json.dumps(data, default=str)}
    except Exception as e:
        return {'statusCode': 500, 'headers': CORS_HEADERS, 'body': json.dumps({'error': str(e)})}
