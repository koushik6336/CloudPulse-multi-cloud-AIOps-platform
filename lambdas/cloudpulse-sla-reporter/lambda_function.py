import json
import boto3
import calendar
import time
from datetime import datetime, timezone
from decimal import Decimal
from boto3.dynamodb.conditions import Key

dynamodb = boto3.resource('dynamodb', region_name='ap-south-1')
sns = boto3.client('sns', region_name='ap-south-1')

REALTIME_TABLE   = 'cloudpulse-realtime'
INCIDENTS_TABLE  = 'cloudpulse-incidents'
COMPARISON_TABLE = 'cloudpulse-comparison'
SCALING_TABLE    = 'cloudpulse-scaling'
SLA_TABLE        = 'cloudpulse-sla'
SNS_TOPIC_ARN    = 'arn:aws:sns:ap-south-1:YOUR_AWS_ACCOUNT_ID:cloudpulse-alerts'
SITES            = ['nexaflow', 'shopnex', 'paynex']

def get_month_range(now, current_month=False):
    if current_month:
        year, month = now.year, now.month
    else:
        if now.month == 1:
            year, month = now.year - 1, 12
        else:
            year, month = now.year, now.month - 1
    start    = f"{year}-{month:02d}-01T00:00:00Z"
    last_day = calendar.monthrange(year, month)[1]
    end      = f"{year}-{month:02d}-{last_day}T23:59:59Z"
    return f"{year}-{month:02d}", start, end

def query_table(table_name, site, sk_name, start_ts, end_ts):
    table = dynamodb.Table(table_name)
    items = []
    kwargs = {
        'KeyConditionExpression': Key('site').eq(site) & Key(sk_name).between(start_ts, end_ts)
    }
    while True:
        resp = table.query(**kwargs)
        items.extend(resp.get('Items', []))
        if 'LastEvaluatedKey' not in resp:
            break
        kwargs['ExclusiveStartKey'] = resp['LastEvaluatedKey']
    return items

def calculate_sla(site, month_str, start_ts, end_ts):
    records    = query_table(REALTIME_TABLE,  site, 'timestamp',      start_ts, end_ts)
    incidents  = query_table(INCIDENTS_TABLE, site, 'incident_start', start_ts, end_ts)
    scale_recs = query_table(SCALING_TABLE,   site, 'timestamp',      start_ts, end_ts)

    total = len(records)
    if total == 0:
        return {
            'site': site, 'month': month_str,
            'total_cycles': 0, 'healthy_cycles': 0,
            'uptime_pct': 0.0, 'avg_latency_ms': 0.0,
            'best_latency_ms': 0.0, 'worst_latency_ms': 0.0,
            'incident_count': 0, 'sla_status': 'NO_DATA',
            'cloud_winner': 'unknown', 'scale_up_events': 0,
            'aws_wins': 0, 'azure_wins': 0
        }

    healthy    = sum(1 for r in records if r.get('verdict') == 'HEALTHY')
    uptime_pct = round((healthy / total) * 100, 3)

    latencies  = [float(r['avg_latency']) for r in records if r.get('avg_latency')]
    avg_lat    = round(sum(latencies) / len(latencies), 1) if latencies else 0.0
    best_lat   = round(min(latencies), 1) if latencies else 0.0
    worst_lat  = round(max(latencies), 1) if latencies else 0.0

    comp_table = dynamodb.Table(COMPARISON_TABLE)
    year_int   = int(month_str[:4])
    month_int  = int(month_str[5:])
    aws_wins = azure_wins = 0
    for day in range(1, calendar.monthrange(year_int, month_int)[1] + 1):
        try:
            resp    = comp_table.get_item(Key={'date': f"{month_str}-{day:02d}", 'site': site})
            overall = resp.get('Item', {}).get('overall', '')
            if overall == 'aws':     aws_wins   += 1
            elif overall == 'azure': azure_wins += 1
        except Exception:
            pass

    scale_up_events = sum(1 for s in scale_recs
                          if s.get('action') in ('SCALE_UP', 'EMERGENCY_SCALE_UP'))

    if uptime_pct >= 99.9:   sla_status = 'MET'
    elif uptime_pct >= 99.0: sla_status = 'AT_RISK'
    else:                    sla_status = 'BREACHED'

    return {
        'site': site, 'month': month_str,
        'total_cycles': total, 'healthy_cycles': healthy,
        'uptime_pct': uptime_pct, 'avg_latency_ms': avg_lat,
        'best_latency_ms': best_lat, 'worst_latency_ms': worst_lat,
        'incident_count': len(incidents), 'sla_status': sla_status,
        'cloud_winner': 'azure' if azure_wins >= aws_wins else 'aws',
        'scale_up_events': scale_up_events,
        'aws_wins': aws_wins, 'azure_wins': azure_wins
    }

def save_sla(report):
    table   = dynamodb.Table(SLA_TABLE)
    ttl_val = int(time.time()) + (2 * 365 * 24 * 3600)
    item    = {k: (Decimal(str(v)) if isinstance(v, float) else v)
               for k, v in report.items()}
    item['ttl'] = ttl_val
    table.put_item(Item=item)

def lambda_handler(event, context):
    now           = datetime.now(timezone.utc)
    current_month = event.get('current_month', False)
    month_str, start_ts, end_ts = get_month_range(now, current_month)
    print(f"Generating SLA report for {month_str} ({start_ts} to {end_ts})")

    reports = []
    for site in SITES:
        r = calculate_sla(site, month_str, start_ts, end_ts)
        save_sla(r)
        reports.append(r)
        print(f"  {site}: {r['uptime_pct']}% | {r['sla_status']} | {r['incident_count']} incidents | {r['total_cycles']} cycles")

    lines = [f"CloudPulse SLA Report — {month_str}\n", "="*45]
    for r in reports:
        lines += [
            f"\n{r['site'].upper()}",
            f"  Uptime:          {r['uptime_pct']}%  [{r['sla_status']}]",
            f"  Total Cycles:    {r['total_cycles']}",
            f"  Healthy Cycles:  {r['healthy_cycles']}",
            f"  Incidents:       {r['incident_count']}",
            f"  Avg Latency:     {r['avg_latency_ms']}ms",
            f"  Best Latency:    {r['best_latency_ms']}ms",
            f"  Worst Latency:   {r['worst_latency_ms']}ms",
            f"  Cloud Winner:    {r['cloud_winner'].upper()}",
            f"  AWS Wins:        {r['aws_wins']} days",
            f"  Azure Wins:      {r['azure_wins']} days",
            f"  Scale-Up Events: {r['scale_up_events']}",
        ]
    lines += [
        "\n" + "="*45,
        "SLA Definitions:",
        "  MET      → uptime >= 99.9%",
        "  AT_RISK  → 99.0% - 99.9%",
        "  BREACHED → below 99.0%",
        "\nFull report on CloudPulse Dashboard:",
        "http://cloudpulse-dashboard-YOUR_AWS_ACCOUNT_ID.s3-website.ap-south-1.amazonaws.com"
    ]

    sns.publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=f"CloudPulse SLA Report — {month_str}",
        Message='\n'.join(lines)
    )
    print("SNS email sent ✅")

    return {
        'statusCode': 200,
        'body': json.dumps(
            {'month': month_str, 'reports': reports},
            default=lambda x: float(x) if isinstance(x, Decimal) else str(x)
        )
    }
