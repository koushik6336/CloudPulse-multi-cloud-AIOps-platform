import json
import boto3
import urllib.request
import time
from datetime import datetime, timezone
from decimal import Decimal

dynamodb = boto3.resource('dynamodb', region_name='ap-south-1')
bedrock  = boto3.client('bedrock-runtime', region_name='ap-south-1')
sns      = boto3.client('sns', region_name='ap-south-1')

SNS_TOPIC_ARN = 'arn:aws:sns:ap-south-1:YOUR_AWS_ACCOUNT_ID:cloudpulse-alerts'

table           = dynamodb.Table('cloudpulse-aiops-results')
table_realtime  = dynamodb.Table('cloudpulse-realtime')
table_incidents = dynamodb.Table('cloudpulse-incidents')
table_compare   = dynamodb.Table('cloudpulse-comparison')

# ─────────────────────────────────────────
# ALERT DEDUP — 30 minute window
# ─────────────────────────────────────────
def already_alerted(site, verdict):
    try:
        response = table_incidents.get_item(
            Key={'site': site, 'incident_start': f"ALERT_LOCK_{site}"}
        )
        item = response.get('Item')
        if item:
            lock_time = int(item.get('ttl', 0))
            if lock_time > int(time.time()):
                print(f"[ALERT] Dedup active for {site} — skipping")
                return True
    except Exception as e:
        print(f"[ALERT] Dedup check error: {e}")
    return False

def set_alert_lock(site):
    try:
        table_incidents.put_item(Item={
            'site':           site,
            'incident_start': f"ALERT_LOCK_{site}",
            'ttl':            int(time.time()) + (30 * 60)
        })
    except Exception as e:
        print(f"[ALERT] Could not set lock: {e}")

# ─────────────────────────────────────────
# SEND SNS ALERT
# ─────────────────────────────────────────
def send_alert(site, result):
    verdict    = result['verdict']
    prediction = result['prediction']
    should_alert = verdict in ['WARNING', 'CRITICAL'] or prediction == 'DOWN_SOON'
    if not should_alert:
        return
    if already_alerted(site, verdict):
        return

    verdict_emoji = '🔴' if verdict == 'CRITICAL' else '⚠️'
    subject = f"CloudPulse Alert — {site.upper()} {verdict} {verdict_emoji}"
    message = f"""
CloudPulse AIOps Alert
{'='*45}

Site:         {site.upper()}
Verdict:      {verdict} {verdict_emoji}
Health Score: {result['health_score']}/100
Avg Latency:  {result['avg_latency']}ms
Root Cause:   {result['root_cause']}
Prediction:   {result['prediction']}
Timestamp:    {datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC

Cloud Performance:
  India → {result['india_best_cloud']}
  US    → {result['us_best_cloud']}

Benchmark Comparison:
  Google  → India: {result['benchmark'].get('google_india', 'N/A')}ms  US: {result['benchmark'].get('google_us', 'N/A')}ms
  YouTube → India: {result['benchmark'].get('youtube_india', 'N/A')}ms  US: {result['benchmark'].get('youtube_us', 'N/A')}ms

AI Summary:
{result['ai_summary']}

{'='*45}
Action Required: Check CloudPulse Dashboard
{'='*45}
    """.strip()

    try:
        sns.publish(TopicArn=SNS_TOPIC_ARN, Subject=subject, Message=message)
        print(f"[ALERT] SNS sent for {site} — {verdict}")
        set_alert_lock(site)
    except Exception as e:
        print(f"[ALERT] SNS publish failed: {e}")

# ─────────────────────────────────────────
# MESSAGE NORMALISER
# ─────────────────────────────────────────
def normalise(record):
    return {
        'probe':      record.get('probe')   or record.get('source', 'unknown'),
        'site':       record.get('site')    or record.get('site_id', 'unknown'),
        'site_type':  record.get('site_type', 'owned'),
        'cloud':      record.get('cloud',   'unknown'),
        'region':     record.get('region',  'unknown'),
        'hosting':    record.get('hosting', 'unknown'),
        'status':     record.get('status',  'UNKNOWN'),
        'latency_ms': int(record.get('latency_ms', 0)),
        'ssl_valid':  bool(record.get('ssl_valid', False)),
        'content_ok': bool(record.get('content_ok', True)),
        'health_score': int(record.get('health_score', 0)),
        'timestamp':  record.get('timestamp', datetime.now(timezone.utc).isoformat()),
    }

# ─────────────────────────────────────────
# ENGINE 1 — HEALTH CHECK (owned sites only)
# ─────────────────────────────────────────
def engine_health(probes):
    owned = [p for p in probes if p['site_type'] == 'owned']
    if not owned:
        owned = probes  # fallback if site_type missing

    up_count  = sum(1 for p in owned if p['status'] == 'UP')
    total     = len(owned)
    latencies = [p['latency_ms'] for p in owned if p['status'] == 'UP']
    avg_lat   = sum(latencies) / len(latencies) if latencies else 9999
    scores    = [p['health_score'] for p in owned]
    avg_score = sum(scores) / len(scores) if scores else 0

    if up_count == total and avg_lat < 300:
        verdict = 'HEALTHY'
    elif up_count == total and avg_lat >= 300:
        verdict = 'DEGRADED'
    elif up_count >= 1:
        verdict = 'WARNING'
    else:
        verdict = 'CRITICAL'

    return {
        'verdict':      verdict,
        'up_count':     up_count,
        'total_probes': total,
        'avg_latency':  round(avg_lat, 1),
        'avg_score':    round(avg_score, 1)
    }

# ─────────────────────────────────────────
# ENGINE 2 — ROOT CAUSE (uses benchmark probes)
# ─────────────────────────────────────────
def engine_root_cause(probes, verdict):
    if verdict == 'HEALTHY':
        return {'root_cause': 'none', 'internet_issue': False, 'detail': 'Site is healthy'}

    owned     = [p for p in probes if p['site_type'] == 'owned']
    benchmark = [p for p in probes if p['site_type'] == 'benchmark']

    slow_owned = [p for p in owned if p['latency_ms'] > 500 or p['status'] == 'DOWN']
    if not slow_owned:
        return {'root_cause': 'none', 'internet_issue': False, 'detail': 'Minor degradation'}

    # Use benchmark probe data instead of making extra HTTP calls
    if benchmark:
        # Ignore amazon (blocked by AWS Lambda) — only use google + youtube
        valid_benchmarks = [b for b in benchmark if b['site'] != 'amazon']
        slow_benchmarks  = [b for b in valid_benchmarks if b['latency_ms'] > 1000 or b['status'] == 'DOWN']
        internet_issue   = len(slow_benchmarks) >= len(valid_benchmarks) and len(valid_benchmarks) > 0

        bench_summary = {b['site']: b['latency_ms'] for b in valid_benchmarks}

        if internet_issue:
            detail = f"Internet degradation detected — benchmarks also slow {bench_summary}. Not a CloudPulse issue."
            root   = 'internet_degradation'
        else:
            detail = f"{len(slow_owned)} probe(s) slow/down. Benchmarks OK {bench_summary}. Real site issue!"
            root   = 'site_issue'

        return {
            'root_cause':     root,
            'internet_issue': internet_issue,
            'benchmark_data': bench_summary,
            'detail':         detail
        }
    else:
        # No benchmark data yet — fall back to basic check
        return {
            'root_cause':     'site_issue',
            'internet_issue': False,
            'detail':         f"{len(slow_owned)} probe(s) slow/down. No benchmark data available.'",
        }

# ─────────────────────────────────────────
# ENGINE 3 — PREDICTIVE FAILURE
# ─────────────────────────────────────────
def engine_predict(site, probes):
    owned = [p for p in probes if p['site_type'] == 'owned']
    if not owned:
        owned = probes

    try:
        from boto3.dynamodb.conditions import Key
        history = table.query(
            KeyConditionExpression=Key('site_id').eq(site),
            ScanIndexForward=False,
            Limit=12
        )
        items = history.get('Items', [])
    except Exception:
        items = []

    current_avg = sum(p['latency_ms'] for p in owned) / len(owned) if owned else 0

    if len(items) < 3:
        return {
            'prediction':  'stable',
            'trend':       'insufficient_data',
            'detail':      'Not enough history yet',
            'current_avg': round(current_avg, 1)
        }

    latencies = []
    for item in items[:6]:
        lat = item.get('avg_latency', 0)
        try:
            latencies.append(float(lat))
        except Exception:
            pass

    if len(latencies) < 2:
        return {'prediction': 'stable', 'trend': 'unknown', 'detail': 'Cannot read history', 'current_avg': round(current_avg, 1)}

    older_avg  = sum(latencies[3:]) / len(latencies[3:]) if len(latencies) > 3 else latencies[-1]
    newer_avg  = sum(latencies[:3]) / 3
    pct_change = ((newer_avg - older_avg) / older_avg * 100) if older_avg > 0 else 0

    if pct_change > 50:
        prediction = 'DOWN_SOON'
        trend      = 'rapidly_increasing'
        detail     = f"Latency up {round(pct_change)}% — failure likely within 2 hours!"
    elif pct_change > 25:
        prediction = 'DEGRADING'
        trend      = 'increasing'
        detail     = f"Latency up {round(pct_change)}% — watch closely"
    elif pct_change < -20:
        prediction = 'RECOVERING'
        trend      = 'improving'
        detail     = f"Latency improving by {round(abs(pct_change))}%"
    else:
        prediction = 'stable'
        trend      = 'flat'
        detail     = "Latency stable — no failure predicted"

    return {
        'prediction':  prediction,
        'trend':       trend,
        'pct_change':  round(pct_change, 1),
        'detail':      detail,
        'current_avg': round(current_avg, 1)
    }

# ─────────────────────────────────────────
# ENGINE 4 — CLOUD COMPARISON (owned only)
# ─────────────────────────────────────────
def engine_cloud_compare(probes):
    owned = [p for p in probes if p['site_type'] == 'owned']
    if not owned:
        owned = probes

    india = {'aws': None, 'azure': None}
    us    = {'aws': None, 'azure': None}

    for p in owned:
        lat = p['latency_ms'] if p['status'] == 'UP' else 9999
        if p['region'] == 'india':
            if p['cloud'] == 'aws':
                india['aws'] = lat
            else:
                india['azure'] = lat
        elif p['region'] == 'us':
            if p['cloud'] == 'aws':
                us['aws'] = lat
            else:
                us['azure'] = lat

    def winner(aws_lat, azure_lat):
        if aws_lat is None and azure_lat is None:
            return 'no_data', 0
        if aws_lat is None:
            return 'azure', 100
        if azure_lat is None:
            return 'aws', 100
        if azure_lat < aws_lat:
            pct = round((aws_lat - azure_lat) / aws_lat * 100, 1)
            return 'azure', pct
        elif aws_lat < azure_lat:
            pct = round((azure_lat - aws_lat) / azure_lat * 100, 1)
            return 'aws', pct
        else:
            return 'tie', 0

    india_winner, india_pct = winner(india['aws'], india['azure'])
    us_winner,    us_pct    = winner(us['aws'],    us['azure'])

    return {
        'india': {
            'aws_latency':   india['aws'],
            'azure_latency': india['azure'],
            'winner':        india_winner,
            'faster_by_pct': india_pct
        },
        'us': {
            'aws_latency':   us['aws'],
            'azure_latency': us['azure'],
            'winner':        us_winner,
            'faster_by_pct': us_pct
        },
        'overall_recommendation': india_winner if india_winner == us_winner else 'mixed'
    }

# ─────────────────────────────────────────
# ENGINE 5 — BENCHMARK SUMMARY
# ─────────────────────────────────────────
def engine_benchmark(probes):
    """Extract benchmark latencies per site per region"""
    benchmark = [p for p in probes if p['site_type'] == 'benchmark' and p['site'] != 'amazon']
    result = {}
    for b in benchmark:
        key = f"{b['site']}_{b['region']}"
        result[key] = b['latency_ms'] if b['status'] == 'UP' else None
    return result

# ─────────────────────────────────────────
# ENGINE 6 — BEDROCK AI SUMMARY
# ─────────────────────────────────────────
def engine_bedrock(site, health, root_cause, prediction, cloud_compare, benchmark):
    bench_str = ', '.join([f"{k}: {v}ms" for k, v in benchmark.items() if v]) or 'no benchmark data'

    prompt = f"""You are CloudPulse AIOps. Write a concise 3-sentence monitoring summary.

Site: {site}
Verdict: {health['verdict']} | Avg Latency: {health['avg_latency']}ms | Score: {health['avg_score']}/100
Root Cause: {root_cause['root_cause']} — {root_cause['detail']}
Prediction: {prediction['prediction']} — {prediction['detail']}
India: AWS {cloud_compare['india']['aws_latency']}ms vs Azure {cloud_compare['india']['azure_latency']}ms → {cloud_compare['india']['winner']} wins by {cloud_compare['india']['faster_by_pct']}%
US: AWS {cloud_compare['us']['aws_latency']}ms vs Azure {cloud_compare['us']['azure_latency']}ms → {cloud_compare['us']['winner']} wins by {cloud_compare['us']['faster_by_pct']}%
Benchmarks: {bench_str}

Write 3 sentences: (1) current status, (2) cloud comparison insight, (3) benchmark context or recommendation."""

    try:
        response = bedrock.invoke_model(
            modelId='apac.amazon.nova-micro-v1:0',
            body=json.dumps({
                'messages': [{'role': 'user', 'content': [{'text': prompt}]}]
            }),
            contentType='application/json',
            accept='application/json'
        )
        body = json.loads(response['body'].read())
        return body['output']['message']['content'][0]['text'].strip()
    except Exception as e:
        return f"AI summary unavailable: {str(e)}"

# ─────────────────────────────────────────
# SAVE FUNCTIONS
# ─────────────────────────────────────────
def to_decimal(obj):
    if isinstance(obj, float):
        return Decimal(str(obj))
    if isinstance(obj, dict):
        return {k: to_decimal(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [to_decimal(i) for i in obj]
    return obj

def save_to_dynamodb(site, result):
    item = to_decimal({
        'site_id':       site,
        'timestamp':     datetime.now(timezone.utc).isoformat(),
        'verdict':       result['verdict'],
        'health_score':  result['health_score'],
        'avg_latency':   result['avg_latency'],
        'root_cause':    result['root_cause'],
        'prediction':    result['prediction'],
        'india_winner':  result['india_best_cloud'],
        'us_winner':     result['us_best_cloud'],
        'ai_summary':    result['ai_summary'],
        'cloud_compare': result['cloud_compare'],
        'benchmark':     result['benchmark'],
        'probe_count':   result['probe_count'],
        'ttl':           int(time.time()) + (7 * 24 * 3600)
    })
    table.put_item(Item=item)

def save_to_realtime(site, result, timestamp):
    item = to_decimal({
        'site':             site,
        'timestamp':        timestamp,
        'verdict':          result['verdict'],
        'health_score':     result['health_score'],
        'avg_latency':      result['avg_latency'],
        'probe_count':      result['probe_count'],
        'root_cause':       result['root_cause'],
        'prediction':       result['prediction'],
        'india_best_cloud': result['india_best_cloud'],
        'us_best_cloud':    result['us_best_cloud'],
        'ai_summary':       result['ai_summary'],
        'cloud_compare':    result['cloud_compare'],
        'benchmark':        result['benchmark'],
        'ttl':              int(time.time()) + (7 * 24 * 3600)
    })
    table_realtime.put_item(Item=item)
    print(f"[TABLE 2 - realtime] Written for {site}")

def save_to_incidents(site, result, timestamp):
    verdict = result['verdict']
    if verdict not in ['WARNING', 'CRITICAL']:
        print(f"[TABLE 3 - incidents] Skipped {site} — verdict is {verdict}")
        return
    item = to_decimal({
        'site':           site,
        'incident_start': timestamp,
        'verdict':        verdict,
        'health_score':   result['health_score'],
        'avg_latency':    result['avg_latency'],
        'root_cause':     result['root_cause'],
        'prediction':     result['prediction'],
        'ai_summary':     result['ai_summary'],
        'benchmark':      result['benchmark'],
        'ttl':            int(time.time()) + (365 * 24 * 3600)
    })
    table_incidents.put_item(Item=item)
    print(f"[TABLE 3 - incidents] Logged for {site} — {verdict}")

def save_to_comparison(site, result, today):
    cloud = result.get('cloud_compare', {})
    india = cloud.get('india', {})
    us    = cloud.get('us', {})
    item  = to_decimal({
        'date':             today,
        'site':             site,
        'india_aws_ms':     india.get('aws_latency')   or 0,
        'india_azure_ms':   india.get('azure_latency') or 0,
        'india_winner':     india.get('winner', 'unknown'),
        'india_faster_pct': india.get('faster_by_pct', 0),
        'us_aws_ms':        us.get('aws_latency')      or 0,
        'us_azure_ms':      us.get('azure_latency')    or 0,
        'us_winner':        us.get('winner', 'unknown'),
        'us_faster_pct':    us.get('faster_by_pct', 0),
        'overall':          cloud.get('overall_recommendation', 'unknown'),
        'benchmark':        result['benchmark'],
        'ttl':              int(time.time()) + (90 * 24 * 3600)
    })
    table_compare.put_item(Item=item)
    print(f"[TABLE 4 - comparison] Written for {site} on {today}")

# ─────────────────────────────────────────
# MAIN HANDLER
# ─────────────────────────────────────────
def lambda_handler(event, context):
    print(f"Layer 3 triggered — {len(event.get('Records', []))} SQS records")

    all_probes = []
    for record in event.get('Records', []):
        try:
            body = json.loads(record['body'])
            if 'Message' in body:
                body = json.loads(body['Message'])
            all_probes.append(normalise(body))
        except Exception as e:
            print(f"Skipping bad record: {e}")

    if not all_probes:
        print("No valid probes found")
        return {'statusCode': 200, 'body': 'No valid probes'}

    # Group by site
    sites = {}
    for p in all_probes:
        site = p['site']
        if site not in sites:
            sites[site] = []
        sites[site].append(p)

    print(f"All sites in batch: {list(sites.keys())}")

    # Separate owned vs benchmark sites
    owned_sites     = {s: p for s, p in sites.items() if any(x['site_type'] == 'owned' for x in p)}
    benchmark_sites = {s: p for s, p in sites.items() if s in ['google', 'youtube']}

    print(f"Owned sites: {list(owned_sites.keys())}")
    print(f"Benchmark sites: {list(benchmark_sites.keys())}")

    # Build flat benchmark probe list for root cause engine
    benchmark_probes = []
    for s, probes in benchmark_sites.items():
        benchmark_probes.extend(probes)

    now       = datetime.now(timezone.utc)
    timestamp = now.isoformat()
    today     = now.strftime('%Y-%m-%d')

    results = {}
    for site, probes in owned_sites.items():
        print(f"\n--- Analysing {site} ({len(probes)} owned probes + {len(benchmark_probes)} benchmarks) ---")

        # Combine owned + benchmark probes for engines that need both
        all_site_probes = probes + benchmark_probes

        health      = engine_health(all_site_probes)
        root_cause  = engine_root_cause(all_site_probes, health['verdict'])
        prediction  = engine_predict(site, all_site_probes)
        cloud_cmp   = engine_cloud_compare(all_site_probes)
        benchmark   = engine_benchmark(all_site_probes)
        ai_summary  = engine_bedrock(site, health, root_cause, prediction, cloud_cmp, benchmark)

        india = cloud_cmp['india']
        us    = cloud_cmp['us']

        result = {
            'site':             site,
            'verdict':          health['verdict'],
            'health_score':     health['avg_score'],
            'avg_latency':      health['avg_latency'],
            'probe_count':      health['total_probes'],
            'root_cause':       root_cause['root_cause'],
            'prediction':       prediction['prediction'],
            'india_best_cloud': f"{india['winner'].upper()} India {india['azure_latency'] if india['winner']=='azure' else india['aws_latency']}ms",
            'us_best_cloud':    f"{us['winner'].upper()} US {us['azure_latency'] if us['winner']=='azure' else us['aws_latency']}ms",
            'cloud_compare':    cloud_cmp,
            'benchmark':        benchmark,
            'ai_summary':       ai_summary
        }

        print(f"Verdict: {result['verdict']} | Score: {result['health_score']} | Root: {result['root_cause']}")
        print(f"Prediction: {result['prediction']}")
        print(f"Benchmark: {benchmark}")
        print(f"AI: {ai_summary[:100]}...")

        try:
            save_to_dynamodb(site, result)
            print(f"[TABLE 1] Saved {site}")
        except Exception as e:
            print(f"[TABLE 1] FAILED for {site}: {e}")

        try:
            save_to_realtime(site, result, timestamp)
        except Exception as e:
            print(f"[TABLE 2] FAILED for {site}: {e}")

        try:
            save_to_incidents(site, result, timestamp)
        except Exception as e:
            print(f"[TABLE 3] FAILED for {site}: {e}")

        try:
            save_to_comparison(site, result, today)
        except Exception as e:
            print(f"[TABLE 4] FAILED for {site}: {e}")

        try:
            send_alert(site, result)
        except Exception as e:
            print(f"[ALERT] FAILED for {site}: {e}")

        results[site] = result

    print(f"\nLayer 3 complete — processed {len(results)} owned sites")
    return {
        'statusCode': 200,
        'body': json.dumps(results, default=str)
    }
