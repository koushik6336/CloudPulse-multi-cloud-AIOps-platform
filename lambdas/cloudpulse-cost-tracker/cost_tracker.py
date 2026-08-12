import json
import boto3
import os
from datetime import datetime, timedelta, timezone
from decimal import Decimal

dynamodb = boto3.resource('dynamodb', region_name='ap-south-1')
cloudwatch = boto3.client('cloudwatch', region_name='ap-south-1')
sns = boto3.client('sns', region_name='ap-south-1')

COSTS_TABLE = 'cloudpulse-costs'
COMPARISON_TABLE = 'cloudpulse-comparison'
SNS_TOPIC_ARN = os.environ.get('SNS_TOPIC_ARN', '')
SITES = ['nexaflow', 'shopnex', 'paynex']
BUDGET_THRESHOLD_USD = 5.0

def get_cloudwatch_usage(site, start_time, end_time):
    try:
        lambda_resp = cloudwatch.get_metric_statistics(
            Namespace='AWS/Lambda',
            MetricName='Invocations',
            Dimensions=[{'Name': 'FunctionName', 'Value': 'cloudpulse-aiops'}],
            StartTime=start_time,
            EndTime=end_time,
            Period=86400,
            Statistics=['Sum']
        )
        lambda_invocations = sum(p['Sum'] for p in lambda_resp.get('Datapoints', [])) / 3

        sqs_resp = cloudwatch.get_metric_statistics(
            Namespace='AWS/SQS',
            MetricName='NumberOfMessagesSent',
            Dimensions=[{'Name': 'QueueName', 'Value': 'cloudpulse-queue'}],
            StartTime=start_time,
            EndTime=end_time,
            Period=86400,
            Statistics=['Sum']
        )
        sqs_messages = sum(p['Sum'] for p in sqs_resp.get('Datapoints', [])) / 3

        dynamo_resp = cloudwatch.get_metric_statistics(
            Namespace='AWS/DynamoDB',
            MetricName='ConsumedWriteCapacityUnits',
            Dimensions=[{'Name': 'TableName', 'Value': 'cloudpulse-realtime'}],
            StartTime=start_time,
            EndTime=end_time,
            Period=86400,
            Statistics=['Sum']
        )
        dynamo_writes = sum(p['Sum'] for p in dynamo_resp.get('Datapoints', [])) / 3

        return {
            'lambda_invocations': round(lambda_invocations),
            'sqs_messages': round(sqs_messages),
            'dynamo_writes': round(dynamo_writes)
        }
    except Exception as e:
        print(f"CloudWatch error for {site}: {e}")
        return {'lambda_invocations': 288, 'sqs_messages': 288, 'dynamo_writes': 288}

def usage_to_cost_score(usage):
    lambda_score = max(0, 100 - (usage['lambda_invocations'] / 333.33))
    sqs_score = max(0, 100 - (usage['sqs_messages'] / 333.33))
    dynamo_score = max(0, 100 - (usage['dynamo_writes'] / 0.25))
    return round((lambda_score + sqs_score + dynamo_score) / 3, 1)

def estimate_monthly_cost_usd(usage):
    lambda_cost = usage['lambda_invocations'] * 30 * 0.0000002
    sqs_cost = usage['sqs_messages'] * 30 * 0.00000040
    dynamo_cost = usage['dynamo_writes'] * 30 * 0.00065
    return round(lambda_cost + sqs_cost + dynamo_cost, 4)

def get_perf_score(site):
    try:
        table = dynamodb.Table(COMPARISON_TABLE)
        today = datetime.now(timezone.utc).strftime('%Y-%m-%d')
        resp = table.get_item(Key={'date': today, 'site': site})
        item = resp.get('Item', {})
        india_aws = float(item.get('india_aws_ms', 100))
        india_azure = float(item.get('india_azure_ms', 100))
        us_aws = float(item.get('us_aws_ms', 100))
        us_azure = float(item.get('us_azure_ms', 100))
        avg_aws = (india_aws + us_aws) / 2
        avg_azure = (india_azure + us_azure) / 2
        aws_perf = max(0, 100 - (avg_aws / 5))
        azure_perf = max(0, 100 - (avg_azure / 5))
        winner = item.get('overall', 'aws')
        return round(aws_perf, 1), round(azure_perf, 1), winner
    except Exception as e:
        print(f"Perf score error for {site}: {e}")
        return 80.0, 85.0, 'azure'

def lambda_handler(event, context):
    now = datetime.now(timezone.utc)
    today = now.strftime('%Y-%m-%d')
    yesterday_start = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
    yesterday_end = now.replace(hour=0, minute=0, second=0, microsecond=0)

    table = dynamodb.Table(COSTS_TABLE)
    ttl = int((now + timedelta(days=90)).timestamp())

    results = []
    total_est_monthly = 0.0

    for site in SITES:
        usage = get_cloudwatch_usage(site, yesterday_start, yesterday_end)
        cost_score = usage_to_cost_score(usage)
        est_monthly_usd = estimate_monthly_cost_usd(usage)
        total_est_monthly += est_monthly_usd

        aws_perf, azure_perf, perf_winner = get_perf_score(site)

        aws_combined = round((aws_perf * 0.6) + (cost_score * 0.4), 1)
        azure_combined = round((azure_perf * 0.6) + (cost_score * 0.4), 1)

        if azure_combined > aws_combined + 2:
            recommended = 'azure'
            reason = f"Azure {azure_combined - aws_combined:.1f}pts ahead (perf + cost)"
        elif aws_combined > azure_combined + 2:
            recommended = 'aws'
            reason = f"AWS {aws_combined - azure_combined:.1f}pts ahead (perf + cost)"
        else:
            recommended = perf_winner
            reason = "Scores within 2pts — performance tiebreaker"

        record = {
            'date': today,
            'site': site,
            'lambda_invocations': Decimal(str(usage['lambda_invocations'])),
            'sqs_messages': Decimal(str(usage['sqs_messages'])),
            'dynamo_writes': Decimal(str(usage['dynamo_writes'])),
            'cost_score': Decimal(str(cost_score)),
            'est_monthly_usd': Decimal(str(est_monthly_usd)),
            'aws_perf_score': Decimal(str(aws_perf)),
            'azure_perf_score': Decimal(str(azure_perf)),
            'aws_combined_score': Decimal(str(aws_combined)),
            'azure_combined_score': Decimal(str(azure_combined)),
            'recommended_cloud': recommended,
            'reason': reason,
            'ttl': ttl
        }

        table.put_item(Item=record)
        results.append(record)
        print(f"Saved: {site} → {recommended} | AWS:{aws_combined} Azure:{azure_combined}")

    if total_est_monthly > BUDGET_THRESHOLD_USD and SNS_TOPIC_ARN:
        sns.publish(
            TopicArn=SNS_TOPIC_ARN,
            Subject="CloudPulse Budget Alert",
            Message=f"Estimated monthly cost ${total_est_monthly:.4f} exceeds threshold ${BUDGET_THRESHOLD_USD:.2f}"
        )

    return {'statusCode': 200, 'body': json.dumps({'date': today, 'sites_processed': len(results)})}
