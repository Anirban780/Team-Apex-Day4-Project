#!/usr/bin/env python
import sys
import argparse
import logging
import json
import pandas as pd
import boto3
from io import BytesIO
from datetime import datetime

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


def parse_args():
    parser = argparse.ArgumentParser(description='Sigma Apex Glue ETL')
    parser.add_argument('--bucket_name', required=True)
    parser.add_argument('--date_partition', required=True)
    parser.add_argument('--job_type', required=True, choices=['orders', 'reference'])
    # FIX: Use parse_known_args so Glue's injected arguments don't crash the script
    args, _ = parser.parse_known_args()
    return args


def upload_to_s3(df, bucket, key):
    csv_bytes = df.to_csv(index=False).encode('utf-8')
    s3 = boto3.client('s3')
    s3.put_object(Body=csv_bytes, Bucket=bucket, Key=key)
    logger.info(f'Uploaded {key} to s3://{bucket}/{key}')


def write_json_to_s3(data, bucket, key):
    s3 = boto3.client('s3')
    s3.put_object(Body=json.dumps(data).encode('utf-8'), Bucket=bucket, Key=key)
    logger.info(f'Uploaded JSON report to s3://{bucket}/{key}')


def process_orders(bucket, date_partition):
    raw_key = f'raw/orders/date={date_partition}/orders.csv'
    s3 = boto3.client('s3')
    obj = s3.get_object(Bucket=bucket, Key=raw_key)
    df = pd.read_csv(BytesIO(obj['Body'].read()))
    input_rows = len(df)
    null_customer_ids = df['customer_id'].isnull().sum()
    negative_amounts = (df['amount'] < 0).sum()
    duplicate_order_ids = df['order_id'].duplicated().sum()
    df = df.dropna(subset=['customer_id'])
    df['amount'] = df['amount'].abs()
    df = df.drop_duplicates(subset=['order_id'], keep='first')
    df['processed_at'] = datetime.utcnow().isoformat()
    df['is_high_value'] = df['amount'] > 10000
    df['is_high_value'] = df['is_high_value'].astype(str)
    output_rows = len(df)
    rows_dropped = input_rows - output_rows
    # Write cleaned data
    cleaned_key = f'processed/orders/date={date_partition}/orders.csv'
    upload_to_s3(df, bucket, cleaned_key)
    # Write quality report
    report = {
        'date': date_partition,
        'input_rows': input_rows,
        'output_rows': output_rows,
        'null_customer_ids': int(null_customer_ids),
        'negative_amounts': int(negative_amounts),
        'duplicate_order_ids': int(duplicate_order_ids),
        'rows_dropped': rows_dropped,
        'status': 'SUCCESS'
    }
    report_key = f'reports/quality_report_{date_partition}.json'
    write_json_to_s3(report, bucket, report_key)


def copy_reference(bucket):
    s3 = boto3.client('s3')
    for fname in ['customers.csv', 'products.csv']:
        raw_key = f'raw/{fname}'
        obj = s3.get_object(Bucket=bucket, Key=raw_key)
        df = pd.read_csv(BytesIO(obj['Body'].read()))
        # raw location already exists; copy to processed as well
        processed_key = f'processed/{fname}'
        upload_to_s3(df, bucket, processed_key)


def main():
    try:
        args = parse_args()
        if args.job_type == 'orders':
            logger.info('Starting orders ETL')
            process_orders(args.bucket_name, args.date_partition)
        elif args.job_type == 'reference':
            logger.info('Starting reference data copy')
            copy_reference(args.bucket_name)
        logger.info('ETL job completed successfully')
    except Exception as e:
        logger.error(f'ETL job failed: {e}', exc_info=True)
        raise

if __name__ == '__main__':
    main()