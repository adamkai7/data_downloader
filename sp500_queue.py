import boto3
import json
import os

S3_BUCKET = os.environ.get("S3_BUCKET", "atombucket123")
SQS_QUEUE_URL = os.environ.get("SQS_QUEUE_URL", "https://sqs.us-east-1.amazonaws.com/590183791055/sp500-ticker-queue")
'''
this is the batcher that sends batches of tickers to sqs and the downloader


'''
def read_tickers_from_s3(bucket, key):
    s3 = boto3.client("s3")
    try:
        print(f"Reading tickers from s3://{bucket}/{key}")
        response = s3.get_object(Bucket=bucket, Key=key)
        content = response['Body'].read().decode('utf-8')
        tickers = [ticker.strip().upper() for ticker in content.split('\n') if ticker.strip()]
        print(f"Found {len(tickers)} tickers")
        return tickers
    except Exception as e:
        print(f"Error reading tickers: {str(e)}")
        return []

def send_tickers_to_sqs(tickers, queue_url):
    sqs = boto3.client('sqs')
    batch_size = 10
    total_sent = 0
    
    for i in range(0, len(tickers), batch_size):
        batch = tickers[i:i + batch_size]
        entries = []
        
        for j, ticker in enumerate(batch):
            entries.append({
                'Id': str(i + j),
                'MessageBody': json.dumps({
                    'ticker': ticker,
                    'index': i + j,
                    'total': len(tickers)
                })
            })
        
        try:
            sqs.send_message_batch(QueueUrl=queue_url, Entries=entries)
            total_sent += len(entries)
            print(f"Sent batch {i//batch_size + 1} ({len(entries)} tickers)")
        except Exception as e:
            print(f"Error sending batch {i//batch_size + 1}: {str(e)}")
    
    return total_sent

def lambda_handler(event, context):
    '''
    will see this in the output prints
    '''

    print("Starting ticker queue loader")
    tickers = read_tickers_from_s3(S3_BUCKET, "ticker/sp500.txt")
    
    if not tickers:
        return {'statusCode': 400, 'body': 'Failed to read tickers'}
    
    messages_sent = send_tickers_to_sqs(tickers, SQS_QUEUE_URL)
    
    return {
        'statusCode': 200,
        'body': json.dumps({
            'message': 'Successfully loaded queue',
            'total_tickers': len(tickers),
            'sent': messages_sent
        })
    }
