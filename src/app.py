import boto3

ATHENA_DATABASE = 'clickstream_db'
ATHENA_TABLE = 'clickstream'
ATHENA_OUTPUT = 's3://482874223891-clickstream-analytics-stack-analytics-bucket/athena=results/'

athena = boto3.client('athena')

def lambda_handler(event, context):
    query = f"MSCK REPAIR TABLE {ATHENA_TABLE};"
    
    try:
        response = athena.start_query_execution(
            QueryString=query,
            QueryExecutionContext={
                'Database': ATHENA_DATABASE
            },
            ResultConfiguration={
                'OutputLocation': ATHENA_OUTPUT
            }
        )
        
        query_execution_id = response['QueryExecutionId']
        print(f"QueryExecutionId: {query_execution_id}")

        return {
            'statusCode': 200,
            'body': f"MSCK REPAIR TABLE triggered successfully. QueryExecutionId: {query_execution_id}"
        }

    except Exception as e:
        print(f"An error occurred: {e}")
        return {
            'statusCode': 500,
            'body': f"An error occurred: {e}"
        }