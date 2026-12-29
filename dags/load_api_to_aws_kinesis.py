from airflow import DAG
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import Variable
import requests

## External package
import json
from datetime import datetime
import boto3
import logging

logger = logging.getLogger(__name__)

api_base_url = 'https://jsonplaceholder.typicode.com'
stream_name = 'user-posts-data-stream-art'


## Setting up incremental user id (1 to 10, then back to 1)
def _set_api_user_id():
    try:
        last_user_id = int(Variable.get('api_user_id', default=0))
        new_user_id = 1 if last_user_id < 1 or last_user_id >= 10 else last_user_id + 1
        Variable.set(key='api_user_id', value=str(new_user_id))
        logger.info(f'Latest api user id {new_user_id}')
        return new_user_id
    except Exception as e:
        logger.info(f'ERROR WHILE SETTING UP userId param value:: {e}')
        raise


def _extract_userposts(**context):
    try:
        user_id = context['task_instance'].xcom_pull(task_ids='get_api_userId_params')
        response = requests.get(f'{api_base_url}/posts?userId={int(user_id)}', timeout=30)
        response.raise_for_status()
        user_posts = response.json()
        logger.info(f'api data||user_posts:: {user_posts}')
        return user_posts
    except Exception as e:
        logger.info(f'ERROR WHILE FETCHING USER POSTS API DATA:: {e}')
        raise


def _process_user_posts(**context):
    try:
        user_posts = context['task_instance'].xcom_pull(task_ids='extract_userposts')
        kinesis_client = boto3.client('kinesis', region_name='us-east-1')

        # Writing data one by one to kinesis data stream
        for user_post in user_posts:
            response = kinesis_client.put_record(
                StreamName=stream_name,
                Data=json.dumps(user_post) + '\n',
                PartitionKey=str(user_post['userId']),
                SequenceNumberForOrdering=str(user_post['id'] - 1)
            )
            logger.info(f"Produced record {response['SequenceNumber']} to shard {response['ShardId']}")

        return f'Total {len(user_posts)} posts written into kinesis stream `{stream_name}`'
    except Exception as e:
        logger.info(f'ERROR WHILE WRITING USER POSTS TO KINESIS STREAM:: {e}')
        raise


with DAG(dag_id='load_api_aws_kinesis', default_args={'owner': 'Sovan'}, tags=["api data load to s3"],
         start_date=datetime(2023, 9, 24), schedule='@daily', catchup=False):

    get_api_userId_params = PythonOperator(
        task_id='get_api_userId_params',
        python_callable=_set_api_user_id
    )

    extract_userposts = PythonOperator(
        task_id='extract_userposts',
        python_callable=_extract_userposts
    )

    write_userposts_to_stream = PythonOperator(
        task_id='write_userposts_to_stream',
        python_callable=_process_user_posts
    )

    get_api_userId_params >> extract_userposts >> write_userposts_to_stream
