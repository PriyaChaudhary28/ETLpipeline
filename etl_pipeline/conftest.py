import os
import sys

# Add the etl_pipeline project root to Python path so pytest can resolve
# imports like `from tasks.extract import extract` and `from config.config import config`.
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

# Set placeholder environment variables before any module is imported.
# This prevents config.py from raising "Missing env var" errors during tests.
# All actual external calls (AWS, Snowflake, Slack) are mocked in individual tests.
_TEST_ENV_VARS = {
    'AWS_ACCESS_KEY_ID':     'test_access_key_id',
    'AWS_SECRET_ACCESS_KEY': 'test_secret_access_key',
    'AWS_REGION':            'us-east-1',
    'S3_BUCKET_NAME':        'test-etl-bucket',
    'SNOWFLAKE_ACCOUNT':     'test_account.us-east-1',
    'SNOWFLAKE_USER':        'test_user',
    'SNOWFLAKE_PASSWORD':    'test_password',
    'SNOWFLAKE_DATABASE':    'TEST_DB',
    'SNOWFLAKE_SCHEMA':      'TEST_SCHEMA',
    'SNOWFLAKE_WAREHOUSE':   'TEST_WH',
    'SNOWFLAKE_ROLE':        'SYSADMIN',
    'SNOWFLAKE_STAGE':       'TEST_STAGE',
    'SLACK_WEBHOOK_URL':     'https://hooks.slack.com/services/TEST/WEBHOOK/URL',
}

for _key, _value in _TEST_ENV_VARS.items():
    os.environ.setdefault(_key, _value)
