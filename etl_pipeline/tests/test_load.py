"""
tests/test_load.py
==================
Unit tests for utils/s3_utils.py and utils/snowflake_utils.py.

Strategy:
  - boto3.client is mocked — no real AWS calls
  - snowflake.connector.connect is mocked — no real Snowflake calls
  - object_exists is mocked to control the idempotency branch
  - All env vars are pre-set in conftest.py (project root)
"""

from unittest.mock import MagicMock, call, patch

import pytest


# ===========================================================================
# S3 load tests
# ===========================================================================

class TestLoadS3:

    @patch('utils.s3_utils.object_exists', return_value=False)
    @patch('boto3.client')
    def test_upload_file_calls_boto3_upload(self, mock_boto_client, mock_exists):
        """upload_file() delegates to boto3 client.upload_file with correct args."""
        from utils.s3_utils import upload_file

        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3

        result = upload_file(
            local_path='/tmp/test.parquet',
            bucket='my-bucket',
            key='data/2024/01/15/run-001.parquet',
        )

        mock_s3.upload_file.assert_called_once_with(
            '/tmp/test.parquet',
            'my-bucket',
            'data/2024/01/15/run-001.parquet',
        )
        assert result == 's3://my-bucket/data/2024/01/15/run-001.parquet'

    @patch('utils.s3_utils.object_exists', return_value=True)
    @patch('boto3.client')
    def test_upload_file_skips_when_already_exists(self, mock_boto_client, mock_exists):
        """upload_file() is idempotent: skips the upload when the object already exists."""
        from utils.s3_utils import upload_file

        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3

        result = upload_file(
            local_path='/tmp/test.parquet',
            bucket='my-bucket',
            key='data/2024/01/15/run-001.parquet',
        )

        mock_s3.upload_file.assert_not_called()
        assert result == 's3://my-bucket/data/2024/01/15/run-001.parquet'

    @patch('utils.s3_utils.object_exists', return_value=False)
    @patch('boto3.client')
    def test_upload_file_returns_s3_uri(self, mock_boto_client, mock_exists):
        """upload_file() always returns a valid s3:// URI."""
        from utils.s3_utils import upload_file

        mock_boto_client.return_value = MagicMock()

        result = upload_file('/tmp/f.parquet', 'bucket-name', 'path/to/file.parquet')

        assert result.startswith('s3://')
        assert 'bucket-name' in result
        assert 'path/to/file.parquet' in result

    @patch('boto3.client')
    def test_object_exists_returns_true_when_head_succeeds(self, mock_boto_client):
        """object_exists() returns True when HEAD object succeeds (no exception)."""
        from utils.s3_utils import object_exists

        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3
        mock_s3.head_object.return_value = {}   # success

        assert object_exists('my-bucket', 'some/key.parquet') is True

    @patch('boto3.client')
    def test_object_exists_returns_false_on_404(self, mock_boto_client):
        """object_exists() returns False when S3 responds with 404."""
        from botocore.exceptions import ClientError
        from utils.s3_utils import object_exists

        mock_s3 = MagicMock()
        mock_boto_client.return_value = mock_s3
        mock_s3.head_object.side_effect = ClientError(
            {'Error': {'Code': '404', 'Message': 'Not Found'}},
            'HeadObject',
        )

        assert object_exists('my-bucket', 'missing/key.parquet') is False

    @patch('utils.s3_utils.object_exists', return_value=False)
    def test_get_processed_s3_key_format(self, _mock_exists):
        """get_processed_s3_key() returns the expected path pattern."""
        from utils.s3_utils import get_processed_s3_key

        key = get_processed_s3_key('2024-03-15', 'my-run-id')
        assert key == 'data/2024/03/15/my-run-id.parquet'

    def test_get_raw_s3_key_format(self):
        """get_raw_s3_key() returns the expected path pattern."""
        from utils.s3_utils import get_raw_s3_key

        key = get_raw_s3_key('2024-03-15')
        assert key == 'raw/2024/03/15/posts.json'


# ===========================================================================
# Snowflake load tests
# ===========================================================================

class TestLoadSnowflake:

    @patch('snowflake.connector.connect')
    def test_get_connection_called_with_correct_credentials(self, mock_connect):
        """_get_connection() passes all required credential fields to the connector."""
        from utils.snowflake_utils import _get_connection

        mock_connect.return_value = MagicMock()
        _get_connection()

        mock_connect.assert_called_once()
        kwargs = mock_connect.call_args.kwargs
        assert kwargs['account']   == 'test_account.us-east-1'
        assert kwargs['user']      == 'test_user'
        assert kwargs['password']  == 'test_password'
        assert kwargs['database']  == 'TEST_DB'
        assert kwargs['schema']    == 'TEST_SCHEMA'
        assert kwargs['warehouse'] == 'TEST_WH'
        assert kwargs['role']      == 'SYSADMIN'

    @patch('utils.snowflake_utils.snowflake_connection')
    def test_copy_into_executes_copy_sql(self, mock_ctx):
        """copy_into() executes a COPY INTO statement against the correct table."""
        from utils.snowflake_utils import copy_into

        mock_conn   = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.fetchall.return_value = [{'rows_loaded': 42}]

        mock_ctx.return_value.__enter__.return_value = mock_conn
        mock_ctx.return_value.__exit__.return_value  = False
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.cursor.return_value.__exit__.return_value  = False

        rows = copy_into(
            table='POSTS_STAGING',
            stage='ETL_STAGE',
            s3_key='data/2024/01/15/run-001.parquet',
        )

        mock_cursor.execute.assert_called_once()
        sql_executed = mock_cursor.execute.call_args[0][0]
        assert 'COPY INTO' in sql_executed
        assert 'POSTS_STAGING' in sql_executed
        assert '@ETL_STAGE' in sql_executed
        assert rows == 42

    @patch('utils.snowflake_utils.snowflake_connection')
    def test_merge_posts_executes_merge_sql(self, mock_ctx):
        """merge_posts() executes a MERGE statement and returns total rows affected."""
        from utils.snowflake_utils import merge_posts

        mock_conn   = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = {
            'number of rows inserted': 10,
            'number of rows updated':   5,
        }

        mock_ctx.return_value.__enter__.return_value = mock_conn
        mock_ctx.return_value.__exit__.return_value  = False
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.cursor.return_value.__exit__.return_value  = False

        rows = merge_posts(
            staging_table='TEST_DB.TEST_SCHEMA.POSTS_STAGING',
            target_table='TEST_DB.TEST_SCHEMA.POSTS',
        )

        mock_cursor.execute.assert_called_once()
        sql_executed = mock_cursor.execute.call_args[0][0]
        assert 'MERGE INTO' in sql_executed
        assert 'TEST_DB.TEST_SCHEMA.POSTS' in sql_executed
        assert rows == 15   # 10 inserted + 5 updated

    @patch('utils.snowflake_utils.snowflake_connection')
    def test_merge_posts_handles_zero_rows(self, mock_ctx):
        """merge_posts() handles the case where no rows are inserted or updated."""
        from utils.snowflake_utils import merge_posts

        mock_conn   = MagicMock()
        mock_cursor = MagicMock()
        mock_cursor.fetchone.return_value = {}   # empty result

        mock_ctx.return_value.__enter__.return_value = mock_conn
        mock_ctx.return_value.__exit__.return_value  = False
        mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
        mock_conn.cursor.return_value.__exit__.return_value  = False

        rows = merge_posts(
            staging_table='DB.SCHEMA.STAGING',
            target_table='DB.SCHEMA.POSTS',
        )
        assert rows == 0
