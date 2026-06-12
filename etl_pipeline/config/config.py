"""
config/config.py
================
Central configuration module. Reads ALL values lazily from environment variables.
In Docker: values come from credentials.env via docker-compose `env_file`.
Locally:   values come from credentials.env loaded by python-dotenv.

If a required variable is not set, accessing it raises a clear EnvironmentError.
"""

import os

from dotenv import load_dotenv

# Attempt to load credentials.env relative to this file (etl_pipeline/credentials.env).
# override=False means we never clobber values already set in the process environment
# (e.g., Docker env_file or CI secrets).
_env_path = os.path.join(os.path.dirname(__file__), '..', 'credentials.env')
load_dotenv(dotenv_path=_env_path, override=False)


def _require(key: str) -> str:
    """Return the value of a required environment variable.

    Raises:
        EnvironmentError: with a clear message pointing to credentials.env if missing.
    """
    value = os.environ.get(key)
    if not value:
        raise EnvironmentError(
            f"Missing env var: {key} — check credentials.env and fill in the value."
        )
    return value


class _Config:
    """Lazy configuration singleton.

    Every attribute is a property so the environment is queried at access time,
    not at import time. This makes it easy to override values in tests by setting
    os.environ before accessing config properties.
    """

    # ------------------------------------------------------------------ AWS
    @property
    def AWS_ACCESS_KEY_ID(self) -> str:
        return _require('AWS_ACCESS_KEY_ID')

    @property
    def AWS_SECRET_ACCESS_KEY(self) -> str:
        return _require('AWS_SECRET_ACCESS_KEY')

    @property
    def AWS_REGION(self) -> str:
        return _require('AWS_REGION')

    @property
    def S3_BUCKET_NAME(self) -> str:
        return _require('S3_BUCKET_NAME')

    # --------------------------------------------------------------- Snowflake
    @property
    def SNOWFLAKE_ACCOUNT(self) -> str:
        return _require('SNOWFLAKE_ACCOUNT')

    @property
    def SNOWFLAKE_USER(self) -> str:
        return _require('SNOWFLAKE_USER')

    @property
    def SNOWFLAKE_PASSWORD(self) -> str:
        return _require('SNOWFLAKE_PASSWORD')

    @property
    def SNOWFLAKE_DATABASE(self) -> str:
        return _require('SNOWFLAKE_DATABASE')

    @property
    def SNOWFLAKE_SCHEMA(self) -> str:
        return _require('SNOWFLAKE_SCHEMA')

    @property
    def SNOWFLAKE_WAREHOUSE(self) -> str:
        return _require('SNOWFLAKE_WAREHOUSE')

    @property
    def SNOWFLAKE_ROLE(self) -> str:
        return _require('SNOWFLAKE_ROLE')

    @property
    def SNOWFLAKE_STAGE(self) -> str:
        return _require('SNOWFLAKE_STAGE')

    # ------------------------------------------------------------------ Slack
    @property
    def SLACK_WEBHOOK_URL(self) -> str:
        return _require('SLACK_WEBHOOK_URL')

    # ------------------------------------------------------------------ API
    @property
    def API_URL(self) -> str:
        return os.environ.get('API_URL', 'https://jsonplaceholder.typicode.com/posts')

    @property
    def API_TIMEOUT(self) -> int:
        return int(os.environ.get('API_TIMEOUT', '30'))

    @property
    def API_PAGE_SIZE(self) -> int:
        return int(os.environ.get('API_PAGE_SIZE', '100'))


# Module-level singleton — import this everywhere
config = _Config()
