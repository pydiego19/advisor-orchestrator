from dagster import RetryPolicy

DEFAULT_RETRY_POLICY = RetryPolicy(max_retries=2, delay=5)
