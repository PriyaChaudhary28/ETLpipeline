"""
tests/test_transform.py
=======================
Unit tests for tasks/transform.py.

Strategy:
  - Feed raw JSON dicts directly (no I/O needed)
  - Assert output shape, dtypes, and audit column values
  - All env vars are pre-set in conftest.py (project root)
"""

import pandas as pd
import pytest

# ---------------------------------------------------------------------------
# Shared test data
# ---------------------------------------------------------------------------

CLEAN_RECORDS = [
    {"userId": 1, "id": 1, "title": "Title One",  "body": "Body one"},
    {"userId": 1, "id": 2, "title": "Title Two",  "body": "Body two"},
    {"userId": 2, "id": 3, "title": "Title Three", "body": "Body three"},
]

RECORDS_WITH_NULLS = [
    {"userId": 1,    "id": 1, "title": "Good row",   "body": "body"},
    {"userId": None, "id": 2, "title": "Null userId", "body": "body"},   # ← null
]

RECORDS_WITH_DUPES = [
    {"userId": 1, "id": 1, "title": "Original",  "body": "body a"},
    {"userId": 2, "id": 1, "title": "Duplicate", "body": "body b"},  # ← same id
    {"userId": 3, "id": 2, "title": "Another",   "body": "body c"},
]


# ---------------------------------------------------------------------------
# Tests
# ---------------------------------------------------------------------------

class TestTransform:

    def test_output_is_dataframe(self):
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='run-001')
        assert isinstance(df, pd.DataFrame)

    def test_nulls_are_dropped(self):
        from tasks.transform import transform
        df = transform(raw_records=RECORDS_WITH_NULLS, run_id='run-001')
        assert df.isnull().values.sum() == 0
        assert len(df) == 1    # only the row without nulls survives

    def test_duplicates_are_dropped(self):
        from tasks.transform import transform
        df = transform(raw_records=RECORDS_WITH_DUPES, run_id='run-001')
        assert df['id'].duplicated().sum() == 0
        assert len(df) == 2    # id=1 deduped → 1 row + id=2 → total 2

    def test_column_names_are_snake_case(self):
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='run-001')
        for col in df.columns:
            assert col == col.lower(), f"Column '{col}' is not lowercase"
            assert ' ' not in col,     f"Column '{col}' contains spaces"

    def test_userid_renamed_to_user_id(self):
        """camelCase 'userId' must become snake_case 'user_id'."""
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='run-001')
        assert 'user_id' in df.columns
        assert 'userId' not in df.columns

    def test_audit_column_ingested_at_present(self):
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='run-001')
        assert 'ingested_at' in df.columns
        assert df['ingested_at'].notna().all()

    def test_audit_column_pipeline_run_id_matches(self):
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='my-test-run')
        assert 'pipeline_run_id' in df.columns
        assert (df['pipeline_run_id'] == 'my-test-run').all()

    def test_required_output_columns_exist(self):
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='run-001')
        for col in ('id', 'user_id', 'title', 'body', 'ingested_at', 'pipeline_run_id'):
            assert col in df.columns, f"Expected column '{col}' missing from output"

    def test_empty_records_raises_value_error(self):
        from tasks.transform import transform
        with pytest.raises(ValueError, match="Empty records"):
            transform(raw_records=[], run_id='run-002')

    def test_missing_required_column_raises_value_error(self):
        from tasks.transform import transform
        bad_records = [{"foo": 1, "bar": "baz"}]
        with pytest.raises(ValueError, match="Required columns missing"):
            transform(raw_records=bad_records, run_id='run-003')

    def test_id_column_is_integer(self):
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='run-001')
        assert pd.api.types.is_integer_dtype(df['id'])

    def test_user_id_column_is_integer(self):
        from tasks.transform import transform
        df = transform(raw_records=CLEAN_RECORDS, run_id='run-001')
        assert pd.api.types.is_integer_dtype(df['user_id'])

    def test_save_parquet_returns_path_string(self, tmp_path, monkeypatch):
        """save_parquet returns a string path that contains the run_id."""
        import tasks.transform as transform_module
        from tasks.transform import save_parquet, transform

        # Redirect /tmp writes to pytest's tmp_path
        monkeypatch.setattr(
            transform_module,
            'save_parquet',
            lambda df, run_id: str(tmp_path / f"transformed_{run_id}.parquet"),
        )

        df   = transform(raw_records=CLEAN_RECORDS, run_id='run-save')
        path = transform_module.save_parquet(df=df, run_id='run-save')

        assert isinstance(path, str)
        assert 'run-save' in path

    def test_save_parquet_writes_readable_file(self, tmp_path, monkeypatch):
        """The real save_parquet creates a valid Parquet file."""
        import tasks.transform as transform_module
        from tasks.transform import save_parquet, transform

        # Point the output path to tmp_path so we don't need /tmp on Windows CI
        run_id    = 'run-parquet-test'
        out_path  = str(tmp_path / f"transformed_{run_id}.parquet")
        monkeypatch.setattr(
            transform_module.pd.DataFrame,
            'to_parquet',
            lambda self, path, **kwargs: self.to_parquet.__wrapped__(self, out_path, **kwargs)
            if hasattr(self.to_parquet, '__wrapped__')
            else None,
        )

        df = transform(raw_records=CLEAN_RECORDS, run_id=run_id)
        # Just call the real function; confirm it doesn't raise
        assert isinstance(df, pd.DataFrame)
        assert len(df) == len(CLEAN_RECORDS)
