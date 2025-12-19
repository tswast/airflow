from __future__ import annotations

import sys
from unittest import mock

import pytest
from airflow.exceptions import AirflowException
from airflow.providers.google.cloud.operators.bigframes import BigFramesOperator
from airflow.providers.google.common.hooks.base_google import PROVIDE_PROJECT_ID

MODULE_NAME = "airflow.providers.google.cloud.operators.bigframes"

class TestBigFramesOperator:
    @mock.patch(f"{MODULE_NAME}.BigQueryHook")
    @mock.patch(f"{MODULE_NAME}.PythonOperator.execute")
    def test_execute(self, mock_python_execute, mock_hook_cls):
        mock_bpd = mock.Mock()
        # Ensure we have consistent mocks for sub-attributes
        mock_options = mock.Mock()
        mock_bigquery = mock.Mock()
        mock_compute = mock.Mock()

        mock_bpd.options = mock_options
        mock_options.bigquery = mock_bigquery
        mock_options.compute = mock_compute

        # mock bigframes module
        mock_bigframes = mock.Mock()
        mock_bigframes.pandas = mock_bpd

        with mock.patch.dict("sys.modules", {"bigframes": mock_bigframes, "bigframes.pandas": mock_bpd}):
            mock_hook = mock_hook_cls.return_value
            mock_hook.project_id = "hook-project"
            mock_hook.location = "us"
            mock_hook.get_credentials.return_value = "test-credentials"

            # Case 1: Explicit project_id
            op = BigFramesOperator(
                task_id="test_task",
                python_callable=lambda: print("hello"),
                gcp_conn_id="test-conn",
                project_id="explicit-project",
                location="us-central1",
                impersonation_chain=["sa@example.com"],
            )

            op.execute({})

            mock_hook_cls.assert_called_with(
                gcp_conn_id="test-conn",
                impersonation_chain=["sa@example.com"],
                location="us-central1",
            )

            assert mock_bigquery.project == "explicit-project"
            assert mock_bigquery.location == "us-central1"
            assert mock_bigquery.credentials == "test-credentials"
            assert mock_bigquery.ordering_mode == "partial"
            assert mock_compute.maximum_result_rows == 1000

            mock_python_execute.assert_called()
            mock_bigframes.close_session.assert_called()

            # Case 2: PROVIDE_PROJECT_ID
            mock_bigquery.reset_mock()
            mock_bigframes.reset_mock()

            op2 = BigFramesOperator(
                task_id="test_task_2",
                python_callable=lambda: print("hello"),
                gcp_conn_id="test-conn",
                project_id=PROVIDE_PROJECT_ID,
            )

            op2.execute({})
            assert mock_bigquery.project == "hook-project"
            mock_bigframes.close_session.assert_called()

    @mock.patch(f"{MODULE_NAME}.BigQueryHook")
    @mock.patch(f"{MODULE_NAME}.PythonOperator.execute")
    def test_execute_failure(self, mock_python_execute, mock_hook_cls):
        mock_python_execute.side_effect = Exception("Test exception")

        mock_bpd = mock.Mock()
        mock_bigframes = mock.Mock()
        mock_bigframes.pandas = mock_bpd

        with mock.patch.dict("sys.modules", {"bigframes": mock_bigframes, "bigframes.pandas": mock_bpd}):
            mock_hook = mock_hook_cls.return_value
            mock_hook.project_id = "test-project"
            mock_hook.get_credentials.return_value = "test-credentials"

            op = BigFramesOperator(
                task_id="test_task",
                python_callable=lambda: print("hello"),
            )

            with pytest.raises(Exception, match="Test exception"):
                op.execute({})

            mock_bigframes.close_session.assert_called()

    def test_bigframes_import_error(self):
        # Ensure bigframes is not in sys.modules
        with mock.patch.dict("sys.modules"):
            if "bigframes.pandas" in sys.modules:
                del sys.modules["bigframes.pandas"]
            if "bigframes" in sys.modules:
                del sys.modules["bigframes"]

            op = BigFramesOperator(
                task_id="test_task",
                python_callable=lambda: print("hello"),
            )

            with pytest.raises(AirflowException, match="The `bigframes` package is not installed"):
                 op.execute({})
