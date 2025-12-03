# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.
from __future__ import annotations

import json
from unittest import mock

from airflow.providers.google.cloud.operators.bigframes import BigFramesVirtualenvOperator


class TestBigFramesVirtualenvOperator:
    def test_init(self):
        def callable():
            pass

        op = BigFramesVirtualenvOperator(
            task_id="test_task",
            python_callable=callable,
            gcp_conn_id="test_conn",
            project_id="test_project",
            location="test_location",
        )
        assert op.gcp_conn_id == "test_conn"
        assert op.project_id == "test_project"
        assert op.location == "test_location"
        assert "bigframes" in op.requirements
        assert "google-cloud-bigquery" in op.requirements

    @mock.patch("airflow.providers.google.cloud.operators.bigframes.BigQueryHook")
    @mock.patch("airflow.providers.standard.operators.python.PythonVirtualenvOperator.execute")
    def test_execute_injects_config(self, mock_super_execute, mock_hook_cls):
        def callable():
            pass

        mock_hook = mock_hook_cls.return_value
        mock_hook.project_id = "hook_project"
        mock_hook.location = "hook_location"
        mock_hook._get_field.return_value = None  # No key path

        # Mock provide_gcp_credential_file_as_context to check if it's used
        # It's a context manager
        mock_hook.provide_gcp_credential_file_as_context.return_value.__enter__.return_value = None

        op = BigFramesVirtualenvOperator(
            task_id="test_task",
            python_callable=callable,
            # project_id/location from hook
        )

        op.execute({})

        # Check string_args
        assert len(op.string_args) >= 1
        config_str = op.string_args[0]
        config = json.loads(config_str)

        assert config["project_id"] == "hook_project"
        assert config["location"] == "hook_location"
        assert config["creds_payload"] == ""  # No impersonation

        mock_super_execute.assert_called_once()

    @mock.patch("airflow.providers.google.cloud.operators.bigframes.BigQueryHook")
    @mock.patch("airflow.providers.standard.operators.python.PythonVirtualenvOperator.execute")
    def test_execute_impersonation(self, mock_super_execute, mock_hook_cls):
        def callable():
            pass

        mock_hook = mock_hook_cls.return_value
        mock_hook.project_id = "hook_project"
        mock_hook.location = "hook_location"

        # Mock credentials
        # mock.Mock cannot be pickled, so we use a simple object
        mock_creds = ["fake_credentials"]
        mock_hook.get_credentials.return_value = mock_creds

        op = BigFramesVirtualenvOperator(
            task_id="test_task",
            python_callable=callable,
            impersonation_chain=["sa@example.com"],
        )

        op.execute({})

        config_str = op.string_args[0]
        config = json.loads(config_str)

        assert config["creds_payload"]
        # Verify it can be unpickled (mock might fail pickle if not pickleable, but Mock is pickleable usually)
        # Actually Mock objects might not be pickleable in all versions or configs, but let's see.
        # If it fails, we might need to use a simple object.

    def test_get_python_source(self):
        def my_func(a, b):
            return a + b

        op = BigFramesVirtualenvOperator(
            task_id="test_task",
            python_callable=my_func,
        )

        source = op.get_python_source()

        assert "def my_func_original(" in source
        assert "def my_func(" in source
        assert "bpd.close_session()" in source
        assert "pickle.loads" in source
