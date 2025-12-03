#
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
"""
Example DAG using BigFramesVirtualenvOperator and @task.bigframes.
"""

from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.providers.google.cloud.decorators.bigframes import bigframes_task

ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID", "default")
DAG_ID = "example_bigframes"

with DAG(
    DAG_ID,
    schedule="@once",
    start_date=datetime(2021, 1, 1),
    catchup=False,
    tags=["example", "bigframes"],
) as dag:

    @bigframes_task(
        task_id="bigframes_task",
        requirements=["bigframes"],
        # In a real system test, we would set project_id and location via connection or args
        # For now, we rely on implicit or default connection (google_cloud_default)
        # If running locally without credentials, this might fail at runtime if it tries to auth
    )
    def my_bigframes_func():
        import bigframes.pandas as bpd

        # Determine if we are authenticated
        # Just printing some info to prove we ran
        print(f"BigFrames version: {bpd.__version__}")
        print(f"Project: {bpd.options.bigquery.project}")
        print(f"Location: {bpd.options.bigquery.location}")

        # We can try to create a DataFrame from local data to test purely local logic if possible,
        # but bigframes usually requires a session which requires authentication.
        # We'll just return a string.
        return "Hello from BigFrames!"

    run_task = my_bigframes_func()

    # We can also add a PythonVirtualenvOperator comparison or downstream task if needed.

    from airflow.operators.python import PythonOperator

    def print_result(res):
        print(f"Result: {res}")

    print_task = PythonOperator(
        task_id="print_result",
        python_callable=print_result,
        op_args=[run_task],
    )

    # This is just for system testing structure

    # ...

    run_task >> print_task

if __name__ == "__main__":
    dag.cli()


from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: tests/system/README.md#run_via_pytest)
test_run = get_test_run(dag)
