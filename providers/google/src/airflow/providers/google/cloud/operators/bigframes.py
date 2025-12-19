from __future__ import annotations

from typing import TYPE_CHECKING, Any, Callable, Sequence

from airflow.exceptions import AirflowException
from airflow.providers.common.compat.sdk import DecoratedOperator, task_decorator_factory
from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.common.hooks.base_google import PROVIDE_PROJECT_ID
from airflow.providers.standard.operators.python import PythonOperator

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import TaskDecorator
    from airflow.utils.context import Context


class BigFramesOperator(PythonOperator):
    """
    BigFramesOperator for executing BigQuery DataFrames code.

    :param gcp_conn_id: The connection ID used to connect to Google Cloud.
    :param project_id: Google Cloud Project where the job is running
    :param location: The geographic location of the job.
    :param impersonation_chain: Optional service account to impersonate using short-term
        credentials, or chained list of accounts required to get the access_token
        of the last account in the list, which will be impersonated in the request.
    :param labels: a dictionary containing labels for the table, passed to BigQuery.
    :param encryption_configuration: (Optional) Custom encryption configuration (e.g., Cloud KMS keys).
    """

    template_fields: Sequence[str] = (
        "gcp_conn_id",
        "project_id",
        "location",
        "impersonation_chain",
        "labels",
        *PythonOperator.template_fields,
    )

    def __init__(
        self,
        *,
        python_callable: Callable,
        gcp_conn_id: str = "google_cloud_default",
        project_id: str = PROVIDE_PROJECT_ID,
        location: str | None = None,
        impersonation_chain: str | Sequence[str] | None = None,
        labels: dict | None = None,
        encryption_configuration: dict | None = None,
        **kwargs,
    ) -> None:
        super().__init__(python_callable=python_callable, **kwargs)
        self.gcp_conn_id = gcp_conn_id
        self.project_id = project_id
        self.location = location
        self.impersonation_chain = impersonation_chain
        self.labels = labels
        self.encryption_configuration = encryption_configuration

    def execute(self, context: Context) -> Any:
        try:
            import bigframes
            import bigframes.pandas as bpd
        except ImportError:
            raise AirflowException(
                "The `bigframes` package is not installed. "
                "Please install it with `pip install bigframes`."
            )

        hook = BigQueryHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
            location=self.location,
        )

        credentials = hook.get_credentials()
        project_id = self.project_id
        if project_id is PROVIDE_PROJECT_ID:
            project_id = hook.project_id

        if project_id:
            bpd.options.bigquery.project = project_id

        if self.location or hook.location:
            bpd.options.bigquery.location = self.location or hook.location

        bpd.options.bigquery.credentials = credentials

        # Defaults
        bpd.options.bigquery.ordering_mode = "partial"
        bpd.options.compute.maximum_result_rows = 1000

        try:
            return super().execute(context)
        finally:
            bigframes.close_session()


class _BigFramesDecoratedOperator(DecoratedOperator, BigFramesOperator):
    """
    Wraps a Python callable and captures args/kwargs when called for execution.
    """

    template_fields: Sequence[str] = BigFramesOperator.template_fields
    custom_operator_name: str = "@task.bigframes"

    def __init__(self, *, python_callable, op_args, op_kwargs, **kwargs) -> None:
        kwargs_to_upstream = {
            "python_callable": python_callable,
            "op_args": op_args,
            "op_kwargs": op_kwargs,
        }
        super().__init__(
            kwargs_to_upstream=kwargs_to_upstream,
            python_callable=python_callable,
            op_args=op_args,
            op_kwargs=op_kwargs,
            **kwargs,
        )


def bigframes_task(
    python_callable: Callable | None = None,
    multiple_outputs: bool | None = None,
    **kwargs,
) -> TaskDecorator:
    """
    Wrap a function into an Airflow operator.

    :param python_callable: Function to decorate
    :param multiple_outputs: If set to True, the decorated function's return value will be unrolled to
        multiple XCom values. Dict will unroll to XCom values with its keys as XCom keys. Defaults to False.
    """
    return task_decorator_factory(
        python_callable=python_callable,
        multiple_outputs=multiple_outputs,
        decorated_operator_class=_BigFramesDecoratedOperator,
        **kwargs,
    )
