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
"""This module contains the BigFrames operator."""

from __future__ import annotations

import inspect
import textwrap
from collections.abc import Callable, Sequence
from typing import TYPE_CHECKING, Any

from airflow.providers.google.cloud.hooks.bigquery import BigQueryHook
from airflow.providers.google.common.hooks.base_google import PROVIDE_PROJECT_ID
from airflow.providers.standard.operators.python import PythonVirtualenvOperator

if TYPE_CHECKING:
    from airflow.utils.context import Context


class BigFramesVirtualenvOperator(PythonVirtualenvOperator):
    """
    Run a BigFrames function in a virtualenv that is created and destroyed automatically.

    The function (has certain caveats) must be defined using def, and not be
    part of a class. All imports must happen inside the function
    and no variables outside the scope may be referenced.

    :param gcp_conn_id: The connection ID to use when fetching Google Cloud credentials.
    :param project_id: The Project ID to use for BigQuery.
    :param location: The location to use for BigQuery.
    :param impersonation_chain: Optional service account to impersonate using short-term
        credentials, or chained list of accounts required to get the access_token
        of the last account in the list, which will be impersonated in the request.
    """

    template_fields: Sequence[str] = tuple(
        set(PythonVirtualenvOperator.template_fields)
        | {"gcp_conn_id", "project_id", "location", "impersonation_chain"}
    )

    def __init__(
        self,
        *,
        gcp_conn_id: str = "google_cloud_default",
        project_id: str = PROVIDE_PROJECT_ID,
        location: str | None = None,
        impersonation_chain: str | Sequence[str] | None = None,
        python_callable: Callable,
        requirements: None | list[str] = None,
        **kwargs,
    ):
        if not requirements:
            requirements = []

        # Add bigframes and google-cloud-bigquery if not present
        # robust check not implemented, just appending if not explicitly excluded logic (which is complex)
        # simplistic approach: assume if user wants valid bigframes env they might provide them or we add them.
        # To be safe against duplicates, we can check basic string presence but versions might differ.
        # For now, let's append them. pip handles duplicates (last wins usually or conflict).
        # We'll prepend to allow user to override? No, append overrides I think.
        # Safest is to add if not identifiable.

        req_set = {r.split("==")[0].split(">")[0].split("<")[0].strip() for r in requirements}
        if "bigframes" not in req_set:
            requirements.append("bigframes")
        if "google-cloud-bigquery" not in req_set:
            requirements.append("google-cloud-bigquery")

        super().__init__(
            python_callable=python_callable,
            requirements=requirements,
            **kwargs,
        )
        self.gcp_conn_id = gcp_conn_id
        self.project_id = project_id
        self.location = location
        self.impersonation_chain = impersonation_chain

    def execute(self, context: Context) -> Any:
        import json

        # Resolve project_id and location via Hook
        hook = BigQueryHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.impersonation_chain,
            location=self.location,
        )
        project_id = self.project_id or hook.project_id
        location = self.location or hook.location

        # We will use string_args to pass configuration
        # Index 0: Config JSON (project_id, location, etc.)
        # Index 1: Credentials Pickle (base64 encoded) if needed

        # Prepare Credentials
        # usage of provide_gcp_credential_file_as_context might effectively set GOOGLE_APPLICATION_CREDENTIALS
        # But that file is local to the worker. valid for venv if we mount/allow access.
        # Virtualenv operator runs on same machine, so filesystem paths are valid.

        self.string_args = self.string_args or []
        # We prepend to string_args to ensure our args are at known indices?
        # Actually, let's use a clearer contract.
        # string_args is a list[str].

        # We can also inject via a separate mechanism or append to string_args.
        # But we need to distinguish our args from user string_args.
        # PythonVirtualenvOperator wrapper puts string_args in `virtualenv_string_args` global.

        # Let's put our config in the FIRST element of string_args as a special prefixed string or JSON.
        # Or better: We assume we own string_args for this operator, or we append.
        # If we append, we change user index. configuration is cleaner if passed via other means?
        # Environment variables are easiest for project/location if bigframes supports them.
        # BigFrames supports GOOGLE_CLOUD_PROJECT, BIGQUERY_LOCATION?
        # Checked docs: BIGQUERY_PROJECT, BIGQUERY_LOCATION might work or not.
        # But authentication is key.

        # If we use `provide_gcp_credential_file_as_context`, it sets GOOGLE_APPLICATION_CREDENTIALS.
        # We can inherit environment variables.

        # Strategy:
        # 1. Use Hook to get credentials path or credentials object.
        # 2. If path, ensure it's exported in env vars passed to venv.
        # 3. If object (impersonation), pickle it and pass via string_args (or temp file).

        # Since PythonVirtualenvOperator creates a subprocess, we can just pass env vars if we have a file.
        # If we have an object (InMemory), we MUST pickle it.

        # Check if we have a key path
        key_path = hook._get_field("key_path", None)
        keyfile_dict = hook._get_field("keyfile_dict", None)

        creds_payload = ""

        if not self.impersonation_chain and (key_path or keyfile_dict or hook._get_field("key_secret_name")):
            # We can likely use the context manager to create a file and pass that path via env var
            # But the context manager scope ends when execute returns (or inside).
            # PythonVirtualenvOperator.execute runs the subprocess.
            # So we can wrap the super().execute call in the context manager!
            pass
        elif self.impersonation_chain:
            # Need to get credentials and pickle
            # Warning: Pickling credentials involves some risks and compatibility issues with different python versions,
            # but usually google.auth credentials are simpler.
            # However, `google.oauth2.credentials.Credentials` (User) or `service_account.Credentials` are pickleable.
            # `impersonated_credentials` might be too.
            creds = hook.get_credentials()
            import base64
            import pickle

            # We use base64 to be safe in string_args
            creds_payload = base64.b64encode(pickle.dumps(creds)).decode("utf-8")
        else:
            # ADC or default.
            # If ADC, it usually works if environment is set up.
            pass

        # We will inject a JSON string at the BEGINNING of string_args
        # Structure: {"bf_config": {...}, "bf_creds": "..."}

        bf_data = {
            "project_id": project_id,
            "location": location,
            "creds_payload": creds_payload,
        }

        # Helper to prepend
        self.string_args = [json.dumps(bf_data)] + list(self.string_args)

        # We need to ensure we run inside the auth context if applicable
        # But wait, if we pickle credentials, we don't need the context for those.
        # If we DON'T pickle (file based), we need the context.

        if not creds_payload:
            # Try using the hook's context manager
            # This handles key_path, keyfile_dict, and keyvault secrets by creating a temp file and setting env var.
            with hook.provide_gcp_credential_file_as_context():
                # We need to PROPAGATE the GOOGLE_APPLICATION_CREDENTIALS env var to the venv
                # self.env_vars is passed to venv.
                # inherited_env=True (default) should handle it, BUT PythonVirtualenvOperator
                # explicitly handles `env_vars` and `inherit_env`.
                # If inherit_env is True, os.environ is passed.
                # provide_gcp_credential_file_as_context modifies os.environ.
                # So simply calling super().execute() inside the "with" block should work!
                return super().execute(context)
        else:
            return super().execute(context)

    def get_python_source(self):
        """Wrap the user's python_callable with BigFrames setup code."""
        # Function: user_func
        # Source:
        # def user_func(...):
        #    ...

        # We want:
        # def user_func_original(...):
        #    ...
        #
        # def user_func(...):
        #    setup()
        #    try:
        #       return user_func_original(...)
        #    finally:
        #       teardown()

        # We rename the original function in the source string.

        src = textwrap.dedent(inspect.getsource(self.python_callable))

        # We need to change the function definition line to rename it.

        # Setup/Teardown logic source
        wrapper_code = """
import bigframes.pandas as bpd
import base64
import pickle
import json
import os
import sys

def {func_name}(*args, **kwargs):
    # Parse our injected config from string_args
    # It is at index 0
    # The user string_args are shifted by 1

    global virtualenv_string_args
    bf_config_str = virtualenv_string_args.pop(0)
    bf_config = json.loads(bf_config_str)

    project_id = bf_config.get("project_id")
    location = bf_config.get("location")
    creds_payload = bf_config.get("creds_payload")

    # Configure BigFrames
    if project_id:
        bpd.options.bigquery.project = project_id
    if location:
        bpd.options.bigquery.location = location

    if creds_payload:
        try:
            creds = pickle.loads(base64.b64decode(creds_payload))
            bpd.options.bigquery.credentials = creds
        except Exception as e:
            print(f"Failed to load pickled credentials: {{e}}", file=sys.stderr)
            # Fallback to default might happen or it will fail later

    # Execute original function
    try:
        return {func_name}_original(*args, **kwargs)
    finally:
        bpd.close_session()
"""
        func_name = self.python_callable.__name__

        # Rename original function
        # We assume the first "def name" is the definition
        # We can use AST to modify the name securely
        import ast

        try:
            tree = ast.parse(src)
            if not tree.body or not isinstance(tree.body[0], ast.FunctionDef):
                # Fallback if weird structure
                return src

            # modify name
            tree.body[0].name = f"{func_name}_original"
            import ast

            # in python 3.9+ ast.unparse exists
            if hasattr(ast, "unparse"):
                modified_src = ast.unparse(tree)
            else:
                # Fallback for older python (unlikely in this env but good to be safe)
                # We'll just replace string prefix
                modified_src = src.replace(f"def {func_name}(", f"def {func_name}_original(", 1)
        except Exception:
            modified_src = src.replace(f"def {func_name}(", f"def {func_name}_original(", 1)

        filled_wrapper = wrapper_code.format(func_name=func_name)

        return f"{modified_src}\\n{filled_wrapper}"
