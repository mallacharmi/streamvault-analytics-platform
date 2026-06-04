"""
data_quality/run_validation.py
Great Expectations validation runner for the StreamVault platform.
Uses the programmatic API to validate PostgreSQL tables against expectation suites.
"""

import json
import os
from pathlib import Path
from typing import Any, Dict, List

import great_expectations as gx
from great_expectations.core.batch import RuntimeBatchRequest
from great_expectations.data_context import BaseDataContext
from great_expectations.data_context.types.base import (
    DataContextConfig,
    DatasourceConfig,
    FilesystemStoreBackendDefaults,
)

POSTGRES_HOST = os.getenv("POSTGRES_HOST", "postgres")
POSTGRES_PORT = os.getenv("POSTGRES_PORT", "5432")
POSTGRES_DB = os.getenv("POSTGRES_DB", "streamvault_db")
POSTGRES_USER = os.getenv("POSTGRES_USER", "sv_user")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD", "sv_pass")

EXPECTATIONS_DIR = Path(__file__).parent / "expectations"

CONNECTION_STRING = (
    f"postgresql+psycopg2://{POSTGRES_USER}:{POSTGRES_PASSWORD}"
    f"@{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)


def _build_context() -> BaseDataContext:
    """Builds and returns a Great Expectations context configured for PostgreSQL."""
    context_config = DataContextConfig(
        store_backend_defaults=FilesystemStoreBackendDefaults(
            root_directory=str(Path(__file__).parent / "gx_store")
        ),
        datasources={
            "streamvault_postgres": {
                "class_name": "Datasource",
                "execution_engine": {
                    "class_name": "SqlAlchemyExecutionEngine",
                    "connection_string": CONNECTION_STRING,
                },
                "data_connectors": {
                    "default_runtime_data_connector_name": {
                        "class_name": "RuntimeDataConnector",
                        "batch_identifiers": ["batch_id"],
                    }
                },
            }
        },
    )
    return BaseDataContext(project_config=context_config)


def _load_suite_from_json(suite_name: str, context: BaseDataContext):
    """Loads an expectation suite from the local JSON file into the context."""
    suite_path = EXPECTATIONS_DIR / f"{suite_name}.json"
    if not suite_path.exists():
        raise FileNotFoundError(f"Expectation suite not found: {suite_path}")

    with open(suite_path, "r") as f:
        suite_data = json.load(f)

    # Create or update the suite in the context
    try:
        suite = context.get_expectation_suite(expectation_suite_name=suite_name)
    except Exception:
        suite = context.create_expectation_suite(
            expectation_suite_name=suite_name, overwrite_existing=True
        )

    # Load expectations from JSON
    suite_obj = gx.core.ExpectationSuite(
        expectation_suite_name=suite_name,
        expectations=suite_data.get("expectations", []),
        meta=suite_data.get("meta", {}),
    )
    context.save_expectation_suite(suite_obj)
    return suite_obj


def run_checkpoint(suite_name: str, datasource_name: str, table_name: str) -> dict:
    """
    Runs a Great Expectations validation against the given table.

    Parameters:
        suite_name: name of the expectation suite JSON file (without .json)
        datasource_name: GE datasource name (must be 'streamvault_postgres')
        table_name: fully qualified table name e.g. 'raw.orders'

    Returns a dict with:
        {
          "suite_name": str,
          "table_name": str,
          "success": bool,
          "evaluated_expectations": int,
          "successful_expectations": int,
          "failed_expectations": int,
          "results": list[dict]
        }

    Does NOT raise an exception on validation failure — captures failures in return dict.
    """
    result_dict = {
        "suite_name": suite_name,
        "table_name": table_name,
        "success": False,
        "evaluated_expectations": 0,
        "successful_expectations": 0,
        "failed_expectations": 0,
        "results": [],
    }

    try:
        context = _build_context()
        _load_suite_from_json(suite_name, context)

        # Build a runtime batch request using a SQL query for the full table
        batch_request = RuntimeBatchRequest(
            datasource_name=datasource_name,
            data_connector_name="default_runtime_data_connector_name",
            data_asset_name=table_name,
            runtime_parameters={"query": f"SELECT * FROM {table_name}"},
            batch_identifiers={"batch_id": f"{suite_name}_{table_name}"},
        )

        validator = context.get_validator(
            batch_request=batch_request,
            expectation_suite_name=suite_name,
        )

        # Run all expectations
        validation_result = validator.validate()

        stats = validation_result.statistics
        result_dict["success"] = bool(validation_result.success)
        result_dict["evaluated_expectations"] = stats.get("evaluated_expectations", 0)
        result_dict["successful_expectations"] = stats.get("successful_expectations", 0)
        result_dict["failed_expectations"] = stats.get("unsuccessful_expectations", 0)

        # Build per-expectation results
        exp_results = []
        for er in validation_result.results:
            exp_results.append({
                "expectation_type": er.expectation_config.expectation_type,
                "success": bool(er.success),
                "observed_value": er.result.get("observed_value"),
            })
        result_dict["results"] = exp_results

    except Exception as exc:
        result_dict["success"] = False
        result_dict["results"] = [{"expectation_type": "EXCEPTION", "success": False, "observed_value": str(exc)}]

    return result_dict


if __name__ == "__main__":
    import sys
    suite = sys.argv[1] if len(sys.argv) > 1 else "raw_orders_suite"
    table = sys.argv[2] if len(sys.argv) > 2 else "raw.orders"
    result = run_checkpoint(suite, "streamvault_postgres", table)
    print(json.dumps(result, indent=2, default=str))
