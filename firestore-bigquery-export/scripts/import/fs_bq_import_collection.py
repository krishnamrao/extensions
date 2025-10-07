#!/usr/bin/env python3
"""
Python equivalent of fs-bq-import-collection TypeScript tool.
Import a Firestore Collection into a BigQuery Changelog Table.

Copyright 2019 Google LLC
Licensed under the Apache License, Version 2.0
"""

import argparse
import json
import os
import re
import sys
import time
from datetime import datetime
from typing import Any, Dict, List, Optional, Union
from urllib.parse import urlparse

try:
    import firebase_admin
    from firebase_admin import credentials, firestore
    from google.cloud import bigquery
    import inquirer
except ImportError as e:
    print(f"Missing required dependency: {e}")
    print("Install with: pip install firebase-admin google-cloud-bigquery inquirer")
    sys.exit(1)


# Constants
BIGQUERY_VALID_CHARACTERS = re.compile(r'^[a-zA-Z0-9_]+$')
FIRESTORE_VALID_CHARACTERS = re.compile(r'^[^/]+(/[^/]+/[^/]+)*$')
GCP_PROJECT_VALID_CHARACTERS = re.compile(r'^[a-z][a-z0-9-]{0,29}$')
PROJECT_ID_MAX_CHARS = 6144
FIRESTORE_COLLECTION_NAME_MAX_CHARS = 6144
BIGQUERY_RESOURCE_NAME_MAX_CHARS = 1024
FIRESTORE_DEFAULT_DATABASE = "(default)"


class CliConfig:
    """Configuration class for the CLI."""

    def __init__(self):
        self.project_id: str = ""
        self.big_query_project_id: str = ""
        self.source_collection_path: str = ""
        self.dataset_id: str = ""
        self.table_id: str = ""
        self.batch_size: int = 300
        self.query_collection_group: bool = False
        self.dataset_location: str = "us"
        self.multi_threaded: bool = False
        self.use_new_snapshot_query_syntax: bool = False
        self.use_emulator: bool = False
        self.raw_change_log_name: str = ""
        self.cursor_position_file: str = ""
        self.failed_batch_output: Optional[str] = None
        self.transform_function_url: Optional[str] = None


def validate_input(value: str, name: str, regex: re.Pattern, size_limit: int) -> Union[bool, str]:
    """Validate input according to specific criteria."""
    if not value or value.strip() == "":
        return f"Please supply a {name}"
    if len(value) >= size_limit:
        return f"{name} must be at most {size_limit} characters long"
    if not regex.match(value):
        return f"The {name} does not match the required format"
    return True


def validate_batch_size(value: str) -> bool:
    """Validate batch size is a positive integer."""
    try:
        return int(value) > 0
    except ValueError:
        return False


def validate_location(value: str) -> bool:
    """Validate BigQuery location."""
    valid_locations = [
        "us-west4", "us-west2", "northamerica-northeast1", "us-east4",
        "us-west1", "us-west3", "southamerica-east1", "us-east1",
        "europe-central2", "europe-north1", "europe-west1", "europe-west3",
        "europe-west2", "europe-west4", "europe-west6", "asia-east2",
        "asia-southeast2", "asia-south1", "asia-northeast2", "asia-northeast3",
        "asia-southeast1", "australia-southeast1", "asia-east1",
        "asia-northeast1", "us", "eu"
    ]
    return value.lower() in valid_locations


def validate_url(value: str) -> Union[bool, str]:
    """Validate URL format."""
    if not value:
        return True
    try:
        urlparse(value)
        return True
    except:
        return "Please enter a valid URL or leave empty"


def get_cursor_position_file(source_collection_path: str, project_id: str,
                           dataset_id: str, raw_change_log_name: str) -> str:
    """Generate cursor position file path."""
    # Simple filename sanitization (equivalent to filenamify)
    formatted_path = re.sub(r'[<>:"/\\|?*]', '_', source_collection_path)
    script_dir = os.path.dirname(os.path.abspath(__file__))
    return os.path.join(script_dir,
                       f"from-{formatted_path}-to-{project_id}_{dataset_id}_{raw_change_log_name}")


def resolve_wildcard_ids(template: str, text: str) -> Dict[str, str]:
    """Resolve wildcard IDs from template and actual path."""
    text_segments = text.split("/")
    template_segments = template.split("/")
    result = {}

    for i, segment in enumerate(template_segments):
        if segment.startswith("{") and segment.endswith("}"):
            key = segment[1:-1]
            if i < len(text_segments):
                result[key] = text_segments[i]

    return result


def prompt_for_config() -> CliConfig:
    """Prompt user for configuration using inquirer."""
    answers = {}

    # Mandatory fields that must be provided
    mandatory_fields = [
        {
            'key': 'project',
            'message': "What is your Firebase project ID?",
            'validate': lambda x: validate_input(x, "project ID", GCP_PROJECT_VALID_CHARACTERS, PROJECT_ID_MAX_CHARS)
        },
        {
            'key': 'big_query_project',
            'message': "What is your BigQuery project ID?",
            'default': os.environ.get('PROJECT_ID', ''),
            'validate': lambda x: validate_input(x, "BigQuery project ID", GCP_PROJECT_VALID_CHARACTERS, PROJECT_ID_MAX_CHARS)
        },
        {
            'key': 'source_collection_path',
            'message': "What is the path of the Cloud Firestore Collection to import from?",
            'validate': lambda x: validate_input(x, "collection path", FIRESTORE_VALID_CHARACTERS, FIRESTORE_COLLECTION_NAME_MAX_CHARS)
        },
        {
            'key': 'dataset',
            'message': "What is the ID of the BigQuery dataset? (Will be created if it doesn't exist)",
            'validate': lambda x: validate_input(x, "dataset", BIGQUERY_VALID_CHARACTERS, BIGQUERY_RESOURCE_NAME_MAX_CHARS)
        },
        {
            'key': 'table',
            'message': "What is the identifying prefix of the BigQuery table? (Will be created if it doesn't exist)",
            'validate': lambda x: validate_input(x, "table", BIGQUERY_VALID_CHARACTERS, BIGQUERY_RESOURCE_NAME_MAX_CHARS)
        },
        {
            'key': 'batch_size',
            'message': "How many documents should be streamed into BigQuery at once?",
            'default': "300",
            'validate': lambda x: validate_batch_size(x) or "Please enter a valid positive number"
        },
        {
            'key': 'dataset_location',
            'message': "Where would you like the BigQuery dataset to be located?",
            'default': "us",
            'validate': lambda x: validate_location(x) or "Please enter a valid BigQuery location"
        }
    ]

    # Prompt for mandatory fields with retry logic
    for field in mandatory_fields:
        while True:
            question = [inquirer.Text(field['key'],
                                    message=field['message'],
                                    default=field.get('default', ''))]
            result = inquirer.prompt(question)

            if result is None:  # User cancelled
                sys.exit(1)

            value = result[field['key']]
            validation_result = field['validate'](value)

            if validation_result is True:
                answers[field['key']] = value
                break
            else:
                print(f"Error: {validation_result}")
                print("Please try again.\n")

    # Optional boolean/confirmation fields
    boolean_questions = [
        inquirer.Confirm('query_collection_group',
                        message="Would you like to import documents via a Collection Group query?",
                        default=False),
        inquirer.Confirm('multi_threaded',
                        message="Would you like to run the import across multiple threads?",
                        default=False),
        inquirer.Confirm('use_new_snapshot_query_syntax',
                        message="Would you like to use the new optimized snapshot query script?",
                        default=False),
        inquirer.Confirm('use_emulator',
                        message="Would you like to use a local firestore emulator?",
                        default=False)
    ]

    boolean_answers = inquirer.prompt(boolean_questions)
    if boolean_answers is None:  # User cancelled
        sys.exit(1)
    answers.update(boolean_answers)

    # Optional text fields (can be empty)
    optional_questions = [
        inquirer.Text('transform_function_url',
                     message="What's the URL of your transform function? (Optional)",
                     default=""),
        inquirer.Text('failed_batch_output',
                     message="Where would you like to output the failed imports? (Leave blank to skip)",
                     default="")
    ]

    # Validate optional URL field
    while True:
        url_result = inquirer.prompt([optional_questions[0]])
        if url_result is None:  # User cancelled
            sys.exit(1)

        url_value = url_result['transform_function_url']
        if not url_value or validate_url(url_value) is True:
            answers['transform_function_url'] = url_value
            break
        else:
            print("Error: Please enter a valid URL or leave empty")
            print("Please try again.\n")

    # Failed batch output doesn't need validation
    failed_batch_result = inquirer.prompt([optional_questions[1]])
    if failed_batch_result is None:  # User cancelled
        sys.exit(1)
    answers.update(failed_batch_result)

    config = CliConfig()
    config.project_id = answers['project']
    config.big_query_project_id = answers['big_query_project']
    config.source_collection_path = answers['source_collection_path']
    config.dataset_id = answers['dataset']
    config.table_id = answers['table']
    config.batch_size = int(answers['batch_size'])
    config.query_collection_group = answers['query_collection_group']
    config.dataset_location = answers['dataset_location']
    config.multi_threaded = answers['multi_threaded']
    config.use_new_snapshot_query_syntax = answers['use_new_snapshot_query_syntax']
    config.use_emulator = answers['use_emulator']
    config.transform_function_url = answers['transform_function_url'] if answers['transform_function_url'] else None
    config.failed_batch_output = answers['failed_batch_output'] if answers['failed_batch_output'] else None

    config.raw_change_log_name = f"{config.table_id}_raw_changelog"
    config.cursor_position_file = get_cursor_position_file(
        config.source_collection_path,
        config.project_id,
        config.dataset_id,
        config.raw_change_log_name
    )

    return config


def parse_non_interactive_config(args) -> CliConfig:
    """Parse configuration from command line arguments."""
    errors = []

    if not args.project:
        errors.append("Project is not specified.")
    if not args.big_query_project:
        args.big_query_project = args.project
    if not args.source_collection_path:
        errors.append("SourceCollectionPath is not specified.")
    if not args.dataset:
        errors.append("Dataset ID is not specified.")
    if not args.table_name_prefix:
        errors.append("TableNamePrefix is not specified.")
    if args.query_collection_group is None:
        errors.append("QueryCollectionGroup is not specified.")
    if not args.batch_size:
        errors.append("BatchSize is not specified.")
    if not args.dataset_location:
        errors.append("DatasetLocation is not specified.")

    if args.transform_function_url:
        if validate_url(args.transform_function_url) != True:
            errors.append("Transform function URL is invalid")

    if not validate_batch_size(str(args.batch_size)):
        errors.append("Invalid batch size.")

    if errors:
        for error in errors:
            print(f"[ERROR] {error}")
        sys.exit(1)

    config = CliConfig()
    config.project_id = args.project
    config.big_query_project_id = args.big_query_project
    config.source_collection_path = args.source_collection_path
    config.dataset_id = args.dataset
    config.table_id = args.table_name_prefix
    config.batch_size = args.batch_size
    config.query_collection_group = args.query_collection_group
    config.dataset_location = args.dataset_location
    config.multi_threaded = args.multi_threaded
    config.use_new_snapshot_query_syntax = args.use_new_snapshot_query_syntax
    config.use_emulator = args.use_emulator
    config.transform_function_url = args.transform_function_url
    config.failed_batch_output = args.failed_batch_output

    config.raw_change_log_name = f"{config.table_id}_raw_changelog"
    config.cursor_position_file = get_cursor_position_file(
        config.source_collection_path,
        config.project_id,
        config.dataset_id,
        config.raw_change_log_name
    )

    return config


def initialize_failed_batch_output(failed_batch_output_path: Optional[str]):
    """Initialize or reset the failed batch output file."""
    if not failed_batch_output_path:
        return

    if os.path.exists(failed_batch_output_path):
        try:
            os.unlink(failed_batch_output_path)
            print(f"{failed_batch_output_path} was deleted successfully.")
        except Exception as err:
            raise Exception(f"Error deleting {failed_batch_output_path}: {err}")

    # Create a new empty file
    with open(failed_batch_output_path, 'w', encoding='utf-8') as f:
        f.write("")


def record_failed_batch(failed_batch_output_path: Optional[str], docs: List[Any]):
    """Record a failed batch of documents to the output file."""
    if not failed_batch_output_path:
        return

    try:
        with open(failed_batch_output_path, 'a', encoding='utf-8') as f:
            for doc in docs:
                f.write(f"{doc.reference.path}\n")
    except Exception as error:
        print(f"Error writing to failed batch file: {error}")


def get_rows_from_docs(docs: List[Any], config: CliConfig) -> List[Dict[str, Any]]:
    """Convert Firestore documents to BigQuery rows."""
    rows = []
    template_segments = config.source_collection_path.split("/")

    if config.query_collection_group and len(template_segments) > 1:
        for doc in docs:
            path_params = {}
            path = doc.reference.path
            path_segments = path.split("/")
            is_same_length = len(path_segments) == len(template_segments) + 1

            if is_same_length:
                is_match = True
                for i in range(len(template_segments)):
                    if template_segments[i].startswith("{") and template_segments[i].endswith("}"):
                        key = template_segments[i][1:-1]
                        value = path_segments[i]
                        path_params[key] = value
                    elif template_segments[i] != path_segments[i]:
                        is_match = False
                        break

                if is_match:
                    rows.append({
                        "timestamp": datetime.now().isoformat(),
                        "operation": "IMPORT",
                        "document_name": f"projects/{config.project_id}/databases/{FIRESTORE_DEFAULT_DATABASE}/documents/{path}",
                        "document_id": doc.id,
                        "path_params": json.dumps(path_params) if path_params else None,
                        "event_id": "",
                        "data": json.dumps(doc.to_dict())
                    })
    else:
        for doc in docs:
            path_params = resolve_wildcard_ids(config.source_collection_path, doc.reference.path)
            rows.append({
                "timestamp": datetime.now().isoformat(),
                "operation": "IMPORT",
                "document_name": f"projects/{config.project_id}/databases/{FIRESTORE_DEFAULT_DATABASE}/documents/{doc.reference.path}",
                "document_id": doc.id,
                "path_params": json.dumps(path_params) if path_params else None,
                "event_id": "",
                "data": json.dumps(doc.to_dict())
            })

    return rows


def verify_collection_exists(config: CliConfig, db):
    """Verify that the collection exists and has documents."""
    try:
        if config.query_collection_group:
            source_collection_path_parts = config.source_collection_path.split("/")
            collection_name = source_collection_path_parts[-1]
            snapshot = db.collection_group(collection_name).limit(1).get()
            if len(snapshot) == 0:
                raise Exception(f"No documents found in collection group: {collection_name}")
        else:
            snapshot = db.collection(config.source_collection_path).limit(1).get()
            if len(snapshot) == 0:
                raise Exception(f"Collection does not exist or is empty: {config.source_collection_path}")
    except Exception as error:
        raise Exception(f"Failed to access collection: {error}")


def get_query(config: CliConfig, db, cursor=None):
    """Create a Firestore query based on configuration."""
    if config.query_collection_group:
        source_collection_path_parts = config.source_collection_path.split("/")
        collection_name = source_collection_path_parts[-1]
        collection_ref = db.collection_group(collection_name)
    else:
        collection_ref = db.collection(config.source_collection_path)

    query = collection_ref.limit(config.batch_size)
    if cursor:
        query = query.start_after(cursor)

    return query


def initialize_data_sink(config: CliConfig):
    """Initialize BigQuery dataset and table if needed."""
    client = bigquery.Client(project=config.big_query_project_id)

    # Create dataset if it doesn't exist
    dataset_id = f"{config.big_query_project_id}.{config.dataset_id}"
    try:
        client.get_dataset(dataset_id)
        print(f"Dataset {dataset_id} already exists.")
    except:
        dataset = bigquery.Dataset(dataset_id)
        dataset.location = config.dataset_location
        dataset = client.create_dataset(dataset, timeout=30)
        print(f"Created dataset {dataset_id}")
        time.sleep(5)  # Wait for initialization

    # Create table if it doesn't exist
    table_id = f"{dataset_id}.{config.raw_change_log_name}"
    try:
        client.get_table(table_id)
        print(f"Table {table_id} already exists.")
    except:
        schema = [
            bigquery.SchemaField("timestamp", "TIMESTAMP"),
            bigquery.SchemaField("operation", "STRING"),
            bigquery.SchemaField("document_name", "STRING"),
            bigquery.SchemaField("document_id", "STRING"),
            bigquery.SchemaField("path_params", "STRING"),
            bigquery.SchemaField("event_id", "STRING"),
            bigquery.SchemaField("data", "STRING"),
        ]
        table = bigquery.Table(table_id, schema=schema)
        table = client.create_table(table)
        print(f"Created table {table_id}")


def run_single_thread(config: CliConfig) -> int:
    """Run single-threaded import process."""
    total_rows_imported = 0

    # Initialize Firebase
    if not firebase_admin._apps:
        firebase_admin.initialize_app(credentials.ApplicationDefault(), {
            'projectId': config.project_id,
            'databaseURL': f'https://{config.project_id}.firebaseio.com'
        })

    db = firestore.client()

    # Verify collection exists
    verify_collection_exists(config, db)

    # Initialize failed batch output
    initialize_failed_batch_output(config.failed_batch_output)

    # Initialize BigQuery components
    initialize_data_sink(config)
    client = bigquery.Client(project=config.big_query_project_id)
    table_id = f"{config.big_query_project_id}.{config.dataset_id}.{config.raw_change_log_name}"

    cursor = None

    # Check for existing cursor
    if os.path.exists(config.cursor_position_file):
        with open(config.cursor_position_file, 'r') as f:
            cursor_document_id = f.read().strip()
            cursor = db.document(cursor_document_id).get()
            print(f"Resuming import from cursor: {cursor_document_id}")

    while True:
        if cursor:
            with open(config.cursor_position_file, 'w') as f:
                f.write(cursor.reference.path)

        query = get_query(config, db, cursor)
        docs = query.get()

        if len(docs) == 0:
            break

        cursor = docs[-1]
        rows = get_rows_from_docs(docs, config)

        try:
            # Insert rows into BigQuery
            table = client.get_table(table_id)
            errors = client.insert_rows_json(table, rows)

            if errors:
                print(f"Error processing batch: {errors}")
                print(f"Failed batch: {[d.reference.path for d in docs]}")
                record_failed_batch(config.failed_batch_output, docs)
            else:
                total_rows_imported += len(rows)
                print(f"Imported {len(rows)} documents. Total: {total_rows_imported}")

        except Exception as error:
            print(f"Error processing batch: {error}")
            print(f"Failed batch: {[d.reference.path for d in docs]}")
            record_failed_batch(config.failed_batch_output, docs)

    # Clean up cursor file
    try:
        if os.path.exists(config.cursor_position_file):
            os.unlink(config.cursor_position_file)
    except Exception as e:
        print(f"Warning: Could not delete cursor file {config.cursor_position_file}: {e}")

    return total_rows_imported


def main():
    """Main entry point."""
    parser = argparse.ArgumentParser(
        prog="fs-bq-import-collection",
        description="Import a Firestore Collection into a BigQuery Changelog Table",
        formatter_class=argparse.RawDescriptionHelpFormatter
    )

    parser.add_argument("--version", action="version", version="0.1.26")
    parser.add_argument("--non-interactive",
                       action="store_true",
                       help="Parse all input from command line flags instead of prompting")
    parser.add_argument("-P", "--project",
                       help="Firebase Project ID for project containing the Cloud Firestore database")
    parser.add_argument("-B", "--big-query-project",
                       help="Google Cloud Project ID for BigQuery")
    parser.add_argument("-q", "--query-collection-group",
                       type=lambda x: x.lower() == 'true',
                       help="Use 'true' for a collection group query, otherwise a collection query is performed")
    parser.add_argument("-s", "--source-collection-path",
                       help="The path of the Cloud Firestore Collection to import from")
    parser.add_argument("-d", "--dataset",
                       help="The ID of the BigQuery dataset to import to")
    parser.add_argument("-t", "--table-name-prefix",
                       help="The identifying prefix of the BigQuery table to import to")
    parser.add_argument("-b", "--batch-size",
                       type=int,
                       default=300,
                       help="Number of documents to stream into BigQuery at once")
    parser.add_argument("-l", "--dataset-location",
                       default="us",
                       help="Location of the BigQuery dataset")
    parser.add_argument("-m", "--multi-threaded",
                       type=lambda x: x.lower() == 'true',
                       default=False,
                       help="Whether to run standard or multi-thread import version")
    parser.add_argument("-u", "--use-new-snapshot-query-syntax",
                       type=lambda x: x.lower() == 'true',
                       default=False,
                       help="Whether to use updated latest snapshot query")
    parser.add_argument("-f", "--transform-function-url",
                       help="URL of function to transform data before export")
    parser.add_argument("-e", "--use-emulator",
                       type=lambda x: x.lower() == 'true',
                       default=False,
                       help="Whether to use the firestore emulator")
    parser.add_argument("--failed-batch-output",
                       help="Path to the JSON file where failed batches will be recorded")

    args = parser.parse_args()

    try:
        if args.non_interactive:
            config = parse_non_interactive_config(args)
        else:
            config = prompt_for_config()

        # Set up emulator if requested
        if config.use_emulator:
            print("Using emulator")
            os.environ["FIRESTORE_EMULATOR_HOST"] = "127.0.0.1:8080"

        # Set project environment variables
        os.environ["PROJECT_ID"] = config.project_id
        os.environ["GOOGLE_CLOUD_PROJECT"] = config.project_id
        os.environ["GCLOUD_PROJECT"] = config.project_id

        print("Importing data...")

        if config.multi_threaded and config.query_collection_group:
            print("Multi-threaded collection group import not yet implemented in Python version")
            return 1
        elif config.multi_threaded:
            print("Warning: Multi-threaded mode only works with collection group queries")

        total_rows = run_single_thread(config)
        print(f"Finished importing {total_rows} rows")
        return 0

    except KeyboardInterrupt:
        print("\nImport cancelled by user")
        return 1
    except Exception as error:
        print(f"Error during import: {error}")
        return 1


if __name__ == "__main__":
    sys.exit(main())