"""
Perform ETL functions for gen3 data portal such as extract (retrieve from graphdb), transform (output
extracted graphdb datga to json), load (Elasticsearch index with json data), or switch aliases
"""
import sys
import json
import logging
import os
import requests

from dotenv import load_dotenv
from spark_utils import get_spark_session
from transform import generate_subject_json
from transform import generate_es_index_mapping
from load import (
    load_es_data,
    load_es_array_config,
    switch_alias,
    MAPPING_FILE,
    ARRAY_CONFIG_ALIAS_SUFFIX,
    ARRAY_CONFIG_DOC_ID_DEFAULT
)


# set up logging
logger: logging.Logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO)
logger.propagate = False
if len(logger.handlers) > 0:
    logger.handlers.clear()
logger.addHandler(logging.StreamHandler(sys.stdout))
formatter = logging.Formatter('%(asctime)s [%(levelname)s] %(message)s')
for handler in logger.handlers:
    handler.setFormatter(formatter)

# Load env variables
load_dotenv('../.env')

# Resolve OpenSearch credentials from AWS Secrets Manager if configured.
# Must happen before get_spark_session() is called so spark_utils.py can
# propagate AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY to YARN executor
# containers via spark.executorEnv.*. The secret must be a JSON object with
# keys "aws_access_key_id" and "aws_secret_access_key" (and optionally
# "aws_session_token"). The EMR_EC2_DefaultRole instance profile must have
# secretsmanager:GetSecretValue permission on the secret ARN.
_es_credentials_secret: str = os.environ.get('ES_CREDENTIALS_SECRET', '')
if _es_credentials_secret:
    import json as _json_sm
    import boto3 as _boto3_sm
    _sm_region: str = os.environ.get('ES_AWS_REGION', 'us-east-1')
    _sm_client = _boto3_sm.client('secretsmanager', region_name=_sm_region)
    _sm_data: dict = _json_sm.loads(
        _sm_client.get_secret_value(SecretId=_es_credentials_secret)['SecretString']
    )
    os.environ['AWS_ACCESS_KEY_ID'] = _sm_data['aws_access_key_id']
    os.environ['AWS_SECRET_ACCESS_KEY'] = _sm_data['aws_secret_access_key']
    if 'aws_session_token' in _sm_data:
        os.environ['AWS_SESSION_TOKEN'] = _sm_data['aws_session_token']
    logger.info('Loaded OpenSearch credentials from Secrets Manager secret "%s"', _es_credentials_secret)

# base url to gen3 data portal
base_url: str = os.environ.get('BASE_URL', 'http://localhost')

# list of projects to be handled
projects: list[str] = json.loads(os.environ.get('PROJECT_LIST', '["pcdc-20220808"]'))

# list of node types to be handled
node_types: list[str] = json.loads(os.environ.get('TYPES', '[]'))

# path to gen3 credentials file
credentials: str = os.environ.get('CREDENTIALS', '../credentials.json')

# path to local file where json data will be imported/exported
local_es_file_path: str = os.environ.get('LOCAL_ES_FILE_PATH', '../files/es_data.json')

# Elasticsearch host (must be reachable from every Spark executor, not just the driver)
es_host: str = os.environ.get('ES_HOST', 'localhost')

# Elasticsearch port
es_port: int = int(os.environ.get('ES_PORT', 9200))

# Elasticsearch scheme: 'http' for local/self-managed, 'https' for AWS OpenSearch
es_scheme: str = os.environ.get('ES_SCHEME', 'http')

# AWS region for SigV4 request signing. Set to e.g. 'us-east-1' when ES_HOST is an AWS
# OpenSearch endpoint. Leave empty to skip signing (self-managed / local Elasticsearch).
es_aws_region: str = os.environ.get('ES_AWS_REGION', '')

# Elasticsearch index name
index_name: str = os.environ.get('INDEX_NAME', 'pcdc_20220808')

# Elasticsearch array config doc id (for guppy)
array_config_doc_id: str = os.environ.get('ARRAY_CONFIG_DOC_ID', ARRAY_CONFIG_DOC_ID_DEFAULT)

# Elasticsearch parameters for bulk/batch api
es_bulk_batch_size: int = int(os.environ.get('ES_BULK_BATCH_SIZE', 1000))
es_bulk_max_tries: int = int(os.environ.get('ES_BULK_MAX_TRIES', 5))
es_bulk_retry_delay: int = int(os.environ.get('ES_BULK_RETRY_DELAY', 60))
es_timeout: int = int(os.environ.get('ES_TIMEOUT', 60))

def _extract_node(item: dict[str, any]) -> dict[str, any]:
    """
    Extract a single (project, node_type) pair. Runs as a Spark task, possibly on a
    remote executor, so it is self-contained: it builds its own Gen3Auth/Gen3Submission
    from the broadcasted refresh token rather than reusing a shared instance, since
    Gen3Auth mutates its in-memory access token on refresh with no locking and is not
    safe to share across concurrent tasks. It also does its own logging setup rather
    than referencing the driver's module-level logger, which may not be picklable/
    available on the executor.
    """
    import logging
    import os
    import time
    from gen3.auth import Gen3Auth
    from gen3.submission import Gen3Submission
    task_logger: logging.Logger = logging.getLogger(__name__)

    # YARN executor containers mount /home/hadoop read-only, so Gen3Auth cannot
    # create its token cache there even when HOME is correctly set to /home/hadoop.
    # Redirect HOME to /tmp, which is always writable inside a YARN container.
    os.environ['HOME'] = '/tmp'

    project: str = item['project']
    program_name: str = item['program_name']
    project_code: str = item['project_code']
    node_type: str = item['node_type']

    auth: Gen3Auth = Gen3Auth(item['base_url'], refresh_token=item['refresh_token'])
    sub: Gen3Submission = Gen3Submission(item['base_url'], auth)

    tries: int = 0
    while tries < max(item['max_tries'], 1):
        tries += 1
        task_logger.info('Extracting %s %s %s...', project, node_type, f'(attempt #{tries}) ' if tries > 1 else '')
        try:
            export_results: any = sub.export_node(
                program_name,
                project_code,
                node_type,
                'json'
            )
            if 'error' in export_results and export_results['error']:
                if export_results['error'] == 'service failure - try again later':
                    response: requests.Response = requests.Response()
                    response.status_code = 502
                    response.reason = export_results['error']
                    response._content = export_results
                    raise requests.exceptions.HTTPError(export_results['error'], response=response)
                raise RuntimeError(export_results['error'])
            if 'data' not in export_results:
                # Gen3 returns {'message': 'dictionary does not have node with type X'}
                # when the node type doesn't exist in this project's schema.
                # Treat it as empty data (skip) rather than a fatal error — not every
                # project has every node type.
                message = export_results.get('message', '') if isinstance(export_results, dict) else ''
                if 'does not have node with type' in message:
                    task_logger.warning(
                        'Node type %s not in dictionary for %s — skipping',
                        node_type, project
                    )
                    return {'project': project, 'node_type': node_type, 'data': []}
                task_logger.error('No data exported: %s', export_results)
                raise RuntimeError(f'No data exported for {project}/{node_type}: {export_results}')
            return {'project': project, 'node_type': node_type, 'data': export_results['data']}
        except Exception as err: # pylint: disable=broad-exception-caught
            # Only retry on transient network / HTTP errors. Permanent failures
            # (PermissionError, ValueError, FileNotFoundError, …) are re-raised
            # immediately so Spark doesn't waste minutes sleeping before an
            # outcome that will never change.
            retryable = (
                requests.exceptions.ConnectionError,
                requests.exceptions.Timeout,
                requests.exceptions.HTTPError,
                OSError,  # covers socket-level timeouts surfaced as OSError
            )
            if not isinstance(err, retryable):
                raise
            if tries >= item['max_tries']:
                task_logger.critical('Unable to extract %s, max tries (%d) attempted', node_type, item['max_tries'])
                raise
            task_logger.error(err)
            task_logger.error(
                'Error extracting %s (attempt #%d), retrying after %d seconds:',
                node_type,
                tries,
                item['retry_delay'] * tries
            )
            time.sleep(item['retry_delay'] * tries)


def extract() -> dict[str, any]:
    """ Extract gen3 data (graphdb) to json data dictionary, distributed across a Spark cluster """
    with open(credentials, encoding='utf-8') as credentials_file:
        refresh_token: dict[str, any] = json.load(credentials_file)

    work_items: list[dict[str, any]] = []
    project: str
    for project in projects:
        project_tokens: list[str] = project.split('-')
        if len(project_tokens) != 2:
            raise ValueError(f"Invalid project id: '{project}'")

        program_name: str = project_tokens[0]
        project_code: str = project_tokens[1]
        node_type: str
        for node_type in node_types:
            work_items.append({
                'project': project,
                'program_name': program_name,
                'project_code': project_code,
                'node_type': node_type,
                'base_url': base_url,
                'refresh_token': refresh_token,
                'max_tries': es_bulk_max_tries,
                'retry_delay': es_bulk_retry_delay,
            })

    node_data: dict[str, any] = {project: {} for project in projects}
    if work_items:
        spark = get_spark_session()
        results: list[dict[str, any]] = spark.sparkContext \
            .parallelize(work_items, numSlices=len(work_items)) \
            .map(_extract_node) \
            .collect()
        for result in results:
            node_data[result['project']][result['node_type']] = result['data']

    logger.info('Extract successful')
    return node_data


def transform(data: dict[str, any]) -> list[dict[str, any]]:
    """ Transform specified data extracted from gen3 data portal (graphdb) to json """
    logger.info('Generating Elasticsearch index mapping file %s', MAPPING_FILE)
    es_mapping: dict[str, any] = generate_es_index_mapping()
    os.makedirs(os.path.dirname(MAPPING_FILE) or '.', exist_ok=True)
    with open(MAPPING_FILE, 'w', encoding='utf-8') as mapping_f:
        json.dump(es_mapping, mapping_f)
    return generate_subject_json(data, node_types)


def load(data: dict[str, any]) -> None:
    """ Load gen3 data portal Elasticsearch data and array config indexes  with (extracted, transformed) json data """
    load_data(data)
    load_array_config()


def load_data(data: dict[str, any]) -> None:
    """ Load gen3 data portal Elasticsearch data index with (extracted, transformed) json data """
    load_es_data(data, es_port, index_name, es_host, es_bulk_batch_size, es_bulk_max_tries, es_bulk_retry_delay, es_timeout, es_scheme, es_aws_region)


def load_array_config() -> None:
    """ Load gen3 data portal Elasticsearch array config index with array fields """
    load_es_array_config(es_port, index_name, es_host, es_scheme, es_aws_region, array_config_doc_id)


if len(sys.argv) > 1:
    if sys.argv[1] == 'e':
        logger.info('Extracting data')
        extracted_data: dict[str, any] = extract()
        if len(sys.argv) == 3:
            save_file_path: str = sys.argv[2]
            logger.info('Saving extracted data to %s', save_file_path)
            with open(save_file_path, 'w', encoding='utf-8') as out_file:
                json.dump(extracted_data, out_file)
        else:
            logger.fatal('Usage: python etl.py e [extract save file path]')
    elif sys.argv[1] == 't':
        if len(sys.argv) == 3:
            saved_extract_file_path: str = sys.argv[2]
            if not os.path.exists(saved_extract_file_path):
                logger.fatal("Saved extract file '%s' not found", saved_extract_file_path)
            else:
                logger.info("Loading saved extract file '%s'", saved_extract_file_path)
                with open(saved_extract_file_path, 'r', encoding='utf-8') as in_file:
                    extracted_data: dict[str, any] = json.load(in_file)
                    es_data: list[dict[str, any]] = transform(extracted_data)
                    if local_es_file_path:
                        logger.info('Saving transformed ES data to %s', local_es_file_path)
                        with open(local_es_file_path, 'w', encoding='utf-8') as out_file:
                            json.dump(es_data, out_file)
                    else:
                        logger.warning('Data transformed but not saved, specify LOCAL_ES_FILE_PATH to save')
        else:
            logger.fatal('Usage: python etl.py t [saved extract file path]')
    elif sys.argv[1] == 'et':
        logger.info('Extracting and transforming data')
        es_data: list[dict[str, any]] = transform(extract())
        if local_es_file_path:
            logger.info('Saving extracted and transformed ES data to %s', local_es_file_path)
            with open(local_es_file_path, 'w', encoding='utf-8') as out_file:
                json.dump(es_data, out_file)
        else:
            logger.warning('Data extracted and transformed but not saved, specify LOCAL_ES_FILE_PATH to save')
    elif sys.argv[1] == 'etl':
        logger.info('Extracting and transforming data')
        es_data: list[dict[str, any]] = transform(extract())
        logger.info('Loading Elasticsearch index %s', index_name)
        load(es_data)
    elif sys.argv[1] == 'l':
        # load data and array config
        if local_es_file_path:
            logger.info('Loading Elasticsearch index %s with data contained in %s', index_name, local_es_file_path )
            with open(local_es_file_path, encoding='utf-8') as f:
                es_data: list = json.load(f)
                load(es_data)
        else:
            logger.warning("Nothing to do, specify 'LOCAL_ES_FILE_PATH' to load")
    elif sys.argv[1] == 'lac':
        # load array config only
        load_array_config()
    elif sys.argv[1] == 'ld':
        # load data only
        if local_es_file_path:
            logger.info('Loading Elasticsearch index %s with data contained in %s', index_name, local_es_file_path )
            with open(local_es_file_path, encoding='utf-8') as f:
                es_data: list[dict[str, any]] = json.load(f)
                load_data(es_data)
        else:
            logger.warning("Nothing to do, specify 'LOCAL_ES_FILE_PATH' to load")
    elif sys.argv[1] == 'a':
        # re-assign pcdc and pcdc-array-config aliases from current/old to new index
        if len(sys.argv) == 5 and sys.argv[2] and sys.argv[3] and sys.argv[4]:
            alias: str = sys.argv[2]
            old_index: str = sys.argv[3]
            new_index: str = sys.argv[4]
            logger.info(
                "Switching Elasticsearch aliases for '%s' and '%s' from '%s' to '%s'",
                alias,
                f'{alias}{ARRAY_CONFIG_ALIAS_SUFFIX}',
                old_index,
                new_index
            )
            switch_alias(es_port, alias, old_index, new_index, es_host, es_scheme, es_aws_region)
        else:
            logger.fatal('Usage: python etl.py a [alias] [old_index] [new_index]')
