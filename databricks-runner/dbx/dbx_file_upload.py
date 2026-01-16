import click
from dbx.ale.upload_utils import azure_file_upload_with_paths
from dbx.ale.upload_utils import azure_file_upload_with_zookeeper_node
from dbx.ale.dbx_exception import BadUserInputException, FileUploadException

@click.command()
@click.option("--environment", required=True, type=str, help="One of the environment name: dev,qa,uat,prod",)
@click.option("--root_zk", required=True, type=str, help="Root node in Zookeeper to read the configuration from, e.g., tm",)
@click.option("--jar_upload_config_zk", required=False, type=str, help="Please provide jar upload zookeeper config node path",)
@click.option("--source_jar_path", required=False, type=str, help="Source absolute path")
@click.option("--target_path", required=False, type=str, help="Target URL path")
def start(environment: str, root_zk: str, jar_upload_config_zk: str, source_jar_path: str, target_path: str):
    print(f"environment: {environment}")
    print(f"root_zk: {root_zk}")
    print(f"jar_upload_config_zk: {jar_upload_config_zk}")
    print(f"source_jar_path: {source_jar_path}")
    print(f"target_path: {target_path}")
    if jar_upload_config_zk:
        upload_status = azure_file_upload_with_zookeeper_node(environment, root_zk, jar_upload_config_zk)
        if upload_status != 0:
            raise FileUploadException("files upload failed, terminating process")
    elif source_jar_path and target_path:
        upload_status = azure_file_upload_with_paths(environment, root_zk, source_jar_path, target_path)
        if upload_status != 0:
            raise FileUploadException("files upload failed, terminating process")
    else:
        raise BadUserInputException("Either jar_upload_config_zk or source_jar_path and target_path must be provided")