import click
from dbx.ale.upload_utils import azure_file_upload_with_paths

@click.command()
@click.option("--environment", required=True, type=str, help="One of the environment name: dev,qa,uat,prod",)
@click.option("--root_node", required=True, type=str, help="Root node in Zookeeper to read the configuration from, e.g., tm",)
@click.option("--source_jar_path", required=True, type=str, help="Source URL path")
@click.option("--target_path", required=True, type=str, help="Target URL path")
def start(environment: str, root_node: str, source_jar_path: str, target_path: str):
    print(f"environment: {environment}")
    print(f"root_node: {root_node}")
    print(f"source_jar_path: {source_jar_path}")
    print(f"target_path: {target_path}")
    azure_file_upload_with_paths(environment, root_node, source_jar_path, target_path)



