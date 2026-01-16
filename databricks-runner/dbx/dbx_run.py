import click
from dbx.ale.run_jar import InputArguments, run_jar

@click.command()
@click.option(
    "-e", "--env", "--environment",
    required=True,
    type=str,
    help="Please provide one of the environment name: dev, qa, uat, prod",
)
@click.option(
    "--root_zk",
    required=True,
    type=str,
    help="Please provide root zookeeper node path, this parameter is required. eg: tmbbm/cloud/dbx-runner",
)
@click.option(
    "--jar_upload_required",
    required=True,
    type=bool,
    help="Do you want to upload jar file? [True or False]",
)
@click.option(
    "--jar_upload_config_zk",
    required=True,
    type=str,
    help="Please provide zookeeper config node path, if jar_upload_required is True, then this parameter is required.",
)
@click.option(
    "--app_config_zk",
    required=True,
    type=str,
    help="Please provide application config zookeeper node path, this parameter is required.",
)
@click.option(
    "--common_config_zk",
    required=True,
    type=str,
    help="Please provide application common config zookeeper node path, this parameter is required.",
)
@click.option(
    "--report_date",
    required=True,
    type=str,
    help="Please provide run_date=YYYY-MM-dd, this parameter is required.",
)
@click.option(
    "--substitute",
    required=False,
    type=str,
    help="Please provide substitute key=newValue,key2=newValue2, this parameter is optional.",
)
def start(
    environment: str,
    root_zk: str,
    jar_upload_required: bool,
    jar_upload_config_zk: str,
    app_config_zk: str,
    common_config_zk: str,
    report_date: str,
    substitute: str,
):
    input_arguments: InputArguments = InputArguments(
        environment=environment,
        root_zk=root_zk,
        jar_upload_required=jar_upload_required,
        jar_upload_config_zk=jar_upload_config_zk,
        app_config_zk=app_config_zk,
        common_config_zk=common_config_zk,
        report_date=report_date,
        substitute=substitute
    )
    print(input_arguments.to_json())
    run_jar(input_arguments)
