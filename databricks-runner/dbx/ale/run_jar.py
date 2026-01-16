import datetime
import json
import subprocess
import uuid
from typing import Optional, Dict
import yaml
import zookeeper_python
from kazoo.client import KazooClient

from databricks_framework.ale.databricks_utils import run_databricks_job
from databricks_framework.ale.dbx_exception import BadUserInputException, FileUploadException
from databricks_framework.ale.logger_config import logger
from databricks_framework.ale.upload_utils import azure_file_upload_with_zookeeper_node

CUSTOM_ZK_PARAM_PATTERN = "{{([^{!]*?)}}"

class InputArguments:
    def __init__(self, environment: str, root_zk: str, jar_upload_config_zk: str, jar_upload_required: bool,
                 app_config_zk: str, common_config_zk: str, report_date: str, substitute: str):
        self.environment = environment
        self.root_zk = root_zk
        self.jar_upload_config_zk = jar_upload_config_zk
        self.jar_upload_required = jar_upload_required
        self.app_config_zk = app_config_zk
        self.common_config_zk = common_config_zk
        self.report_date = report_date
        self.substitute = substitute

    def __str__(self) -> str:
        return str(self.__dict__)

    def to_json(self) -> str:
        return json.dumps(self.__dict__, indent=4)

class EnvironmentParameter:
    def __init__(self, name: str, process_class: str, process_configuration_source: str,
                 process_configuration_path: str, triggering_user: str, running_user: str, uuid: str,
                 kryo_classes_to_register: Optional[str] = None):
        self.name = name
        self.process_class = process_class
        self.process_configuration_source = process_configuration_source
        self.process_configuration_path = process_configuration_path
        self.triggering_user = triggering_user
        self.running_user = running_user
        self.uuid = uuid
        self.kryo_classes_to_register = kryo_classes_to_register

    def __str__(self) -> str:
        return str(self.__dict__)

    def to_json(self) -> str:
        return json.dumps(self.__dict__, indent=4, default=lambda x: None)

class ApplicationParameter:
    def __init__(self, **kwargs):
        self.properties = kwargs

    def set_property(self, key: str, value):
        self.properties[key] = value

    def get_property(self, key: str):
        return self.properties.get(key)

    def __str__(self) -> str:
        return str(self.properties)

    def to_json(self) -> str:
        return json.dumps(self.properties, indent=4, default=lambda x: None)

    @staticmethod
    def json_to_application_parameter(json_data):
        if isinstance(json_data, dict):
            data_dict = json_data
        elif isinstance(json_data, (str, bytes, bytearray)):
            data_dict = json.loads(json_data)
        else:
            raise TypeError("The JSON object must be a str, bytes, bytearray, or dict")
        application_parameter = ApplicationParameter(**data_dict)
        logger.info(f"application_parameter: {application_parameter}")
        return application_parameter

class AppConfiguration:
    def __init__(self, success_mail_id=None, failure_mail_id=None, scv_namespace=None, scv_key=None, tenant=None,
                 dbx_user=None, dbx_host=None, cluster_id=None, job_name=None, jar_path=None, main_class_name=None,
                 dbx_region=None, dbx_cluster_size=None, snowflake_warehouse=None, job_cluster_specs=None, env=None,
                 ale_datacontainer_path=None, copy_logs_notebook_path=None, root_node=None):
        self.success_mail_id = success_mail_id
        self.failure_mail_id = failure_mail_id
        self.scv_namespace = scv_namespace
        self.scv_key = scv_key
        self.tenant = tenant
        self.dbx_user = dbx_user
        self.dbx_host = dbx_host
        self.cluster_id = cluster_id
        self.job_name = job_name
        self.jar_path = jar_path
        self.main_class_name = main_class_name
        self.dbx_region = dbx_region
        self.dbx_cluster_size = dbx_cluster_size
        self.snowflake_warehouse = snowflake_warehouse
        self.job_cluster_specs = job_cluster_specs
        self.env = env
        self.ale_datacontainer_path = ale_datacontainer_path
        self.copy_logs_notebook_path = copy_logs_notebook_path
        self.root_node = root_node

class SnowflakeConfiguration:
    def __init__(self, user: str, warehouse: str, role: str, host: str, key_secret_name: str,
                 passphrase_secret_name: str, region_less_url_map: Dict[str, str],
                 proxy_host: Optional[str] = None, proxy_port: Optional[str] = None):
        self.user = user
        self.warehouse = warehouse
        self.role = role
        self.host = host
        self.key_secret_name = key_secret_name
        self.passphrase_secret_name = passphrase_secret_name
        self.region_less_url_map = region_less_url_map
        self.proxy_host = proxy_host
        self.proxy_port = proxy_port

    def __str__(self) -> str:
        return str(self.__dict__)

    def to_json(self) -> str:
        return json.dumps(self.__dict__, indent=4, default=lambda x: None)

class SecretConfiguration:
    def __init__(self, secret_source: str, secret_scope: str):
        self.secret_source = secret_source
        self.secret_scope = secret_scope

    def __str__(self) -> str:
        return str(self.__dict__)

    def to_json(self) -> str:
        return json.dumps(self.__dict__, indent=4, default=lambda x: None)

def _read_secret_configuration(zk: KazooClient, relative_path: str) -> SecretConfiguration:
    secrets_zk_path = f"{relative_path}/snowflake"
    logger.info(f"secrets_zk_path: {secrets_zk_path}")
    zk_data, _ = zk.get(secrets_zk_path)
    json_data = yaml.safe_load(zk_data)
    secret_configuration = SecretConfiguration(
        secret_source=json_data["secret_source"],
        secret_scope=json_data["secret_scope"]
    )
    logger.info(f"secret_configuration: {secret_configuration.to_json()}")
    return secret_configuration

def _read_snowflake_profile_warehouse(zk: KazooClient, relative_path: str, snowflake_profile: str) -> str:
    snowflake_profile_zk_path = f"{relative_path}/snowflake/{snowflake_profile}"
    logger.info(f"snowflake_profile_zk_path: {snowflake_profile_zk_path}")
    zk_data, _ = zk.get(snowflake_profile_zk_path)
    json_data = yaml.safe_load(zk_data)
    return json_data["warehouse"]

def _read_snowflake_configuration(zk: KazooClient, relative_path: str, snowflake_warehouse: str) -> SnowflakeConfiguration:
    snowflake_zk_path = f"{relative_path}/snowflake"
    logger.info(f"snowflake_zk_path: {snowflake_zk_path}")
    zk_data, _ = zk.get(snowflake_zk_path)
    json_data = yaml.safe_load(zk_data)
    snowflake_configuration = SnowflakeConfiguration(
        user=json_data["user"],
        warehouse=_read_snowflake_profile_warehouse(zk, relative_path, snowflake_warehouse),
        role=json_data["role"],
        host=json_data["host"],
        key_secret_name=json_data["key_secret_name"],
        passphrase_secret_name=json_data["passphrase_secret_name"],
        region_less_url_map=json_data["region_less_url_map"]
    )
    logger.info(f"snowflake_configuration: {snowflake_configuration.to_json()}")
    return snowflake_configuration

def _read_application_parameter(zk: KazooClient, common_config_zk: str, app_config_zk: str) -> ApplicationParameter:
    logger.info(f"common_config_zk: {common_config_zk}")
    zk_data, _ = zk.get(common_config_zk)
    report_date_json_data = yaml.safe_load(zk_data)
    logger.info(f"application_parameter:\n{json.dumps(report_date_json_data, indent=4)}")

    application_parameter: ApplicationParameter = ApplicationParameter.json_to_application_parameter(report_date_json_data)
    logger.info(f"app_config_zk: {app_config_zk}")
    zk_data, _ = zk.get(app_config_zk)
    config_json_data = yaml.safe_load(zk_data)
    parameters = config_json_data.get("parameters", {})
    for key, value in parameters.items():
        application_parameter.set_property(key, value)
    return application_parameter

def _read_databricks_configuration(zk: KazooClient, relative_path: str, app_config: AppConfiguration):
    databricks_zk_path = relative_path + "/databricks"
    logger.info(f"databricks_zk_path: {databricks_zk_path}")
    zk_data, _ = zk.get(databricks_zk_path)
    json_data = yaml.safe_load(zk_data)
    app_config.success_mail_id = json_data["success_mail_id"]
    app_config.failure_mail_id = json_data["failure_mail_id"]
    app_config.scv_namespace = json_data["scv_namespace"]
    app_config.scv_key = json_data["scv_keyname"]
    app_config.tenant = json_data["azcopy_tenant_id"]
    app_config.dbx_user = json_data["azcopy_spa_application_id"]
    app_config.dbx_host = json_data["databricks_region"][app_config.dbx_host]
    app_config.cluster_id = json_data["resource_id"]
    app_config.job_acl = json_data["job_acl"]
    app_config.copy_logs_notebook_path = json_data["copy_logs_notebook_path"]
    app_config.ale_datacontainer_path = json_data["ale_datacontainer_path"]
    app_config.cpk_encryption_key = json_data["databricks_region"]["cpk_encryption_key"]
    app_config.cpk_encryption_key_sha256 = json_data["databricks_region"]["cpk_encryption_key_sha256"]

def read_databricks_cluster_configuration(zk: KazooClient, relative_path: str, app_config: AppConfiguration):
    zk_path = f"{relative_path}/databricks/{app_config.dbx_cluster_size}"
    zk_data, _ = zk.get(zk_path)
    json_data = yaml.safe_load(zk_data)
    app_config.job_cluster_specs = json_data

def current_user() -> str:
    return subprocess.check_output("whoami", shell=True, text=True).strip()

def _read_environment_parameter(zk: KazooClient, app_config_zk: str, app_config: AppConfiguration) -> EnvironmentParameter:
    zk_data, _ = zk.get(app_config_zk)
    json_data = yaml.safe_load(zk_data)
    environment_parameter = EnvironmentParameter(
        name=json_data["name"],
        process_class=json_data["process_class"],
        process_configuration_source="zk",
        process_configuration_path=app_config_zk,
        triggering_user=current_user(),
        uuid=str(uuid.uuid4())
    )
    app_config.job_name = json_data["name"].replace(" ", "_")
    app_config.jar_path = json_data["path"]
    app_config.main_class_name = json_data["main_class"]
    app_config.dbx_region = json_data["dbx_region"]
    app_config.dbx_cluster_size = json_data["dbx_cluster_size"]
    app_config.snowflake_warehouse = json_data["snowflake_warehouse"]
    logger.info(f"environment_parameter: {environment_parameter.to_json()}")
    return environment_parameter

class RootConfiguration:
    def __init__(self, environment_parameter: EnvironmentParameter,
                 application_parameter: ApplicationParameter,
                 snowflake_configuration: SnowflakeConfiguration,
                 secret_configuration: SecretConfiguration):
        self.environment_parameter = environment_parameter
        self.application_parameter = application_parameter
        self.snowflake_configuration = snowflake_configuration
        self.secret_configuration = secret_configuration

    def to_json(self) -> str:
        return json.dumps({
            "environment_parameter": json.loads(self.environment_parameter.to_json()),
            "application_parameter": json.loads(self.application_parameter.to_json()),
            "snowflake_configuration": json.loads(self.snowflake_configuration.to_json()),
            "secret_configuration": json.loads(self.secret_configuration.to_json())
        }, indent=4)

def read_properties(properties: str) -> Dict[str, str]:
    if properties is not None:
        pairs = properties.split(',')
        key_value_pairs = {key.strip(): value.strip() for key, value in (pair.split('=') for pair in pairs)}
        return key_value_pairs

def read_zk_data(input_arguments: InputArguments) -> (str, AppConfiguration):
    zk = None
    json_data = None
    try:
        root_node, relative_path = input_arguments.root_zk.split('/', 1)
        zk = zookeeper_python.getKazooClient(input_arguments.environment, root_node)
        zk.start()

        app_config: AppConfiguration = AppConfiguration()
        app_config.env = input_arguments.environment
        app_config.root_node = root_node

        environment_parameter = _read_environment_parameter(zk, input_arguments.app_config_zk, app_config)
        read_databricks_cluster_configuration(zk, relative_path, app_config)
        _read_databricks_configuration(zk, relative_path, app_config)
        application_parameter = _read_application_parameter(zk, input_arguments.common_config_zk, input_arguments.app_config_zk)
        snowflake_configuration = _read_snowflake_configuration(zk, relative_path, app_config.snowflake_warehouse)
        secret_configuration = _read_secret_configuration(zk, relative_path)

        if input_arguments.substitute is not None:
            for key, value in read_properties(input_arguments.substitute).items():
                application_parameter.set_property(key, value)
        else:
            logger.warning("input_arguments.substitute is None. Skipping substitute properties.")

        if input_arguments.report_date is not None:
            for key, value in read_properties(input_arguments.report_date).items():
                application_parameter.set_property(key, value)
        else:
            logger.warning("input_arguments.report_date is None. Skipping report date properties.")

        json_data = RootConfiguration(
            environment_parameter=environment_parameter,
            application_parameter=application_parameter,
            snowflake_configuration=snowflake_configuration,
            secret_configuration=secret_configuration
        ).to_json()
        logger.info(f"parameters: {json_data}")
    finally:
        if zk is not None:
            zk.stop()
    return json_data, app_config


def run_jar(input_arguments: InputArguments):
    status = None
    if input_arguments.jar_upload_required and input_arguments.jar_upload_config_zk is None:
        logger.error("missing key: --jar_upload_config_zk")
        raise BadUserInputException(
            "missing key: --jar_upload_config_zk, Please provide zookeeper config node path, "
            "if jar_upload_required is True, then this parameter is required."
        )

    start_time = datetime.datetime.now()

    if input_arguments.jar_upload_required:
        upload_status = azure_file_upload_with_zookeeper_node(
            input_arguments.environment,
            input_arguments.root_zk,
            input_arguments.jar_upload_config_zk
        )
        if upload_status != 0:
            logger.error("files upload failed, terminating process")
            raise FileUploadException("files upload failed, terminating process")

    parameters, app_config = read_zk_data(input_arguments)

    run_databricks_job(
        job_name=app_config.job_name,
        job_cluster_specs=app_config.job_cluster_specs,
        jar_path=app_config.jar_path,
        main_class_name=app_config.main_class_name,
        profile_env=input_arguments.environment,
        cluster_id=app_config.cluster_id,
        run_type="run",
        app_config=app_config,
        parameters=parameters
    )

    end_time = datetime.datetime.now()
    logger.info(f"Total Duration: {end_time - start_time}")
    return status

