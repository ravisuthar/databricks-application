import subprocess
import yaml
import zookeeper_python
from kazoo.client import KazooClient
from databricks_framework.ale.logger_config import logger
from config import settings

class SCVDetails:
    def __init__(self, scv_namespace, scv_keyname):
        self.scv_namespace = scv_namespace
        self.scv_keyname = scv_keyname

    def __str__(self) -> str:
        return str(self.__dict__)

class AzureStorageDetails:
    def __init__(self, http_proxy: str, https_proxy: str, no_proxy: str, requests_ca_bundle: str,
                 azcopy_auto_login_type: str, spn_name: str, azcopy_tenant_id: str,
                 azcopy_spa_application_id: str, scv_details: SCVDetails,
                 source_jar_path: str = None, target_path: str = None,
                 ale_spn_name: str = None, azcopy_ale_spn_app_id=None,
                 scv_ale_keyname: str = None, cpk_encryption_key: str = None,
                 cpk_encryption_key_sha256: str = None):
        self.http_proxy = http_proxy
        self.https_proxy = https_proxy
        self.no_proxy = no_proxy
        self.requests_ca_bundle = requests_ca_bundle
        self.azcopy_auto_login_type = azcopy_auto_login_type
        self.spn_name = spn_name
        self.azcopy_tenant_id = azcopy_tenant_id
        self.azcopy_spa_application_id = azcopy_spa_application_id
        self.source_jar_path = source_jar_path
        self.target_path = target_path
        self.scv_details = scv_details
        self.ale_spn_name = ale_spn_name
        self.azcopy_ale_spn_app_id = azcopy_ale_spn_app_id
        self.scv_ale_keyname = scv_ale_keyname
        self.cpk_encryption_key = cpk_encryption_key
        self.cpk_encryption_key_sha256 = cpk_encryption_key_sha256

    def set_source_jar_path(self, source_jar_path):
        self.source_jar_path = source_jar_path

    def set_target_path(self, target_path: str):
        self.target_path = target_path

    def __str__(self) -> str:
        return str(self.__dict__)

def _read_zk_azure_storage_configs(zk: KazooClient, jar_upload_config_zk: str = None) -> AzureStorageDetails:
    zk_path = "cloud/dbx-runner/databricks"
    zk_data, _ = zk.get(zk_path)
    json_data = yaml.safe_load(zk_data)

    scv_details = SCVDetails(
        scv_namespace=json_data["scv_namespace"],
        scv_keyname=json_data["scv_keyname"]
    )

    azure_storage_details = AzureStorageDetails(
        http_proxy=json_data["http_proxy"],
        https_proxy=json_data["https_proxy"],
        no_proxy=json_data["no_proxy"],
        requests_ca_bundle=json_data["requests_ca_bundle"],
        azcopy_auto_login_type=json_data["azcopy_auto_login_type"],
        spn_name=json_data["spn_name"],
        azcopy_tenant_id=json_data["azcopy_tenant_id"],
        azcopy_spa_application_id=json_data["azcopy_spa_application_id"],
        scv_details=scv_details,
        ale_spn_name=json_data["ale_spn_name"],
        azcopy_ale_spn_app_id=json_data["azcopy_ale_spn_app_id"],
        scv_ale_keyname=json_data["scv_ale_keyname"]
    )

    if jar_upload_config_zk is not None:
        zk_path = f"{jar_upload_config_zk}"
        zk_data, _ = zk.get(zk_path)
        json_data = yaml.safe_load(zk_data)
        azure_storage_details.source_jar_path = json_data["source_jar_path"]
        azure_storage_details.target_path = json_data["target_path"]

    return azure_storage_details

def read_zk_data(environment: str, root_node: str, jar_upload_config_zk=None) -> AzureStorageDetails:
    zk: KazooClient = None
    try:
        zk = zookeeper_python.getKazooClient(environment, root_node)
        zk.start()
        azure_storage_details = _read_zk_azure_storage_configs(zk, jar_upload_config_zk)
        logger.info(f"azure_storage_details: {azure_storage_details}")
        return azure_storage_details
    except Exception as e:
        logger.error(f"Failed to read zookeeper node, environment: {environment}, jar_upload_config_zk: {jar_upload_config_zk} : {e}")
    finally:
        if zk is not None:
            zk.stop()

def azcopy_upload_jar(azure_storage_details: AzureStorageDetails, environment: str):
    try:
        command_process = subprocess.Popen(
            ' %s/%s/etc/scripts/shell/file_upload.sh %s %s %s %s %s %s %s %s %s %s %s %s' % (
                str(settings.PROJECT_DIST_PATH),
                str(environment),
                str(azure_storage_details.http_proxy),
                str(azure_storage_details.https_proxy),
                str(azure_storage_details.no_proxy),
                str(azure_storage_details.requests_ca_bundle),
                str(azure_storage_details.azcopy_auto_login_type),
                str(azure_storage_details.spn_name),
                str(azure_storage_details.azcopy_tenant_id),
                str(azure_storage_details.azcopy_spa_application_id),
                str(azure_storage_details.source_jar_path),
                str(azure_storage_details.target_path),
                str(azure_storage_details.scv_details.scv_namespace),
                str(azure_storage_details.scv_details.scv_keyname)),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            shell=True
        )
        (process_out, process_err) = command_process.communicate()
        process_out_decoded = process_out.decode('utf-8')
        logger.info(f'STDOUT: {process_out_decoded}')
        logger.info(f'STDERR: {process_err}')
        if command_process.returncode != 0:
            raise subprocess.CalledProcessError(
                returncode=command_process.returncode,
                cmd=command_process.args,
                output=process_out_decoded,
                stderr=process_err.decode('utf-8')
            )
        return command_process.returncode
    except subprocess.CalledProcessError as e:
        logger.error(
            f'Failed to upload jar using azcopy azure_storage_details: {azure_storage_details}, environment: {environment}, {e}'
        )
        return e.returncode

def azure_file_upload_with_zookeeper_node(environment: str, root_zk: str, jar_upload_config_zk: str):
    if '/' in root_zk:
        root_node = root_zk.split('/')[0]
    else:
        root_node = root_zk
    logger.info(f"environment: {environment}, root_node: {root_node}, jar_upload_config_zk:{jar_upload_config_zk}")
    azure_storage_details = read_zk_data(environment, root_node, jar_upload_config_zk)
    return azcopy_upload_jar(azure_storage_details, environment)

def azcopy_download_logs(environment: str, root_node: str, logs_source_path: str, nas_logs_path: str,
                         cpk_encryption_key: str, cpk_encryption_key_sha256: str):
    azure_storage_details = read_zk_data(environment, root_node)
    command_process = subprocess.Popen(
        '%s/%s/etc/scripts/shell/logs_download.sh %s %s %s %s %s %s %s %s %s %s %s %s %s' % (
            str(settings.PROJECT_DIST_PATH), str(environment),
            str(azure_storage_details.http_proxy), str(azure_storage_details.no_proxy),
            str(azure_storage_details.requests_ca_bundle), str(azure_storage_details.azcopy_auto_login_type),
            str(azure_storage_details.alie_spn_name), str(azure_storage_details.azcopy_tenant_id),
            str(azure_storage_details.azcopy_ale_spn_app_id), str(logs_source_path), str(nas_logs_path),
            str(azure_storage_details.scv_details.scv_namespace),
            str(azure_storage_details.scv_details.scv_ale_keyname),
            str(cpk_encryption_key), str(cpk_encryption_key_sha256)),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True
    )
    (process_out, process_err) = command_process.communicate()
    process_out_decoded = process_out.decode('utf-8')
    logger.info(f'STDOUT: {process_out_decoded}')
    logger.info(f'STDERR: {process_err}')
    if command_process.returncode != 0:
        raise subprocess.CalledProcessError(
            returncode=command_process.returncode,
            cmd=command_process.args,
            output=process_out_decoded,
            stderr=process_err.decode('utf-8')
        )
    return command_process.returncode

def azure_file_upload_with_zookeeper_node(environment: str, root_zk: str, jar_upload_config_zk: str):
    if '/' in root_zk:
        root_node = root_zk.split('/')[0]
    else:
        root_node = root_zk
    logger.info(f"environment: {environment}, root_node: {root_node}, jar_upload_config_zk:{jar_upload_config_zk}")
    azure_storage_details: AzureStorageDetails = read_zk_data(environment, root_node, jar_upload_config_zk)
    return azcopy_upload_jar(azure_storage_details, environment)

def azcopy_download_logs(environment: str, root_node: str, logs_source_path: str, nas_logs_path: str,
                         cpk_encryption_key: str, cpk_encryption_key_sha256: str):
    azure_storage_details: AzureStorageDetails = read_zk_data(environment, root_node)
    command_process = subprocess.Popen(
        '%s/%s/etc/scripts/shell/logs_download.sh %s %s %s %s %s %s %s %s %s %s %s %s %s' % (
            str(settings.PROJECT_DIST_PATH), str(environment),
            str(azure_storage_details.http_proxy), str(azure_storage_details.no_proxy),
            str(azure_storage_details.requests_ca_bundle), str(azure_storage_details.azcopy_auto_login_type),
            str(azure_storage_details.alie_spn_name), str(azure_storage_details.azcopy_tenant_id),
            str(azure_storage_details.azcopy_ale_spn_app_id), str(logs_source_path), str(nas_logs_path),
            str(azure_storage_details.scv_details.scv_namespace),
            str(azure_storage_details.scv_details.scv_ale_keyname),
            str(cpk_encryption_key), str(cpk_encryption_key_sha256)),
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True
    )
    (process_out, process_err) = command_process.communicate()
    process_out_decoded = process_out.decode('utf-8')
    logger.info(f'STDOUT: {process_out_decoded}')
    logger.info(f'STDERR: {process_err}')
    if command_process.returncode != 0:
        raise subprocess.CalledProcessError(
            returncode=command_process.returncode,
            cmd=command_process.args,
            output=process_out_decoded,
            stderr=process_err.decode('utf-8')
        )
    return command_process.returncode

def azcopy_upload_jar(environment: str, root_node: str, source_jar_path: str, target_path: str):
    azure_storage_details: AzureStorageDetails = read_zk_data(environment, root_node)
    azure_storage_details.source_jar_path = source_jar_path
    azure_storage_details.target_path = target_path
    return azcopy_upload_jar(azure_storage_details, environment)

def azcopy_upload_jar(azure_storage_details: AzureStorageDetails, environment: str):
    try:
        command_process = subprocess.Popen(
            ' %s/%s/etc/scripts/shell/file_upload.sh %s %s %s %s %s %s %s %s %s %s %s %s' % (
                str(settings.PROJECT_DIST_PATH),
                str(environment),
                str(azure_storage_details.http_proxy),
                str(azure_storage_details.https_proxy),
                str(azure_storage_details.no_proxy),
                str(azure_storage_details.requests_ca_bundle),
                str(azure_storage_details.azcopy_auto_login_type),
                str(azure_storage_details.spn_name),
                str(azure_storage_details.azcopy_tenant_id),
                str(azure_storage_details.azcopy_spa_application_id),
                str(azure_storage_details.source_jar_path),
                str(azure_storage_details.target_path),
                str(azure_storage_details.scv_details.scv_namespace),
                str(azure_storage_details.scv_details.scv_keyname)),
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            shell=True
        )
        (process_out, process_err) = command_process.communicate()
        process_out_decoded = process_out.decode('utf-8')
        logger.info(f'STDOUT: {process_out_decoded}')
        logger.info(f'STDERR: {process_err}')
        if command_process.returncode != 0:
            raise subprocess.CalledProcessError(
                returncode=command_process.returncode,
                cmd=command_process.args,
                output=process_out_decoded,
                stderr=process_err.decode('utf-8')
            )
        return command_process.returncode
    except subprocess.CalledProcessError as e:
        logger.error(
            f'Failed to upload jar using azcopy azure_storage_details: {azure_storage_details}, environment: {environment}, {e}'
        )
        return e.returncode