import getpass
import json
import os
import re
import subprocess
import sys
import shutil
import tempfile
import time
from datetime import datetime
from filelock import FileLock
from scvlib import SecureCredentialsVault
from dbx.ale.logger_config import logger
from dbx.ale.upload_utils import azcopy_download_logs
from config import settings


# Load necessary modules
#modulecmd.load("cloud/azure", loose_check=True)
#modulecmd.load("databricks/tools/1.1", loose_check=True)

# Check if 'databricks' is in PATH
logger.info("Databricks CLI path: %s", shutil.which("databricks"))
logger.info(subprocess.run(["databricks", "--version"], capture_output=True, text=True).stdout)

filename = ""
u = getpass.getuser()
allowed_environments = {'dev', 'qa', 'uat', 'prod', 'prod-pp', 'test'}
env_type_raw = os.environ.get("TM_ENV", '')
env_type = env_type_raw if env_type_raw in allowed_environments else 'dev'

if not u.isalnum():
    raise ValueError("Invalid user identifier")

directory_path = f"/var/tmp/{u}/{env_type}"
os.makedirs(directory_path, exist_ok=True)
tmppath = tempfile.mkdtemp(dir=directory_path)
if tmppath is None:
    raise ValueError("Failed to create a temporary directory. `tmppath` is None.")

def run_databricks_job(job_name, job_cluster_specs, jar_path, main_class_name, profile_env, cluster_id, run_type, app_config, parameters: str):
    # Write job configuration JSON
    write_json(job_name, job_cluster_specs, jar_path, main_class_name, profile_env, cluster_id, run_type, app_config, parameters)

    # Create job in Databricks
    job_id = dbx_create_job(app_config)
    logger.info(f"Job id : {job_id}")

    # Submit job and get run ID
    job_run_id = db_submit_job(job_id)
    logger.info(f"run id: {job_run_id}")

    # Wait for job to complete and get status
    (pending_time, status) = wait_for_job(job_run_id, app_config)

    # Retrieve Spark logs
    spark_log = get_spark_logs(job_run_id, app_config)

    # Log error trace if present
    if 'error_trace' in spark_log:
        logger.info(spark_log['error_trace'])
    else:
        logger.info("Didn't find any error stack trace in the databricks output logs")

    # Analyze logs for final status
    spark_status = analyze_log(spark_log)

    # Exit with appropriate code
    exit_code(status, spark_status)

    # Clean up temporary directory
    cleanup_tmp_dir()

def analyze_log(spark_log):
    if 'ERROR' in spark_log or 'Exception' in spark_log or 'FAILURE' in spark_log:
        return 'FAILED'
    else:
        return 'SUCCESS'

def exit_code(status, job_status):
    logger.info(f'status: {status}')
    logger.info(f'job status: {job_status}')
    if status != "SUCCESS" or job_status != "SUCCESS":
        logger.info("job is failing")
        sys.exit(1)

def is_safe_path(base_path, target_path):
    """ Validates that the target path is within the base path to prevent directory traversal. """
    # Resolve absolute paths
    base_path = os.path.abspath(base_path)
    target_path = os.path.abspath(target_path)
    # Ensure the target path starts with the base path
    return os.path.commonpath([base_path]) == os.path.commonpath([base_path, target_path])

def db_submit_job(job_id):
    try:
        submit_job_command = f"databricks jobs run-now --job-id {job_id} --version 2.1"
        logger.info(submit_job_command)
        command_process = subprocess.Popen(submit_job_command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, shell=True, close_fds=True)
        process_out, process_err = command_process.communicate()
        logger.info("Job run output %s", process_out)
        logger.info("Job run output error %s", process_err)
        if process_out is not None:
            token_metadata = process_out.decode("UTF8")
            json_response = json.loads(token_metadata)
            run_id = json_response["run_id"]
        else:
            raise ValueError("No output from job run command")
    except Exception as e:
        logger.error(f"Failed to run job: {e}")
        return e
    return run_id

def wait_for_job(run_id, app_config):
    pending_time = datetime(1999, 1, 1)
    status = ""
    job_started = False
    logger.info("Waiting for Databricks Job ...")
    while True:
        life_cycle = get_life_cycle(run_id, app_config)
        logger.info(f"Current life cycle state: {life_cycle}")
        if life_cycle == "RUNNING" and not job_started:
            pending_time = datetime.now()
            job_started = True
        if life_cycle == "TERMINATED":
            status = get_job_status(run_id, app_config)
            break
        elif life_cycle in ("SKIPPED", "INTERNAL_ERROR"):
            status = life_cycle
            break
        time.sleep(30)
    logger.info("Job Completed")
    return (pending_time, status)

def is_safe_path(base_path, target_path):
    base_path = os.path.abspath(base_path)
    target_path = os.path.abspath(target_path)
    return os.path.commonpath([base_path]) == os.path.commonpath([base_path, target_path])

def write_json(job_name, job_cluster_specs, jar_path, main_class_name, profile_env, cluster_id, run_type, app_config, parameters: str):
    data = {}
    global filename
    success_mail_id = app_config.success_mail_id if os.environ['SUCCESS_MAIL_ID'] else ""
    failure_mail_id = app_config.failure_mail_id if os.environ['FAILED_MAIL_ID'] else ""
    data['name'] = job_name
    data['email_notifications'] = {
        'on_success': [success_mail_id],
        'on_failure': [failure_mail_id]
    }
    data['max_retries'] = 1
    data['access_control_list'] = app_config.job_acl

    tasks = []
    jar_task = {
        'task_key': 'run_jar',
        'libraries': [{'jar': jar_path}],
        'spark_jar_task': {
            'main_class_name': main_class_name,
            'parameters': str(parameters)
        }
    }

    parameters = json.loads(jar_task["spark_jar_task"]["parameters"])
    now = datetime.now()
    parameters["application_parameter"]["start-date"] = str(now.date())
    parameters["application_parameter"]["databricks-job-start-time"] = int(now.timestamp() * 1000)
    jar_task["spark_jar_task"]["parameters"] = json.dumps(parameters, indent=4)

    if run_type != "build":
        job_cluster_specs_no_spark_conf = dict(job_cluster_specs)
        spark_conf_value = job_cluster_specs_no_spark_conf['new_cluster'].pop('spark_conf', None)
        job_clusters = [{
            'job_cluster_key': 'main_cluster',
            **job_cluster_specs_no_spark_conf['new_cluster'],
            'spark_conf': {
                "spark.driver.extraJavaOptions": f"-Dspring.profiles.active={profile_env}",
                "spark.executor.extraJavaOptions": f"-Dspring.profiles.active={profile_env}"
            },
            **spark_conf_value
        }]
        jar_task['job_cluster_key'] = 'main_cluster'
        tasks.append(jar_task)
        data['job_clusters'] = job_clusters
        jar_task['existing_cluster_id'] = cluster_id

    notebook_task = {
        'task_key': 'run_notebook',
        'depends_on': [{'task_key': 'run_jar'}],
        'notebook_task': {
            'notebook_path': app_config.copy_logs_notebook_path
        }
    }
    notebook_task['job_cluster_key'] = 'main_cluster' if run_type != "build" else cluster_id
    tasks.append(notebook_task)
    data['tasks'] = tasks

    logger.info(f"json data:\n{json.dumps(data, indent=4)}")
    current_time = datetime.now().strftime("%Y%m%d_%H%M%S")
    filename = f"{job_name}_{current_time}.json"

    os.makedirs(tmppath, exist_ok=True)
    file_path = os.path.join(tmppath, filename)
    if not is_safe_path(tmppath, file_path):
        raise ValueError("Invalid filename or path traversal detected")
    with open(file_path, 'w', encoding='utf-8') as outfile:
        json.dump(data, outfile, ensure_ascii=False, indent=4)


def sanitize_path(path):
    return re.sub(r'[^a-zA-Z0-9_\-/]', '', path)

def get_access_token_file(access_token_path, access_token_lock):
    lock = FileLock(access_token_lock)
    data = ''
    lock.acquire()
    try:
        with open(access_token_path) as json_file:
            data = json.load(json_file)
    except ValueError as e:
        logger.error(f"Failed to get access token file: {e}")
        raise ValueError(f"Failed to retrieve access token from file: {sys.stdout}")
    finally:
        lock.release()
    return data

def get_access_token(app_config):
    access_data = {}
    safe_tmppath = sanitize_path(tmppath)
    access_token_path = os.path.join(safe_tmppath, 'access_token.json')
    access_token_lock = os.path.join(safe_tmppath, 'access_token.json.lock')
    if os.path.exists(access_token_path):
        access_data = get_access_token_file(access_token_path, access_token_lock)
        if token_expired(access_data):
            logger.info('token has expired')
            (out, err) = azure_login(app_config)
            return get_access_from_dbx(out, err)
        else:
            (out, err) = azure_login(app_config)
            return get_access_from_dbx(out, err)
    return access_data.get("accessToken")

def get_access_from_dbx(process_out, process_err):
    logger.info("process_out %s", process_out.decode("UTF8"))
    logger.info("process_error %s", process_err)

    access_token = ''
    access_token_path = os.path.join(tmppath, 'access_token.json')
    access_token_lock = os.path.join(tmppath, 'access_token.json.lock')
    lock = FileLock(access_token_lock)
    lock.acquire()
    try:
        if process_out is not None:
            # Extract token metadata from CLI output
            token_metadata = process_out.decode("UTF8").split("\n")[1]
            token_metadata = json.loads("{" + token_metadata["accessToken"] + "}")

            # Write token metadata to file
            with open(access_token_path, 'w', encoding='utf-8') as outfile:
                json.dump(token_metadata, outfile, ensure_ascii=False, indent=4)
    except ValueError as e:
        logger.error(f"Failed to get access from dbx: {e}")
        raise ValueError(f"Failed to retrieve access token from azure: {sys.stdout}")
    finally:
        lock.release()
    return access_token

def token_expired(access_file):
    return datetime.strptime(
        str(access_file['expiresOn']).split(".")[0],
        '%Y-%m-%d %H:%M:%S'
    ) <= datetime.now()

def azure_login(app_config):
    logger.info("logging in")
    scv = SecureCredentialsVault()
    password = scv.tell_key(
        namespace=app_config.scv_namespace,
        key_name=app_config.scv_key
    )
    try:
        azure_login_command = (
            f'az login --allow-no-subscriptions '
            f'--service-principal --tenant {app_config.tenant} '
            f'-u {app_config.dbx_user} -p {password}'
        )
        token_command = (
            f'az account get-access-token --resource "{app_config.cluster_id}"'
        )
        command_process = subprocess.Popen(
            f"{azure_login_command}; {token_command}",
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            shell=True,
            close_fds=True,
        )
    except ValueError as e:
        logger.error(f"Failed to azure login: {e}")
        raise ValueError("Failed to login into Azure")

    output, errors = command_process.communicate()
    logger.info("output of azure login: %s", output)
    logger.info("error of azure login: %s", errors)
    return (output, errors)

def auth_dbx(app_config):
     access_token = get_access_token(app_config)
     connect_databricks(access_token, app_config)

def connect_databricks(access_token, app_config):
    os.environ['DATABRICKS_AAD_TOKEN'] = access_token
    os.environ['DATABRICKS_CONFIG_FILE'] = tmppath + ".databrickscfg"

    dbx_host = app_config.dbx_host
    databricks_config = (
        f"databricks configure --aad-token "
        f"--host {dbx_host} --jobs-api-version 2.1"
    )

    process = subprocess.Popen(databricks_config.split())
    process.wait()

#@retry(ValueError, tries=10, delay=5)
def db_submit_job(job_id):
    try:
        submit_job_command = (
            f"databricks jobs run-now --job-id {job_id} --version 2.1"
        )
        logger.info(submit_job_command)

        command_process = subprocess.Popen(
            submit_job_command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            shell=True,
            close_fds=True,
        )
        process_out, process_err = command_process.communicate()

        logger.info("Job run output %s", process_out)
        logger.info("Job run output error %s", process_err)

        if process_out is not None:
            token_metadata = process_out.decode("UTF8")
            json_response = json.loads(token_metadata)
            run_id = json_response["run_id"]
        else:
            raise ValueError("No output from job run command")
    except Exception as e:
        logger.error(f"Failed to run job: {e}")
        return e

    return run_id

def dbx_create_job(app_config):
    try:
        auth_dbx(app_config)
        json_file = os.path.join(tmppath, filename)
        logger.info(f'creating databricks job with json file: {json_file}')
        create_job_from_json = f'databricks jobs create --json-file {json_file} --version 2.1'
        command_process1 = subprocess.Popen(create_job_from_json, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, shell=True, close_fds=True)
        (process_out1, process_err1) = command_process1.communicate()
        logger.info(f'Job create output error: {process_err1}')
        logger.info(f'Job create output: {process_out1}')
        if process_out1 is not None:
            token_metadata = process_out1.decode("UTF8")
            json_response = json.loads(token_metadata)
            logger.info("token metadata from create job json function %s", json_response)
        else:
            raise ValueError("No output from job creation command")
    except Exception as e:
        logger.error(f'Failed to create job: {e}')
        return e
    return json_response["job_id"]

def db_submit_job(job_id):
    try:
        submit_job_command = f"databricks jobs run-now --job-id {job_id} --version 2.1"
        logger.info(submit_job_command)
        command_process = subprocess.Popen(submit_job_command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, shell=True, close_fds=True)
        process_out, process_err = command_process.communicate()
        logger.info("Job run output %s", process_out)
        logger.info("Job run output error %s", process_err)
        if process_out is not None:
            token_metadata = process_out.decode("UTF8")
            json_response = json.loads(token_metadata)
            run_id = json_response["run_id"]
        else:
            raise ValueError("No output from job run command")
    except Exception as e:
        logger.error(f"Failed to run job: {e}")
        return e
    return run_id

def wait_for_job(run_id, app_config):
    pending_time = datetime(1999, 1, 1)
    status = ""
    job_started = False
    logger.info("Waiting for Databricks Job ...")
    while True:
        life_cycle = get_life_cycle(run_id, app_config)
        logger.info(f"Current life cycle state: {life_cycle}")
        if life_cycle == "RUNNING" and not job_started:
            pending_time = datetime.now()
            job_started = True
        if life_cycle == "TERMINATED":
            status = get_job_status(run_id, app_config)
            break
        elif life_cycle in ("SKIPPED", "INTERNAL_ERROR"):
            status = life_cycle
            break
        time.sleep(30)
    logger.info("Job Completed")
    return (pending_time, status)

def get_job_status(run_id, app_config):
    result_state = ''
    (process_out, process_err) = get_run_details(run_id, app_config)
    try:
        if process_out is not None:
            token_metadata = json.loads(process_out.decode("UTF8"))
            result_state = token_metadata["state"]["result_state"]
    except ValueError as e:
        logger.error(f"Failed to get job status: {e}")
        return ValueError("failed to find result_state")
    return result_state

def get_run_details(run_id, app_config):
    try:
        auth_dbx(app_config)
        get_run_id_command = f'databricks runs get --run-id {run_id} --version 2.1'
        command_process = subprocess.Popen(
            get_run_id_command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            shell=True,
            close_fds=True,
        )
        process_out, process_err = command_process.communicate()
        return process_out, process_err
    except Exception as e:
        logger.error(f"Failed to get run details: {e}")
        return None, None

def get_job_status(run_id, app_config):
    result_state = ''
    (process_out, process_err) = get_run_details(run_id, app_config)
    try:
        if process_out is not None:
            token_metadata = json.loads(process_out.decode("UTF8"))
            result_state = token_metadata["state"]["result_state"]
    except ValueError as e:
        logger.error(f"Failed to get job status: {e}")
        return ValueError("failed to find result_state")
    return result_state

def init_dbx(app_config):
    # Configure Databricks CLI with AAD token and host
    os.environ['DATABRICKS_AAD_TOKEN'] = get_access_token(app_config)
    os.environ['DATABRICKS_CONFIG_FILE'] = tmppath + ".databrickscfg"

    dbx_host = app_config.dbx_host
    databricks_config = (
        f"databricks configure --aad-token "
        f"--host {dbx_host} --jobs-api-version 2.1"
    )

    try:
        process = subprocess.Popen(databricks_config.split())
        process.wait()
        logger.info("Databricks CLI initialized successfully.")
    except Exception as e:
        logger.error(f"Failed to initialize Databricks CLI: {e}")
        raise

def get_life_cycle(run_id, app_config):
    init_dbx(app_config)
    get_run_id_command = f'databricks runs get --run-id {run_id} --version 2.1'
    command_process = subprocess.Popen(
        get_run_id_command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        shell=True,
        close_fds=True,
    )
    (process_out, process_err) = command_process.communicate()
    if process_out is not None:
        response_json = json.loads(process_out.decode("UTF8"))
        try:
            life_cycle_state = response_json["state"]["life_cycle_state"]
        except Exception as e:
            logger.error(f"Failed to find lifecycle: {e}")
            return None
        return life_cycle_state

def cleanup_tmp_dir():
    try:
        if os.path.exists(tmppath):
            shutil.rmtree(tmppath)
            logger.info(f"Temporary directory {tmppath} deleted successfully.")
    except Exception as e:
        logger.error(f"Failed to delete temporary directory {tmppath}: {e}")

def get_spark_logs(run_id, app_config):
    get_run_command = f'databricks runs get --run-id {run_id} --version 2.1'
    command_process = subprocess.Popen(
        get_run_command,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        shell=True,
        close_fds=True,
    )
    (process_out, process_err) = command_process.communicate()
    try:
        if process_out is not None:
            logger.info(f'logs: {process_out.decode("UTF8")}')
            output = json.loads(process_out.decode("UTF8"))
            task_run_id = output['tasks'][0]['run_id']
            cluster_id = output['tasks'][0]['cluster_instance']['cluster_id']
        else:
            logger.info("No output from databricks runs get command.")
            return None
    except Exception as e:
        logger.error(f"Failed to get logs: {e}")
        return None

    if task_run_id:
        date_str = datetime.now().strftime("%d-%m-%y")
        timestamp = datetime.now().strftime("%H_%M_%S")
        directory_path = f"{settings.NAS_LOGS_PATH}/{app_config.env}/ale_logs/{app_config.job_name}/{date_str}/{timestamp}"
        os.makedirs(directory_path, exist_ok=True)
        azcopy_download_logs(
            app_config.env,
            app_config.root_node,
            f"{app_config.ale_datacontainer_path}/{cluster_id}/logs",
            directory_path,
            app_config.cpk_encryption_key,
            app_config.cpk_encryption_key_sha256
        )

        get_output_command = f'databricks runs get-output --run-id {task_run_id} --version 2.1'
        command_process = subprocess.Popen(
            get_output_command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            shell=True,
            close_fds=True,
        )
        (process_out, process_err) = command_process.communicate()
        try:
            if process_out is not None:
                logger.info(f'logs: {process_out.decode("UTF8")}')
                token_metadata = json.loads(process_out.decode("UTF8"))
                return token_metadata
            else:
                logger.info("No output from databricks runs get-output command.")
                return None
        except Exception as e:
            logger.error(f"Failed to get logs: {e}")
            return None


