"""Bootstrap the internal DolphinScheduler 3.2.2 Spark workflow."""

import datetime
import json
import os
import pathlib
import secrets
import sys
import time
import urllib.error
import urllib.parse
import urllib.request


BASE = os.environ['DOLPHIN_URL'].rstrip('/')
ROOT = pathlib.Path('/work')
CONFIG = ROOT / 'scheduler.json'
PROJECT = 'data_agent_warehouse'
WORKFLOW = 'warehouse_spark_runner'
TENANT = 'warehouse'
UID = 10001


class SchedulerError(RuntimeError):
    pass


def call(path, form=None, query=None, auth=None):
    url = BASE + path
    if query:
        url += '?' + urllib.parse.urlencode(query)
    req = urllib.request.Request(
        url, None if form is None else urllib.parse.urlencode(form).encode(),
        dict(auth or {}), method='GET' if form is None else 'POST',
    )
    try:
        with urllib.request.urlopen(req, timeout=12) as response:
            payload = json.load(response)
    except (urllib.error.URLError, ValueError) as error:
        raise SchedulerError(f'{path} 请求失败 ({error.__class__.__name__})') from None
    if str(payload.get('code')) != '0':
        code = payload.get('code')
        raise SchedulerError(f'{path} 返回失败代码 {code if isinstance(code, int) else "unknown"}')
    return payload.get('data')


def login(password):
    data = call('/login', {'userName': 'admin', 'userPassword': password})
    session = data['sessionId']
    return {'sessionId': session, 'Cookie': 'sessionId=' + session}


def page(path, key, value=None, auth=None):
    for number in range(1, 101):
        data = call(path, query={'pageNo': number, 'pageSize': 100}, auth=auth) or {}
        records = data if isinstance(data, list) else data.get('totalList') or []
        matching = next((item for item in records if item.get(key) == value), None)
        if matching or isinstance(data, list) or number >= int(data.get('totalPage') or 1):
            return matching
    raise SchedulerError(f'{path} 超出初始化的分页扫描范围')


def create_workflow(project, auth):
    task_path = f'/projects/{project}/task-definition/gen-task-codes'
    task_code = int(call(task_path, query={'genNum': 1}, auth=auth)[0])
    task = {
        'code': task_code,
        'version': 1,
        'name': 'spark_submit',
        'description': 'Execute the immutable warehouse manifest with Spark',
        'taskType': 'SHELL',
        'taskParams': {
            'rawScript': 'exec /opt/warehouse/run-warehouse.sh "${run_id}"',
            'localParams': [],
            'resourceList': [],
        },
        'flag': 'YES',
        'isCache': 'NO',
        'taskPriority': 'MEDIUM',
        'workerGroup': 'default',
        'environmentCode': -1,
        'failRetryTimes': 0,
        'failRetryInterval': 1,
        'timeoutFlag': 'OPEN',
        'timeoutNotifyStrategy': 'FAILED',
        'timeout': 60,
        'delayTime': 0,
        'cpuQuota': -1,
        'memoryMax': -1,
        'taskExecuteType': 'BATCH',
        'taskGroupId': 0,
        'taskGroupPriority': 0,
    }
    relation = {
        'name': '', 'preTaskCode': 0, 'preTaskVersion': 0,
        'postTaskCode': task_code, 'postTaskVersion': 1,
        'conditionType': 'NONE', 'conditionParams': {},
    }
    path = f'/projects/{project}/process-definition'
    call(path, {
        'name': WORKFLOW,
        'description': 'Runs one versioned warehouse manifest per platform run identifier',
        'globalParams': json.dumps([{'prop': 'run_id', 'direct': 'IN', 'type': 'VARCHAR', 'value': ''}]),
        'locations': json.dumps([{'taskCode': task_code, 'x': 120, 'y': 150}]),
        'timeout': 65,
        'taskRelationJson': json.dumps([relation]),
        'taskDefinitionJson': json.dumps([task]),
        'executionType': 'PARALLEL',
    }, auth=auth)
    workflow = page(path, 'name', WORKFLOW, auth)
    if not workflow:
        raise SchedulerError('已经提交工作流定义，但按名称回读失败')
    return workflow


def write_config(config):
    staging = CONFIG.with_suffix('.pending')
    with staging.open('w', encoding='utf-8') as output:
        json.dump(config, output)
        os.fchmod(output.fileno(), 0o600)
        os.fchown(output.fileno(), UID, UID)
        output.flush()
        os.fsync(output.fileno())
    staging.replace(CONFIG)


def main():
    os.umask(0o077)
    ROOT.mkdir(exist_ok=True)
    os.chown(ROOT, UID, UID)
    ROOT.chmod(0o700)
    for name in ('runs', 'uploads', 'spark-tmp'):
        directory = ROOT / name
        directory.mkdir(exist_ok=True)
        os.chown(directory, UID, UID)
        directory.chmod(0o700)
    marker = pathlib.Path('/scheduler-state/.initialized')
    if CONFIG.is_file():
        config = json.loads(CONFIG.read_text(encoding='utf-8'))
        try:
            existing = call(f"/projects/{int(config['projectCode'])}/process-definition/{int(config['processDefinitionCode'])}",
                            auth={'token': config['token']})
            if existing:
                marker.touch()
                print('DolphinScheduler workflow and token verified')
                return
        except (KeyError, ValueError, SchedulerError):
            pass

    password = os.environ['DOLPHIN_ADMIN_PASSWORD']
    if not 12 <= len(password) <= 20 or password == 'dolphinscheduler123':
        raise SchedulerError('DOLPHIN_ADMIN_PASSWORD 必须是 12–20 字符的独立密码')
    auth = None
    rotate = False
    for _ in range(20):
        try:
            auth = login(password)
            break
        except SchedulerError:
            try:
                auth = login('dolphinscheduler123')
                rotate = True
                break
            except SchedulerError:
                time.sleep(2)
    if auth is None:
        raise SchedulerError('DolphinScheduler 登录失败，检查部署密码')
    user = call('/users/get-user-info', auth=auth)
    tenant = next((row for row in call('/tenants/list', auth=auth) if row.get('tenantCode') == TENANT), None)
    if not tenant:
        tenant = call('/tenants', {'tenantCode': TENANT, 'queueId': 0, 'description': 'Warehouse Spark worker'}, auth=auth)
    if rotate:
        call('/users/update', {
            'id': user['id'], 'userName': 'admin', 'userPassword': password,
            'email': user.get('email') or 'warehouse@example.invalid', 'tenantId': tenant['id'], 'state': 1,
        }, auth=auth)
        auth = login(password)

    project = page('/projects', 'name', PROJECT, auth)
    if not project:
        call('/projects', {'projectName': PROJECT, 'description': 'Warehouse platform runs'}, auth=auth)
        project = page('/projects', 'name', PROJECT, auth)
    if not project:
        raise SchedulerError('DolphinScheduler 项目创建后无法回读')
    project_code = int(project['code'])
    workflow = page(f'/projects/{project_code}/process-definition', 'name', WORKFLOW, auth)
    if not workflow:
        workflow = create_workflow(project_code, auth)
    workflow_code = int(workflow['code'])
    if workflow.get('releaseState') != 'ONLINE':
        call(f'/projects/{project_code}/process-definition/{workflow_code}/release', {'releaseState': 'ONLINE'}, auth=auth)

    token = secrets.token_hex(16)
    expires = datetime.datetime.now(datetime.timezone.utc) + datetime.timedelta(days=365)
    token_result = call('/access-tokens', {
        'userId': user['id'], 'expireTime': expires.strftime('%Y-%m-%d %H:%M:%S'), 'token': token,
    }, auth=auth)
    if isinstance(token_result, dict):
        token = token_result.get('token') or token
    call(f'/projects/{project_code}/process-definition/{workflow_code}', auth={'token': token})
    write_config({'projectCode': project_code, 'processDefinitionCode': workflow_code, 'token': token})
    marker.touch()
    print(f'DolphinScheduler initialized project={project_code} workflow={workflow_code}')


if __name__ == '__main__':
    try:
        main()
    except (SchedulerError, OSError, ValueError, KeyError) as error:
        print(f'Warehouse scheduler initialization failed: {error}', file=sys.stderr)
        sys.exit(1)
