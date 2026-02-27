"""
@author:   junpeng.quan
@time:     2023/2/9 16:29
@version:  1.0.0
@desc:     airflow回调函数工具类
@modify:
"""
import datetime

from airflow.hooks.mysql_hook import MySqlHook
from airflow.models import Variable


class LogParams:
    def __init__(self, job_log_table, dag_name, task_name, duration, start_date, end_date, dag_type, execution_date,
                 execution_date_next):
        self.job_log_table = job_log_table
        self.dag_name = dag_name
        self.task_name = task_name
        self.duration = duration
        self.start_date = start_date
        self.end_date = end_date
        self.dag_type = dag_type
        self.execution_date = execution_date
        self.execution_date_next = execution_date_next

    def __str__(self):
        return f'job_log_table:{self.job_log_table},dag_name:{self.dag_name},task_name:{self.task_name},duration:{self.duration},start_date:{self.start_date},end_date:{self.end_date},dag_type:{self.dag_type},execution_date:{self.execution_date},execution_date_next:{self.execution_date_next}'


def init_params(context):
    # 获取变量
    job_log_table = Variable.get("job_log_table")
    curr_env = Variable.get("curr_env")
    print(f'job_log_table:{job_log_table}')
    print(f'curr_env:{curr_env}')
    # 任务成功插入标识
    dag_name = context['task_instance'].dag_id
    task_name = context['task_instance'].task_id
    duration = '%s' % context['task_instance'].duration
    start_date = context['task_instance'].start_date
    end_date = context['task_instance'].end_date
    dag_type = curr_env
    execution_date = context['execution_date'].strftime('%Y-%m-%d')
    execution_date_next = (context['execution_date'] + datetime.timedelta(days=1)).strftime('%Y-%m-%d')
    logParams = LogParams(job_log_table, dag_name, task_name, duration, start_date, end_date, dag_type, execution_date,
                          execution_date_next)
    print(f"logParams:{logParams}")
    return logParams


def insert_job_log(sql, params: LogParams):
    hook = MySqlHook(mysql_conn_id='airflow_db')
    hook.run(sql)
    print("Marking insert task  as SUCCESS.dag_id=%s,task_id=%s" % (params.dag_name, params.task_name))


def success_callback(context):
    params = init_params(context)
    data_date = params.execution_date
    # 增加一天
    sql = '''insert into  {job_log_table}(dag_name,task_name,execution_date,data_date,start_date,duration,dag_type)values('{dag_name}','{task_name}','{execution_date}','{data_date}','{start_date}','{duration}','{dag_type}') '''.format(
        job_log_table=params.job_log_table, dag_name=params.dag_name, task_name=params.task_name,
        execution_date=params.execution_date,
        data_date=data_date, start_date=params.start_date, duration=params.duration, dag_type=params.dag_type)
    print(sql)
    insert_job_log(sql, params)


def success_callback_t0(context):
    params = init_params(context)
    data_date = params.execution_date_next
    # 增加一天
    sql = '''insert into  {job_log_table}(dag_name,task_name,execution_date,data_date,start_date,duration,dag_type)values('{dag_name}','{task_name}','{execution_date}','{data_date}','{start_date}','{duration}','{dag_type}') '''.format(
        job_log_table=params.job_log_table, dag_name=params.dag_name, task_name=params.task_name,
        execution_date=params.execution_date,
        data_date=data_date, start_date=params.start_date, duration=params.duration, dag_type=params.dag_type)
    print(sql)
    insert_job_log(sql, params)
