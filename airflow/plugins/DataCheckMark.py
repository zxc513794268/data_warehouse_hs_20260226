import datetime
from builtins import str
import dill
import inspect
import os
import pickle
import subprocess
import sys
import types
from builtins import str
from past.builtins import basestring
from airflow.hooks.mysql_hook import MySqlHook
from airflow.hooks.postgres_hook import PostgresHook
from airflow.exceptions import AirflowException
from airflow.models import BaseOperator, SkipMixin
from airflow.utils.decorators import apply_defaults
from airflow.utils.file import TemporaryDirectory
from textwrap import dedent
from airflow.exceptions import AirflowException
from airflow.plugins_manager import AirflowPlugin
from airflow.models import Variable
from utils.data_alarm_agg import AlarmConf, alarm


class DataCheckOperator(BaseOperator):
    """
    """

    @apply_defaults
    def __init__(
            self,
            dag_table_dict=None,
            dag_db_table_dict=None,
            conn_id=None,
            data_date_type='T1',
            database_type=None,
            data_date=None,
            group_name=None,
            *args, **kwargs):
        super(DataCheckOperator, self).__init__(*args, **kwargs)
        self.dag_table_dict = dag_table_dict
        self.dag_db_table_dict = dag_db_table_dict
        self.conn_id = conn_id
        self.data_date_type = data_date_type
        self.database_type = database_type
        self.data_date = data_date
        self.group_name = group_name
        self.hook = None

    def handler_close(self, message=None):
        if message:
            raise AirflowException(message)

    def set_hook(self):
        if self.database_type == 'mysql':
            self.hook = MySqlHook(mysql_conn_id=self.conn_id)
        elif self.database_type == 'postgres':
            self.hook = PostgresHook(postgres_conn_id=self.conn_id)
        else:
            self.handler_close('Disallowed database types: %s' % self.database_type)

    def execute_query(self, query_sql):
        with self.hook.get_cursor() as cur:
            cur.execute(query_sql)
            result = cur.fetchall()
            # 将结果转换为 list[dict] 形式
            column_names = [desc[0] for desc in cur.description]
            result_list = []
            for row in result:
                row_dict = dict(zip(column_names, row))
                result_list.append(row_dict)
            return result_list

    # 参数校验
    def check_params(self):
        # 打印所有参数
        print(
            f'当前参数task_id:{self.task_id}, conn_id:{self.conn_id}, database_type:{self.database_type}, dag_table_dict:{self.dag_table_dict}, dag_db_table_dict:{self.dag_db_table_dict}, group_name:{self.group_name}')
        if self.task_id is None or self.task_id == '':
            self.handler_close('task_id is None')
        if self.conn_id is None or self.conn_id == '':
            self.handler_close('conn_id is None')
        if self.database_type is None or self.database_type == '':
            self.handler_close('database_type is None')
        if self.dag_table_dict is None and self.dag_db_table_dict is None:
            self.handler_close('dag_table_dict and dag_db_table_dict is None')
        if self.group_name is None or self.group_name == '':
            self.handler_close('group_name is None')

    def check_mark(self, context):
        self.check_params()
        print('data_date_type:', self.data_date_type)
        self.data_date = context['next_ds'] if self.data_date_type == 'T0' else context['ds']
        print('data_date:', self.data_date)
        filer_sqls = []
        print(self.dag_table_dict)
        if self.dag_table_dict is not None:
            for dag, tables in self.dag_table_dict.items():
                tables_str = "','".join(tables)
                filer_sqls.append(f"(monitor_dag='{dag}' and db_type='hive' and table_name in ('{tables_str}'))")
        if self.dag_db_table_dict is not None:
            for db_type, dag_tb in self.dag_db_table_dict.items():
                for dag, tables in dag_tb.items():
                    tables_str = "','".join(tables)
                    filer_sqls.append(f"(monitor_dag='{dag}' and db_type='{db_type}' and table_name in ('{tables_str}'))")
        filter_str = ' or '.join(filer_sqls)
        conf_sql = f'''
        SELECT db_type,file_name,rules_desc,data_type,feishu_on_normal,alarm_recipients,style_confs
        FROM data_quality_monitor_config
        WHERE ({filter_str});
        '''
        print('查询监控规则sql:', conf_sql)
        log_success_sql = f'''
       SELECT
               db_type
             , file_name
             , alarm_flag_col
             , is_except AS is_except
        FROM sys_data_quality_monitor_log t1
                 JOIN (SELECT MAX(id) AS id_max
                       FROM sys_data_quality_monitor_log
                       WHERE ({filter_str})
                         AND data_date = '{self.data_date}'
                       GROUP BY db_type,file_name,alarm_flag_col) t2
                      ON t1.id = t2.id_max
        WHERE is_except = 0
        '''
        print('log_success_sql:', log_success_sql)
        conf_result = self.execute_query(conf_sql)
        print('监控规则：', conf_result)
        # 如果没有配置监控规则，直接返回
        if len(conf_result) == 0:
            self.handler_close("没有查询到监控规则!!!")
        # db_type+file_name+alarm_flag_col 做key
        rule_conf_flat_dict = {}
        data_type = conf_result[0]['data_type']  # 数据类型，如：结单、发票
        feishu_on_normal = conf_result[0]['feishu_on_normal']  # 数据类型，如：结单、发票
        alarm_recipients = conf_result[0]['alarm_recipients']
        style_conf_list = eval(conf_result[0]['style_confs'])
        for i in range(len(conf_result)):
            rules_desc = eval(conf_result[i]['rules_desc'])
            for rule_desc in rules_desc:
                key = conf_result[i]['db_type'] + '#' + conf_result[i]['file_name'] + '#' + rule_desc['alarm_flag_col']
                rule_conf_flat_dict[key] = rule_desc
        print('conf_flat_dict:', rule_conf_flat_dict)
        pass_rule_log_result = self.execute_query(log_success_sql)
        print('检测通过规则:', pass_rule_log_result)
        success_rules = []
        for i in range(len(pass_rule_log_result)):
            success_rules.append(
                pass_rule_log_result[i]['db_type'] + '#' + pass_rule_log_result[i]['file_name'] + '#' + pass_rule_log_result[i]['alarm_flag_col'])
        print('success_rules:', success_rules)
        # 还未检测通过的规则
        not_pass_rule_keys = [x for x in rule_conf_flat_dict.keys() if x not in success_rules]
        print('not_pass_rule_keys:', not_pass_rule_keys)
        curr_env = Variable.get('curr_env')
        if len(not_pass_rule_keys) > 0:
            for key in not_pass_rule_keys:
                rule_desc = rule_conf_flat_dict[key]
                print(f'还未检测通过的规则明细：{key},rule_desc:{rule_desc}')
            alarm_flag = 1
            alarm_conf = AlarmConf(curr_env, self.data_date, data_type, alarm_recipients, alarm_flag,
                                   style_conf_list)
            alarm(alarm_conf, self.group_name)
            self.handler_close("未检测通过的规则字段:%s" % not_pass_rule_keys)
        else:
            print("所有规则检测通过")
            if feishu_on_normal == 1:
                alarm_flag = 0
                alarm_conf = AlarmConf(curr_env, self.data_date, data_type, alarm_recipients, alarm_flag,
                                       style_conf_list)
                alarm(alarm_conf, self.group_name)

    def execute_callable(self, context):
        return self.check_mark(context)

    def execute(self, context):
        self.set_hook()
        return_value = self.execute_callable(context)
        self.log.info("Done. Returned value was: %s", return_value)
        return return_value


class CheckMark(AirflowPlugin):
    name = 'datacheck'
    operators = [DataCheckOperator, ]
