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


class TableCheckOperator(BaseOperator):
    """
    """
    template_fields = ('table', 'init_date')
    ui_color = '#FFC9BC'

    @apply_defaults
    def __init__(
            self,
            table=None,
            conn_id=None,
            type_id=1,
            check_type=0,
            dag_type='uat',
            init_date='{{ ds }}',
            database_type=None,
            *args, **kwargs):
        super(TableCheckOperator, self).__init__(*args, **kwargs)
        self.table = table or []
        self.conn_id = conn_id
        self.type_id = type_id
        self.check_type = check_type
        self.dag_type = dag_type
        self.database_type = database_type
        self.init_date = init_date
        self.hook = None
        self.table_name = Variable.get("job_log_table")

    def handler_close(self, message=None):
        if message:
            raise AirflowException(message)

    def set_hook(self):
        self.hook = MySqlHook(mysql_conn_id=self.conn_id)
        if self.database_type == 'mysql':
            self.hook = MySqlHook(mysql_conn_id=self.conn_id)
        elif self.database_type == 'postgres':
            self.hook = PostgresHook(postgres_conn_id=self.conn_id)
        else:
            self.handler_close('Disallowed database types: %s' % self.database_type)

    def check_mark(self):
        sql = ''
        if not isinstance(self.table, tuple):
            self.table = tuple(self.table)
        print(self.table)
        # self.table 重复项
        if len(self.table) != len(set(self.table)):
            print('The check table has duplicate items:', set([x for x in self.table if self.table.count(x) > 1]))
            self.handler_close('The check table has duplicate items')
        if self.check_type == 0:
            filter_str = f" execution_date='{self.init_date}' and data_date='{self.init_date}' "
        else:
            next_date = (datetime.datetime.strptime(self.init_date, '%Y-%m-%d') + datetime.timedelta(days=1)).strftime('%Y-%m-%d')
            filter_str = f" execution_date='{self.init_date}' and data_date='{next_date}' "
        print('filter_str:', filter_str)
        sql = ''' select distinct task_name from  {table}  where {filter_str} and  task_name in ('{tablename}') '''.format(
            filter_str=filter_str, table=self.table_name, tablename="','".join(self.table))
        print('查询已完成任务sql:', sql)
        hook = self.hook
        success_tables = []
        with hook.get_cursor() as cur:
            cur.execute(sql)
            result = cur.fetchall()
        print(f'查询已完成任务数:{len(result)}，结果:', result)
        if result:
            for i in range(len(result)):
                for j in range(len(result[i])):
                    success_tables.append(result[i][j])
            if len(success_tables) == len(self.table):
                print("Check the table mark successfully")
            else:
                diff = [x for x in self.table if x not in success_tables]
                self.handler_close("Check the table mark not exist:%s" % diff)
        else:
            self.handler_close("Check the table mark sql error:%s" % sql)

    def execute_callable(self):
        return self.check_mark()

    def execute(self, context):
        self.set_hook()
        return_value = self.execute_callable()
        self.log.info("Done. Returned value was: %s", return_value)
        return return_value


class CheckMark(AirflowPlugin):
    name = 'checkmark'
    operators = [TableCheckOperator, ]
