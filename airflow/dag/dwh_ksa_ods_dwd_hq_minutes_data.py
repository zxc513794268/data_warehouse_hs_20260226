from airflow import DAG
from datetime import datetime, timedelta
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.operators.dummy_operator import DummyOperator
from airflow.sensors.external_task_sensor import ExternalTaskMarker, ExternalTaskSensor
import os
from utils.callback import success_callback

# 需修改变量-start
sqoop_script_dir = Variable.get("sqoop_script")
dwd_script_dir = Variable.get("dwd_script")
sync_type = Variable.get("sync_type")

os.environ['airflow_home'] = Variable.get("airflow_home")
curr_env = Variable.get("curr_env")  # 当前环境
# 需修改变量-end

default_args = {
    'owner': 'airflow',
    'depends_on_past': True,
    'start_date': datetime(2020, 1, 1),
    'retries': 5,
    'priority_weight': 6,
    'retry_delay': timedelta(minutes=3),
    'ding_on_retry': False,
    'ding_on_failure': True,
    'ding': ['13670292643'],
    #    'timezone': 'Asia/Riyadh' , # 设置时区为沙特时区
}
dag = DAG(
    'DWH-KSA-ODS-DWD-HQ-MINUTES-DATA',
    default_args=default_args,
    schedule_interval="05 00 * * *",
    concurrency=16,
)

settle_check = ExternalTaskSensor(
    task_id='settle_check',
    external_dag_id='DWH-KSA-SETTLE-BIT',
    external_task_id='checkSettleBitSA',
    execution_delta=timedelta(minutes=3),
    timeout=600,
    allowed_states=['success', 'skipped'],
    mode='reschedule',
    retries=150,
    check_existence=True,
    dag=dag
)

start = DummyOperator(
    task_id='start',
    dag=dag
)
mid = DummyOperator(
    task_id='mid',
    dag=dag
)

end = DummyOperator(
    task_id='end',
    dag=dag
)

conf_check = {'ods_ksa_hq_minutes_data_0_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_1_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_2_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_3_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_4_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_5_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_6_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_7_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_8_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_9_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_10_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_11_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_12_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_13_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_14_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_15_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_16_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_17_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_18_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_19_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_20_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_21_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_22_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_23_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_24_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_25_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_26_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_27_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_28_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_29_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_30_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_31_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_32_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_33_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_34_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_35_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_36_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_37_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_38_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_39_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_40_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_41_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_42_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_43_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_44_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_45_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_46_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_47_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_48_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_49_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_50_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_51_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_52_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_53_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_54_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_55_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_56_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_57_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_58_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_59_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_60_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_61_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_62_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_63_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_64_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_65_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_66_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_67_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_68_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_69_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_70_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_71_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_72_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_73_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_74_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_75_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_76_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_77_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_78_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_79_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_80_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_81_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_82_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_83_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_84_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_85_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_86_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_87_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_88_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_89_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_90_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_91_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_92_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_93_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_94_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_95_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_96_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_97_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_98_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'},
              'ods_ksa_hq_minutes_data_99_di': {'table': 'dwd_sas_var_hq_minutes_data_di', 'weight': '10'}

              }

for first_table in conf_check.keys():
    second_table = conf_check.get(first_table)['table']
    priority_weight = conf_check.get(first_table)['weight']

    first_task = BashOperator(
        task_id=first_table,
        dag=dag,
        priority_weight=int(priority_weight),
        execution_timeout=timedelta(seconds=3000),
        on_success_callback=success_callback,
        bash_command=f"sh {sqoop_script_dir}/{first_table}.sh" + " {{ ds }} " + f" {curr_env} {sync_type}"
    )
    start >> settle_check >> first_task >> mid
second_table = 'dwd_sas_var_hq_minutes_data_di'
second_task = BashOperator(
    task_id=second_table,
    dag=dag,
    priority_weight=int(priority_weight),
    execution_timeout=timedelta(seconds=3000),
    on_success_callback=success_callback,
    bash_command=f"sh {dwd_script_dir}/{second_table}.sh " + "{{ ds }} " + f" {curr_env} {sync_type}"
)
mid >> second_task >> end
if __name__ == "__main__":
    dag.cli()
