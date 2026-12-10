# ===== inlined from lib/generic_impala_shell.py =====
# Nama File: lib/genericImpalaShellGroup.py
# Subworkflow: GENERIC-Impala-shell

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

PARAM_SPEC = {'genericImpalaShellGroup': {'SQL': {'default': '', 'help': 'Parameter ${SQL}'}}}


def genericImpalaShellGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'GENERIC-Impala-shell'."""
    default_params = {'SQL': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    impala_env = {
        "impala_host": "{{ (dag_run.conf or {}).get('impala_host', '') }}",
        "impala_port": "{{ (dag_run.conf or {}).get('impala_port', '28000') }}",
        "impala_schema": "{{ (dag_run.conf or {}).get('impala_schema', 'default') }}",
        "impala_user": "{{ (dag_run.conf or {}).get('impala_user', '') }}",
        "impala_password": "{{ (dag_run.conf or {}).get('impala_password', '') }}",
        "impala_truststore_password": "{{ (dag_run.conf or {}).get('impala_truststore_password', 'changeit') }}",
    }

    with TaskGroup(group_id=group_id) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Impala Task via Beeline untuk node 'shell-7d80'
        shell_7d80 = BashOperator(
            task_id='shell_7d80',
            env=impala_env,
            append_env=True,
            bash_command='set -u\nIMPALA_HOST="${impala_host:?impala_host belum diset di dag_run.conf / env}"\nIMPALA_PORT="${impala_port:-28000}"\nIMPALA_SCHEMA="${impala_schema:-default}"\nIMPALA_USER="${impala_user:?impala_user belum diset di dag_run.conf / env}"\nIMPALA_PASS="${impala_password:?impala_password belum diset di dag_run.conf / env}"\nRES_NAME="${CDE_RESOURCE_NAME:-GENERIC-Impala-shell}"\nTRUSTSTORE_PATH="${impala_truststore:-{DAG_DIR}/cm-auto-global_truststore.jks}"\nTRUSTSTORE_PASS="${impala_truststore_password:-changeit}"\nIMPALA_JAR="${impala_jdbc_jar:-{DAG_DIR}/ImpalaJDBC41.jar}"\nexport HIVE_AUX_JARS_PATH="${IMPALA_JAR}"\nexport HADOOP_CLASSPATH="${IMPALA_JAR}:${HADOOP_CLASSPATH:-}"\nJDBC_URI="jdbc:impala://${IMPALA_HOST}:${IMPALA_PORT}/${IMPALA_SCHEMA};sslTrustStore=${TRUSTSTORE_PATH};trustStorePassword=${TRUSTSTORE_PASS};AuthMech=3;transportMode=http;httpPath=cliservice;ssl=1;SocketTimeout=0"\nSQL_PARAM=$(cat <<\'EOF_SQL_PARAM\'\n{SQL_PARAM}\nEOF_SQL_PARAM\n)\nif [ -z "$(printf \'%s\' "$SQL_PARAM" | tr -d \'[:space:]\')" ]; then echo "Error: Parameter SQL / Query kosong!" >&2; exit 1; fi\nSQL_FILE=""\nCLEANUP_SQL=""\nif [ -f "$SQL_PARAM" ]; then SQL_FILE="$SQL_PARAM"; else\n  SQL_BASE="$(basename -- "$SQL_PARAM" 2>/dev/null || true)"\n  if [ -n "$SQL_BASE" ] && [ -f "{DAG_DIR}/generic_impala_shell__shell_7d80/${SQL_BASE}" ]; then SQL_FILE="{DAG_DIR}/generic_impala_shell__shell_7d80/${SQL_BASE}";\n  elif [ -n "$SQL_BASE" ] && [ -f "{DAG_DIR}/${SQL_BASE}" ]; then SQL_FILE="{DAG_DIR}/${SQL_BASE}"; fi\nfi\nif [ -z "$SQL_FILE" ]; then\n  SQL_FILE="/tmp/shell_7d80_$$.sql"\n  printf \'%s;\\n\' "$SQL_PARAM" > "$SQL_FILE"\n  CLEANUP_SQL="$SQL_FILE"\nfi\nbeeline --isolation=TRANSACTION_READ_UNCOMMITTED -d com.cloudera.impala.jdbc.Driver -u "$JDBC_URI" -n "$IMPALA_USER" -p "$IMPALA_PASS" -f "$SQL_FILE"\nRC=$?\n[ -n "$CLEANUP_SQL" ] && rm -f "$CLEANUP_SQL"\nexit $RC'.replace('{DAG_DIR}', globals().get('DAG_DIR', '/app/mount/GENERIC-Impala-shell')).replace('{SQL_PARAM}', _sub('${SQL}')),
        )

        Start >> shell_7d80
        shell_7d80 >> End

    return tg


# ===== inlined from lib/generic_spark_param.py =====
# Nama File: lib/genericSparkParamGroup.py
# Subworkflow: generic-spark-param

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.empty import EmptyOperator
from cloudera.cdp.airflow.operators.cde_operator import CDEJobRunOperator

PARAM_SPEC = {'genericSparkParamGroup': {'ARG1': {'default': '', 'help': 'Parameter ${ARG1}'}, 'ARG2': {'default': '', 'help': 'Parameter ${ARG2}'}, 'ARG3': {'default': '', 'help': 'Parameter ${ARG3}'}}}


def genericSparkParamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'generic-spark-param'."""
    default_params = {'ARG1': '', 'ARG2': '', 'ARG3': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    with TaskGroup(group_id=group_id) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Spark Task untuk node 'shell-e124'
        shell_e124 = CDEJobRunOperator(
            job_name='shell_e124-spark-job',
            task_id='shell_e124',
            overrides={'spark': {'args': [_sub('${ARG1}'), _sub('${ARG2}'), _sub('${ARG3}')]}},
        )

        Start >> shell_e124
        shell_e124 >> End

    return tg


# ===== inlined from lib/test_sps_java.py =====
# Nama File: lib/testSpsJavaGroup.py
# Subworkflow: TEST-SPS.java

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

PARAM_SPEC = {'testSpsJavaGroup': {'PARAM1': {'default': '', 'help': 'Parameter ${PARAM1}'}, 'PARAM2': {'default': '', 'help': 'Parameter ${PARAM2}'}, 'PARAM3': {'default': '', 'help': 'Parameter ${PARAM3}'}}}


def testSpsJavaGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'TEST-SPS.java'."""
    default_params = {'PARAM1': '', 'PARAM2': '', 'PARAM3': ''}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    with TaskGroup(group_id=group_id) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Java Execute Task: java-a162
        bash_cmd_java_a162 = f"cd {DAG_DIR}/test_sps_java__java_a162 || exit 1\n" + _sub("""
java -cp "./*" HelloWorld "${PARAM1}" "${PARAM2}" "${PARAM3}"
""")
        java_a162 = BashOperator(
            task_id='java_a162',
            bash_command=bash_cmd_java_a162,
        )

        Start >> java_a162
        java_a162 >> End

    return tg


# ===== inlined from lib/lvl_2_param.py =====
# Nama File: lib/lvl2ParamGroup.py
# Subworkflow: LVL-2-PARAM

import re
from airflow.utils.task_group import TaskGroup
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator


def lvl2ParamGroup(group_id, params=None):
    """Task Group hasil migrasi subworkflow 'LVL-2-PARAM'."""
    default_params = {}
    p = {**default_params, **(params or {})}

    def _sub(val):
        return re.sub(r"\$\{(\w+)\}", lambda m: str(p.get(m.group(1), m.group(0))), str(val))

    beeline_env = {
        "beeline_host": "{{ (dag_run.conf or {}).get('beeline_host', '') }}",
        "beeline_port": "{{ (dag_run.conf or {}).get('beeline_port', '10001') }}",
        "beeline_schema": "{{ (dag_run.conf or {}).get('beeline_schema', 'default') }}",
        "beeline_user": "{{ (dag_run.conf or {}).get('beeline_user', '') }}",
        "beeline_password": "{{ (dag_run.conf or {}).get('beeline_password', '') }}",
        "beeline_truststore_password": "{{ (dag_run.conf or {}).get('beeline_truststore_password', 'changeit') }}",
    }

    with TaskGroup(group_id=group_id) as tg:

        # start-widget: Start
        Start = EmptyOperator(
            task_id='Start',
        )

        # end-widget: End
        End = EmptyOperator(
            task_id='End',
        )

        # Hive Task via Beeline untuk node 'hive2-9de7'
        hive2_9de7 = BashOperator(
            task_id='hive2_9de7',
            env=beeline_env,
            append_env=True,
            bash_command='set -u\nHS2_HOST="${beeline_host:?beeline_host belum diset di dag_run.conf / env}"\nHS2_PORT="${beeline_port:-10001}"\nHS2_SCHEMA="${beeline_schema:-default}"\nHS2_USER="${beeline_user:?beeline_user belum diset di dag_run.conf / env}"\nHS2_PASS="${beeline_password:?beeline_password belum diset di dag_run.conf / env}"\nRES_NAME="${CDE_RESOURCE_NAME:-LVL-2-PARAM}"\nTRUSTSTORE_PATH="${beeline_truststore:-{DAG_DIR}/cm-auto-global_truststore.jks}"\nTRUSTSTORE_PASS="${beeline_truststore_password:-changeit}"\nJDBC_URI="jdbc:hive2://${HS2_HOST}:${HS2_PORT}/${HS2_SCHEMA};transportMode=http;httpPath=cliservice;ssl=true;sslTrustStore=${TRUSTSTORE_PATH};trustStorePassword=${TRUSTSTORE_PASS}"\nHQL_FILE="/tmp/hive2_9de7_$$.hql"\ncat <<\'EOF_HQL\' > "$HQL_FILE"\n{HQL_CONTENT}\nEOF_HQL\nbeeline -u "$JDBC_URI" -n "$HS2_USER" -p "$HS2_PASS" -f "$HQL_FILE"\nRC=$?\nrm -f "$HQL_FILE"\nexit $RC'.replace('{DAG_DIR}', globals().get('DAG_DIR', '/app/mount/LVL-2-PARAM')).replace('{HQL_CONTENT}', _sub("""
show databases;
""")),
        )

        params_subworkflow_2868 = {
            'PARAM1': _sub('test-ini-1'),
            'PARAM2': _sub('test-ini-2'),
            'PARAM3': _sub('test-ini-3'),
        }
        subworkflow_2868 = testSpsJavaGroup(group_id='subworkflow_2868', params=params_subworkflow_2868)

        params_subworkflow_edde = {
            'SQL': _sub('select * from sps_laporan_left'),
        }
        subworkflow_edde = genericImpalaShellGroup(group_id='subworkflow_edde', params=params_subworkflow_edde)

        # fork-widget: fork-0ce9
        fork_0ce9 = EmptyOperator(
            task_id='fork_0ce9',
        )

        # join-widget: join-540a
        join_540a = EmptyOperator(
            task_id='join_540a',
        )

        params_subworkflow_eb3e = {
            'ARG1': _sub('spark-arg-1'),
            'ARG2': _sub('spark-arg-2'),
            'ARG3': _sub('spark-arg-3'),
        }
        subworkflow_eb3e = genericSparkParamGroup(group_id='subworkflow_eb3e', params=params_subworkflow_eb3e)

        Start >> hive2_9de7
        hive2_9de7 >> fork_0ce9
        subworkflow_2868 >> join_540a
        subworkflow_edde >> join_540a
        fork_0ce9 >> subworkflow_2868
        fork_0ce9 >> subworkflow_edde
        join_540a >> subworkflow_eb3e
        subworkflow_eb3e >> End

    return tg


# ===== DAG: main_dag.py =====
from airflow import DAG
from datetime import datetime
from airflow.operators.empty import EmptyOperator

# import lib lokal pakai bentuk ini (akan di-inline saat build):

DAG_DIR = "/app/mount/LVL-3-PARAM"

with DAG(
    dag_id="LVL-3-PARAM",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    is_paused_upon_creation=False,
    catchup=False,
) as dag:

    # start-widget: Start
    Start = EmptyOperator(
        task_id='Start',
    )

    # end-widget: End
    End = EmptyOperator(
        task_id='End',
    )

    subworkflow_7fec = lvl2ParamGroup(group_id='subworkflow_7fec')

    Start >> subworkflow_7fec
    subworkflow_7fec >> End
