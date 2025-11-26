# pipeline_agricultura_dag.py
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import sys
import os

# Adiciona explicitamente a raiz do Airflow ao sys.path
# O Docker monta em /opt/airflow, então spark_jobs estará em /opt/airflow/spark_jobs
AIRFLOW_HOME = os.getenv('AIRFLOW_HOME', '/opt/airflow')

if AIRFLOW_HOME not in sys.path:
    sys.path.append(AIRFLOW_HOME)

import spark_jobs.bronze as bronze
import spark_jobs.silver as silver
import spark_jobs.gold as gold
import spark_jobs.load_to_postgres as load_to_postgres
import spark_jobs.validate as validate
from db_setup import db_utils, create_schema
from dags import monitoring

print("Módulos Spark e Validação importados com sucesso.")
# ==========================================
# DEFINIÇÃO DA DAG
# ==========================================

default_args = {
    'owner': 'equipe-pipeline-agricultura',
    'depends_on_past': False,
    'start_date': datetime(2025, 11, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'on_success_callback': monitoring.log_success,
    'on_failure_callback': monitoring.log_failure,
}

dag = DAG(
    'pipeline_agricultura',
    default_args=default_args,
    description='Pipeline ETL (Spark/Delta) com Validação e Feature Store',
    schedule='@daily',
    catchup=False,
    tags=['pipeline', 'etl', 'spark', 'delta', 'ml']
)

# ==========================================
# DEFINIÇÃO DOS OPERATORS
# ==========================================

task_create_db = PythonOperator(
    task_id='ensure_database_exists',
    python_callable=db_utils.create_database,
    dag=dag
)

task_create_schema = PythonOperator(
    task_id='recreate_schema_tables',
    python_callable=create_schema.create_tables,
    dag=dag
)

task_bronze = PythonOperator(
    task_id='run_spark_bronze',
    python_callable=bronze.main,
    dag=dag
)

task_silver = PythonOperator(
    task_id='run_spark_silver',
    python_callable=silver.main,
    dag=dag
)

task_validate_silver = PythonOperator(
    task_id='run_validation_silver',
    python_callable=validate.main_silver,
    dag=dag
)

task_gold_bi = PythonOperator(
    task_id='run_spark_gold_bi',
    python_callable=gold.main,
    dag=dag
)

task_validate_gold_fs = PythonOperator(
    task_id='run_validation_gold_fs',
    python_callable=validate.main_gold_fs,
    dag=dag
)

task_load = PythonOperator(
    task_id='run_spark_load_postgres',
    python_callable=load_to_postgres.main,
    dag=dag
)

# ==========================================
# DEPENDÊNCIAS (Novo fluxo com validação e ML)
# ==========================================

# 1. Bronze -> Silver
task_bronze >> task_silver

# 2. Validar Silver ANTES de processar o Gold
task_silver >> task_validate_silver

# 3. Processar Gold (BI) e Feature Store (ML)
task_validate_silver >> task_gold_bi

# 4. Validar ANTES de carregar no DWH
task_gold_bi >> task_validate_gold_fs

# Fluxo de Infraestrutura (Banco)
# O banco deve existir antes de criar tabelas, e as tabelas devem existir antes do Load
task_create_db >> task_create_schema

# O passo final (Load) depende DE TUDO:
# 1. Os dados Gold estarem validados
# 2. As tabelas do Postgres estarem criadas/limpas
[task_validate_gold_fs, task_create_schema] >> task_load
