# dags/monitoring.py
import json
import logging
from datetime import datetime, timezone

# Configura um logger para enviar a saída para um arquivo
# A configuração do logger do Airflow pode interferir, então usamos um handler explícito.
log_file = '/opt/airflow/logs/pipeline_monitoring.json'

def get_monitoring_logger():
    """Cria e configura um logger para salvar os logs de monitoramento em um arquivo JSON."""
    logger = logging.getLogger('pipeline_monitoring')
    
    # Evita adicionar handlers duplicados se a função for chamada múltiplas vezes
    if not logger.handlers:
        logger.setLevel(logging.INFO)
        handler = logging.FileHandler(log_file)
        # Não precisamos de um formatador, pois vamos logar JSON diretamente
        logger.addHandler(handler)
        
    return logger

def log_success(context):
    """
    Callback executado quando o DAG é concluído com sucesso.
    Registra metadados da execução em um arquivo de log JSON.
    """
    dag_run = context['dag_run']
    
    log_data = {
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'status': 'success',
        'dag_id': dag_run.dag_id,
        'run_id': dag_run.run_id,
        'execution_date': dag_run.execution_date.isoformat() if dag_run.execution_date else None,
        'start_date': dag_run.start_date.isoformat() if dag_run.start_date else None,
        'end_date': dag_run.end_date.isoformat() if dag_run.end_date else None,
        'duration_seconds': (dag_run.end_date - dag_run.start_date).total_seconds() if dag_run.start_date and dag_run.end_date else None,
        'error_message': None
    }
    
    logger = get_monitoring_logger()
    logger.info(json.dumps(log_data))

def log_failure(context):
    """
    Callback executado quando uma tarefa no DAG falha.
    Registra metadados da execução e a exceção em um arquivo de log JSON.
    """
    dag_run = context['dag_run']
    exception = context.get('exception')
    task_instance = context.get('task_instance')

    log_data = {
        'timestamp': datetime.now(timezone.utc).isoformat(),
        'status': 'failure',
        'dag_id': dag_run.dag_id,
        'run_id': dag_run.run_id,
        'failed_task_id': task_instance.task_id if task_instance else None,
        'execution_date': dag_run.execution_date.isoformat() if dag_run.execution_date else None,
        'start_date': dag_run.start_date.isoformat() if dag_run.start_date else None,
        'end_date': dag_run.end_date.isoformat() if dag_run.end_date else None, # Pode ser nulo se a falha for no início
        'duration_seconds': (datetime.now(timezone.utc) - dag_run.start_date).total_seconds() if dag_run.start_date else None,
        'error_message': str(exception) if exception else 'No exception message available.'
    }
    
    logger = get_monitoring_logger()
    logger.error(json.dumps(log_data))