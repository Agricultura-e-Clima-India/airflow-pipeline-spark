import os
from sqlalchemy import create_engine

# As configurações do banco de dados (PostgreSQL)
# AJUSTE: O 'host' padrão foi alterado de 'postgres_db' para 'postgres' 
# para coincidir com o nome do serviço definido no docker-compose.yaml.
DB_CONFIG = {
    'host': os.environ.get('DB_HOST', 'postgres'),
    'port': os.environ.get('DB_PORT', 5432),
    # Nota: Certifique-se de que o banco 'pipeline_db' existe. 
    # A imagem padrão do postgres cria apenas o banco definido em POSTGRES_DB (no seu caso, 'airflow').
    'database': os.environ.get('DB_NAME', 'pipeline_db'),
    'user': os.environ.get('DB_USER', 'airflow'), 
    'password': os.environ.get('DB_PASS', 'airflow') 
}

def get_connection_string():
    """Retorna a string de conexão SQLAlchemy (ex: psycopg2)"""
    return (
        f"postgresql+psycopg2://{DB_CONFIG['user']}:{DB_CONFIG['password']}@"
        f"{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    )

def get_jdbc_url():
    """Retorna a string de conexão JDBC para o Spark"""
    return (
        f"jdbc:postgresql://{DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['database']}"
    )

def get_engine():
    """Retorna um engine SQLAlchemy"""
    return create_engine(get_connection_string())

def get_jdbc_properties():
    """Retorna propriedades para o conector JDBC do Spark"""
    return {
        "user": DB_CONFIG['user'],
        "password": DB_CONFIG['password'],
        "driver": "org.postgresql.Driver"
    }