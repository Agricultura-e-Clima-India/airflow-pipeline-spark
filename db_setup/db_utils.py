import psycopg2
from psycopg2.extensions import ISOLATION_LEVEL_AUTOCOMMIT
import os
import sys

def create_database():
    """
    Conecta ao banco de dados padrão (maintenance DB) para criar o banco de dados do pipeline.
    """
    # Configurações de conexão
    # Nota: Usamos 'postgres' como host padrão (nome do serviço no Docker)
    db_host = os.environ.get('DB_HOST', 'postgres')
    db_user = os.environ.get('DB_USER', 'airflow')
    db_pass = os.environ.get('DB_PASS', 'airflow')
    
    # O banco 'airflow' é criado automaticamente pela imagem docker do Postgres
    # Usamos ele como "trampolim" para criar o nosso
    maintenance_db = 'airflow' 
    target_db = os.environ.get('DB_NAME', 'pipeline_db')

    print(f"--- Inicializando verificação do banco de dados: {target_db} ---")
    print(f"Conectando em '{db_host}' no banco '{maintenance_db}'...")

    con = None
    try:
        # Conecta ao banco de manutenção
        con = psycopg2.connect(
            dbname=maintenance_db,
            user=db_user,
            password=db_pass,
            host=db_host,
            port=os.environ.get('DB_PORT', 5432)
        )
        
        # CREATE DATABASE não pode rodar dentro de uma transação, precisamos do autocommit
        con.set_isolation_level(ISOLATION_LEVEL_AUTOCOMMIT)
        cur = con.cursor()

        # Verifica se o banco alvo já existe
        cur.execute("SELECT 1 FROM pg_catalog.pg_database WHERE datname = %s", (target_db,))
        exists = cur.fetchone()

        if not exists:
            print(f"O banco '{target_db}' não existe. Criando agora...")
            cur.execute(f"CREATE DATABASE {target_db}")
            print(f"SUCESSO: Banco '{target_db}' criado.")
        else:
            print(f"O banco '{target_db}' já existe. Nenhuma ação necessária.")

        cur.close()

    except Exception as e:
        print(f"ERRO CRÍTICO ao tentar criar o banco de dados: {e}")
        # Importante: Se falhar aqui, o pipeline deve parar.
        sys.exit(1)
    finally:
        if con:
            con.close()

if __name__ == "__main__":
    create_database()