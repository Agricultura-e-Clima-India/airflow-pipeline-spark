import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from spark_jobs.spark_session_manager import get_spark_session

BASE_PATH = os.environ.get('AIRFLOW_HOME', '/opt/airflow')
SILVER_PATH = os.path.join(BASE_PATH, 'data/silver/dados_limpos.delta')
GOLD_PATH = os.path.join(BASE_PATH, 'data/gold')
FS_PATH = os.path.join(BASE_PATH, 'data/gold/feature_store.delta')

# Limites de validação
MIN_SILVER_ROWS = 10000
MAX_SILVER_ROWS = 100000

def run_validation(df, column: str, check_func, error_msg: str):
    """Função helper para rodar uma validação e levantar erro."""
    # Verifica se a coluna existe antes de testar
    if column not in df.columns:
        raise ValueError(f"ERRO DE SCHEMA: A coluna '{column}' não foi encontrada no DataFrame. Colunas disponíveis: {df.columns}")

    invalid_count = df.filter(check_func).count()
    if invalid_count > 0:
        raise ValueError(f"VALIDAÇÃO FALHOU: {invalid_count} linhas falharam em '{column}': {error_msg}")
    print(f"Validação OK: '{column}' ({error_msg})")

def main_silver():
    """Valida a camada Silver."""
    print("--- Validando Camada Silver ---")
    spark = get_spark_session("Validation Silver")
    
    try:
        if not os.path.exists(SILVER_PATH):
             raise FileNotFoundError(f"Caminho Silver não encontrado: {SILVER_PATH}")

        df = spark.read.format("delta").load(SILVER_PATH)
        df.cache()
        
        # 1. Validação de Contagem
        row_count = df.count()
        if not (MIN_SILVER_ROWS <= row_count <= MAX_SILVER_ROWS):
            raise ValueError(f"VALIDAÇÃO FALHOU: Contagem de linhas ({row_count}) fora do esperado ({MIN_SILVER_ROWS}-{MAX_SILVER_ROWS}).")
        print(f"Validação OK: Contagem de linhas ({row_count})")

        # 2. Validação de Nulos em Chaves (Nomes atualizados para MAIÚSCULO)
        # "State District" virou "LOCATION_ID" no script silver.py anterior
        run_validation(df, "LOCATION_ID", col("LOCATION_ID").isNull() | (col("LOCATION_ID") == "Desconhecido"), "Nulo ou 'Desconhecido'")
        run_validation(df, "CROP", col("CROP").isNull() | (col("CROP") == "Desconhecido"), "Nulo ou 'Desconhecido'")

        # 3. Validação de Regra de Negócio (Nomes atualizados para MAIÚSCULO)
        run_validation(df, "YIELD", col("YIELD") <= 0, "YIELD deve ser > 0")
        run_validation(df, "AREA", col("AREA") <= 0, "AREA deve ser > 0")
        
        df.unpersist()
        spark.stop()
        print("--- Validação Silver CONCLUÍDA com Sucesso ---")
        
    except Exception as e:
        spark.stop()
        print(f"--- ERRO NA VALIDAÇÃO SILVER: {e} ---")
        raise e

def main_gold_fs():
    """Valida a camada Gold e a Feature Store."""
    print("--- Validando Camada Gold e Feature Store ---")
    spark = get_spark_session("Validation Gold/FS")
    
    try:
        # Nota: Estou assumindo que seu job Gold (que virá a seguir) 
        # também usará nomes em maiúsculo ou padronizados. 
        
        # 1. Validação da Tabela de Agregação
        path_agregada = f"{GOLD_PATH}/volatilidade_rendimento_regiao.delta"
        if os.path.exists(path_agregada):
            df_gold = spark.read.format("delta").load(path_agregada)
            # Atualize o nome da coluna aqui se necessário quando criar o script Gold
            # Assumindo que você manterá nomes técnicos sem espaços e acentos
            run_validation(df_gold, "COEF_VARIACAO", col("COEF_VARIACAO").isNull(), "Coef. Variação nulo")
        else:
            print(f"Aviso: Tabela Gold {path_agregada} ainda não existe (pule esta etapa se for a primeira execução).")

        # 2. Validação da Feature Store (ML)
        if os.path.exists(FS_PATH):
            df_fs = spark.read.format("delta").load(FS_PATH)
            # Validando colunas MAIÚSCULAS
            run_validation(df_fs, "YIELD", col("YIELD").isNull(), "Target 'YIELD' não pode ser nulo para ML")
            run_validation(df_fs, "AREA", col("AREA").isNull(), "Feature 'AREA' não pode ser nula para ML")
        else:
            print(f"Aviso: Feature Store {FS_PATH} ainda não existe.")
        
        spark.stop()
        print("--- Validação Gold/FS CONCLUÍDA com Sucesso ---")

    except Exception as e:
        spark.stop()
        print(f"--- ERRO NA VALIDAÇÃO GOLD/FS: {e} ---")
        raise e

if __name__ == "__main__":
    # O Airflow chama as funções individualmente via PythonOperator geralmente,
    # mas se este script for chamado diretamente, executa ambos.
    # Comentei a main_gold_fs para focar no erro atual da Silver.
    main_silver()
    # main_gold_fs()