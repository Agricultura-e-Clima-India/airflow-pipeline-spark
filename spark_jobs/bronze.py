import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
from spark_jobs.spark_session_manager import get_spark_session

# --- DEFINIÇÃO DOS CAMINHOS ---
AIRFLOW_ROOT = os.environ.get('AIRFLOW_HOME', '/opt/airflow')
SOURCE_PATH = os.path.join(AIRFLOW_ROOT, 'data/source')
BRONZE_PATH = os.path.join(AIRFLOW_ROOT, 'data/bronze/dados_brutos.delta')

def sanitize_column_names(df):
    """
    Remove caracteres proibidos pelo Delta Lake (espaços, parênteses, etc)
    de todas as colunas do DataFrame.
    """
    for col_name in df.columns:
        # 1. Remove espaços do início/fim
        # 2. Substitui espaços internos e hífens por underline
        # 3. Remove parênteses (comuns em unidades de medida)
        clean_name = (col_name.strip()
                      .replace(' ', '_')
                      .replace('-', '_')
                      .replace('(', '')
                      .replace(')', '')
                      .replace('.', '')
                      .upper()) # Opcional: padronizar tudo para maiúsculo
        
        if col_name != clean_name:
            print(f"Renomeando coluna: '{col_name}' -> '{clean_name}'")
            df = df.withColumnRenamed(col_name, clean_name)
    return df

def process_bronze(spark: SparkSession):
    print("--- Lógica Bronze (Spark) Iniciada ---")
    
    try:
        # Leitura APY
        path_apy = os.path.join(SOURCE_PATH, "APY.csv")
        print(f"Lendo: {path_apy}")
        df_estatisticas = spark.read.csv(path_apy, header=True, inferSchema=True)
        
        # Leitura Clima
        path_rain = os.path.join(SOURCE_PATH, "data/rainfall.csv")
        path_temp = os.path.join(SOURCE_PATH, "data/temperature.csv")
        
        print(f"Lendo: {path_rain}")
        df_chuva = spark.read.csv(path_rain, header=True, inferSchema=True)
        
        print(f"Lendo: {path_temp}")
        df_temp = spark.read.csv(path_temp, header=True, inferSchema=True)
        
    except Exception as e:
        print(f"ERRO CRÍTICO: Falha na leitura dos arquivos CSV.")
        raise e
    
    # --- RENOMEAÇÃO PRÉ-JOIN (Evita colunas duplicadas) ---
    print("Renomeando colunas de clima...")
    
    # Tratamento Chuva
    for col in df_chuva.columns:
        if col.upper() != 'YEAR': # Protege a chave de join
            df_chuva = df_chuva.withColumnRenamed(col, f"RAIN_{col}")

    # Tratamento Temperatura
    for col in df_temp.columns:
        if col.upper() != 'YEAR': # Protege a chave de join
            df_temp = df_temp.withColumnRenamed(col, f"TEMP_{col}")

    # --- MERGES ---
    print("Realizando Joins...")
    
    # Padronizar chave de join no dataframe principal
    if 'Crop_Year' in df_estatisticas.columns:
        df_estatisticas = df_estatisticas.withColumnRenamed('Crop_Year', 'YEAR')
        
    # Join 1: Chuva + Temperatura
    df_clima = df_chuva.join(df_temp, on=['YEAR'], how='inner')
    
    # Join 2: Produção + Clima
    df_combinado = df_estatisticas.join(df_clima, on=['YEAR'], how='inner')
            
    # --- ADIÇÃO DE METADADOS ---
    df_with_metadata = df_combinado \
        .withColumn("data_ingestao", current_timestamp()) \
        .withColumn("fonte_arquivo", lit("Local_Manual_Upload"))

    # --- CORREÇÃO FINAL DE SCHEMA (AQUI ESTÁ O FIX) ---
    print("Sanitizando nomes de colunas para o padrão Delta...")
    df_final = sanitize_column_names(df_with_metadata)

    # --- SALVAMENTO ---
    print(f"Salvando dados Bronze em: {BRONZE_PATH}")
    
    df_final.write \
        .format("delta") \
        .mode("overwrite") \
        .option("mergeSchema", "true") \
        .save(BRONZE_PATH)

def main():
    spark = get_spark_session("Bronze Layer")
    try:
        process_bronze(spark)
        print("--- Lógica Bronze (Spark) Concluída com Sucesso ---")
    except Exception as e:
        print("--- Falha no Job Bronze ---")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    main()