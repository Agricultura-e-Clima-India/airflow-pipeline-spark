import os
import psycopg2
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, monotonically_increasing_id
# ALTERAÇÃO AQUI: Importamos DB_CONFIG para conectar direto via psycopg2
from db_setup.config import get_jdbc_url, get_jdbc_properties, DB_CONFIG
from spark_jobs.spark_session_manager import get_spark_session

BASE_PATH = os.environ.get('AIRFLOW_HOME', '/opt/airflow')
SILVER_PATH = os.path.join(BASE_PATH, 'data/silver/dados_limpos.delta')
GOLD_PATH = os.path.join(BASE_PATH, 'data/gold')

GOLD_TABLES = [
    'producao_anual_cultura', 'desempenho_regiao_cultura', 
    'analise_sazonal_clima', 'tendencia_anual_rendimento', 
    'benchmark_regional_rendimento', 'perfil_climatico_regiao_cultura', 
    'volatilidade_rendimento_regiao'
]

def clean_all_tables():
    """
    Executa um TRUNCATE CASCADE em todas as tabelas envolvidas.
    """
    print("--- Iniciando Limpeza Prévia do Banco de Dados (CASCADE) ---")
    conn = None
    try:
        # CORREÇÃO: Usar os parâmetros do dicionário DB_CONFIG em vez da string URI
        # O psycopg2.connect não aceita URI do SQLAlchemy (postgresql+psycopg2://...)
        conn = psycopg2.connect(
            host=DB_CONFIG['host'],
            port=DB_CONFIG['port'],
            dbname=DB_CONFIG['database'],
            user=DB_CONFIG['user'],
            password=DB_CONFIG['password']
        )
        
        cur = conn.cursor()
        
        # Comando poderoso: Limpa a fato, dimensões e todas as tabelas Gold de uma vez
        sql_clean = """
            TRUNCATE TABLE 
                fato_producao, 
                dim_regiao, 
                dim_cultura, 
                dim_temporada,
                producao_anual_cultura,
                desempenho_regiao_cultura,
                analise_sazonal_clima,
                tendencia_anual_rendimento,
                benchmark_regional_rendimento,
                perfil_climatico_regiao_cultura,
                volatilidade_rendimento_regiao
            RESTART IDENTITY CASCADE;
        """
        cur.execute(sql_clean)
        conn.commit()
        print("SUCESSO: Todas as tabelas foram limpas com TRUNCATE...CASCADE.")
        cur.close()
    except Exception as e:
        print(f"ERRO ao tentar limpar tabelas via Psycopg2: {e}")
        raise e
    finally:
        if conn:
            conn.close()

def load_dimensions(spark: SparkSession, df_silver: DataFrame, jdbc_url: str, jdbc_props: dict):
    """Carrega as tabelas de dimensão. Modo APPEND (pois já limpamos antes)."""
    print("Carregando Dimensões...")

    def write_dim(df, table_name):
        df.write \
            .format("jdbc") \
            .option("url", jdbc_url) \
            .option("dbtable", table_name) \
            .option("user", jdbc_props["user"]) \
            .option("password", jdbc_props["password"]) \
            .option("driver", jdbc_props["driver"]) \
            .mode("append") \
            .save()

    # dim_regiao
    dim_regiao = df_silver.select("LOCATION_ID", col("STATE").alias("REGION"), "DISTRICT").distinct()
    dim_regiao = dim_regiao.withColumn("id_regiao", monotonically_increasing_id())
    write_dim(dim_regiao, "dim_regiao")
    print("-> Tabela 'dim_regiao' carregada.")

    # dim_cultura
    dim_cultura = df_silver.select("CROP").distinct()
    dim_cultura = dim_cultura.withColumn("id_cultura", monotonically_increasing_id())
    write_dim(dim_cultura, "dim_cultura")
    print("-> Tabela 'dim_cultura' carregada.")

    # dim_temporada
    dim_temporada = df_silver.select("SEASON").distinct()
    dim_temporada = dim_temporada.withColumn("id_temporada", monotonically_increasing_id())
    write_dim(dim_temporada, "dim_temporada")
    print("-> Tabela 'dim_temporada' carregada.")

def load_fact_table(spark: SparkSession, df_silver: DataFrame, jdbc_url: str, jdbc_props: dict):
    """Carrega a tabela fato. Modo APPEND."""
    print("Carregando Tabela Fato...")
    
    # Ler dimensões do PG
    df_dim_regiao = spark.read.jdbc(url=jdbc_url, table="dim_regiao", properties=jdbc_props)
    df_dim_cultura = spark.read.jdbc(url=jdbc_url, table="dim_cultura", properties=jdbc_props)
    df_dim_temporada = spark.read.jdbc(url=jdbc_url, table="dim_temporada", properties=jdbc_props)
    
    # Joins
    df_fato = df_silver.join(df_dim_regiao, on="LOCATION_ID", how="left") \
                       .join(df_dim_cultura, on="CROP", how="left") \
                       .join(df_dim_temporada, on="SEASON", how="left")
    
    # Seleção de Colunas
    cols_possiveis = [
        "id_regiao", "id_cultura", "id_temporada", 
        "YEAR", "AREA", "PRODUCTION", "YIELD",
        "data_ingestao", "data_processamento",
        "RAIN_ANN", "RAIN_JAN_FEB", "RAIN_MAR_MAY", "RAIN_JUN_SEP", "RAIN_OCT_DEC",
        "TEMP_ANNUAL", "TEMP_JAN_FEB", "TEMP_MAR_MAY", "TEMP_JUN_SEP", "TEMP_OCT_DEC"
    ]
    
    cols_existentes = [c for c in cols_possiveis if c in df_fato.columns]
    df_fato_final = df_fato.select(*cols_existentes)
    
    # Escrita Append
    df_fato_final.write \
        .format("jdbc") \
        .option("url", jdbc_url) \
        .option("dbtable", "fato_producao") \
        .option("user", jdbc_props["user"]) \
        .option("password", jdbc_props["password"]) \
        .option("driver", jdbc_props["driver"]) \
        .mode("append") \
        .save()
        
    print(f"-> Tabela 'fato_producao' carregada com {len(cols_existentes)} colunas.")

def load_gold_tables(spark: SparkSession, jdbc_url: str, jdbc_props: dict):
    """Carrega Gold com modo append (agora que limpamos via TRUNCATE)."""
    print("Carregando Tabelas Gold...")
    for tabela in GOLD_TABLES:
        try:
            path = f"{GOLD_PATH}/{tabela}.delta"
            if os.path.exists(path):
                df_gold = spark.read.format("delta").load(path)
                
                # CORREÇÃO: Usar modo "append" para respeitar o schema do BD
                df_gold.write \
                    .jdbc(url=jdbc_url, table=tabela, mode="append", properties=jdbc_props)
                    
                print(f"-> Tabela Gold '{tabela}' carregada.")
            else:
                print(f"AVISO: Arquivo Delta não encontrado para '{tabela}'. Pulando.")
        except Exception as e:
            print(f"ERRO: Falha ao carregar a tabela Gold '{tabela}'. Detalhe: {e}")

def main():
    # 1. Limpeza Crítica
    clean_all_tables()
    
    spark = get_spark_session("Load to PostgreSQL")
    print("--- Lógica de Carga (Spark) Iniciada ---")
    
    try:
        jdbc_url = get_jdbc_url()
        jdbc_props = get_jdbc_properties()

        if os.path.exists(SILVER_PATH):
            df_silver = spark.read.format("delta").load(SILVER_PATH)
            df_silver.cache()

            # 2. Carregar
            load_dimensions(spark, df_silver, jdbc_url, jdbc_props)
            load_fact_table(spark, df_silver, jdbc_url, jdbc_props)
            
            df_silver.unpersist()
        else:
            print(f"ERRO CRÍTICO: Caminho Silver não encontrado: {SILVER_PATH}")

        # 3. Carregar Gold
        load_gold_tables(spark, jdbc_url, jdbc_props)
        
        print("--- Lógica de Carga (Spark) Concluída com Sucesso ---")

    except Exception as e:
        print(f"ERRO CRÍTICO NO JOB DE CARGA: {e}")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    main()