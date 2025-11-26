import os
from functools import reduce
from pyspark.sql import SparkSession, DataFrame
from pyspark.sql.functions import col, current_timestamp, trim, upper, concat, lit
# FIX 1: Importar os tipos diretamente
from pyspark.sql.types import DoubleType, IntegerType, StringType
from pyspark.ml.feature import Imputer
from spark_jobs.spark_session_manager import get_spark_session

BASE_PATH = os.environ.get('AIRFLOW_HOME', '/opt/airflow')
BRONZE_PATH = os.path.join(BASE_PATH, 'data/bronze/dados_brutos.delta')
SILVER_PATH = os.path.join(BASE_PATH, 'data/silver/dados_limpos.delta')

def drop_null_keys(df: DataFrame) -> DataFrame:
    """Remove linhas onde as chaves de negócio são nulas."""
    # Ajustado para Maiúsculo (padrão da Bronze)
    return df.dropna(subset=['STATE', 'DISTRICT'])

def impute_numerics(spark: SparkSession, df: DataFrame) -> DataFrame:
    """Preenche valores numéricos nulos com a mediana."""
    # FIX 1: Uso correto de DoubleType e IntegerType
    colunas_numericas = [
        f.name for f in df.schema.fields 
        if isinstance(f.dataType, (DoubleType, IntegerType))
        and f.name not in ['YEAR']
    ]
    
    if not colunas_numericas:
        print("Nenhuma coluna numérica para imputar.")
        return df

    imputer = Imputer(
        inputCols=colunas_numericas,
        outputCols=[f"{c}_imputed" for c in colunas_numericas],
        strategy="median"
    )
    model = imputer.fit(df)
    df_imputed = model.transform(df)
    
    # Limpa colunas temporárias
    for c in colunas_numericas:
        df_imputed = df_imputed.drop(c).withColumnRenamed(f"{c}_imputed", c)
    
    print("Nulos numéricos preenchidos com mediana.")
    return df_imputed

def fill_categoricals(df: DataFrame) -> DataFrame:
    """Preenche valores de texto nulos com 'Desconhecido'."""
    # FIX 1: Uso correto de StringType
    colunas_texto = [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    print("Nulos de texto preenchidos com 'Desconhecido'.")
    return df.fillna("Desconhecido", subset=colunas_texto)

def remove_outliers_iqr(df: DataFrame, cols_to_check: list) -> DataFrame:
    """Remove outliers usando o método IQR de forma dinâmica."""
    print(f"--- Tratando Outliers (Método IQR) nas colunas: {cols_to_check} ---")
    
    # Verifica se as colunas existem antes de processar
    existing_cols = [c for c in cols_to_check if c in df.columns]
    if not existing_cols:
        print("Aviso: Nenhuma das colunas de outliers foi encontrada no DataFrame.")
        return df

    quantiles_data = df.approxQuantile(existing_cols, [0.25, 0.75], 0.05)
    
    # Construção dinâmica do filtro
    filter_condition = lit(True)
    
    count_antes = df.count()

    for i, col_name in enumerate(existing_cols):
        q1, q3 = quantiles_data[i]
        iqr = q3 - q1
        lower_bound = q1 - (1.5 * iqr)
        upper_bound = q3 + (1.5 * iqr)
        
        print(f"Limites para '{col_name}': (Min: {lower_bound:.2f}, Max: {upper_bound:.2f})")
        
        # Acumula condições (mantém apenas o que está DENTRO dos limites)
        col_filter = (col(col_name) >= lower_bound) & (col(col_name) <= upper_bound)
        filter_condition = filter_condition & col_filter

    df_filtered = df.filter(filter_condition)
    count_depois = df_filtered.count()
    print(f"Outliers removidos: {count_antes - count_depois} linhas.")
    
    return df_filtered

def standardize_and_filter(df: DataFrame) -> DataFrame:
    """Padroniza texto, cria chaves e aplica filtros de negócio."""
    
    # FIX 2: Referenciar colunas em MAIÚSCULO (conforme vindo da Bronze)
    df_std = df.withColumn("STATE", trim(upper(col("STATE")))) \
               .withColumn("DISTRICT", trim(upper(col("DISTRICT")))) \
               .withColumn("CROP", trim(upper(col("CROP")))) \
               .withColumn("SEASON", trim(upper(col("SEASON"))))

    # Filtra header perdido (agora em maiúsculo)
    df_std = df_std.filter(col('STATE') != 'STATE') 
    
    # Cria chave composta
    df_std = df_std.withColumn("LOCATION_ID", concat(col("STATE"), lit(" - "), col("DISTRICT")))
    
    # Filtragem de Negócio
    culturas_desejadas = ['MAIZE', 'RICE', 'WHEAT', 'BARLEY']
    df_filtered = df_std.filter(col("CROP").isin(culturas_desejadas))
    
    # Verifica colunas numéricas (depende do nome exato na Bronze)
    # Assumindo AREA e YIELD (maiúsculo)
    df_filtered = df_filtered.filter((col("AREA") > 0) & (col("YIELD") > 0))
    
    print(f"Dados padronizados e filtrados. Registros restantes: {df_filtered.count()}")
    return df_filtered

def main():
    spark = get_spark_session("Silver Layer")
    
    try:
        if not os.path.exists(BRONZE_PATH):
             raise FileNotFoundError(f"Caminho Bronze não encontrado: {BRONZE_PATH}")

        print(f"Lendo Bronze de: {BRONZE_PATH}")
        df_bronze = spark.read.format("delta").load(BRONZE_PATH)
        
        # Imprimir schema para debug em caso de erro de coluna
        df_bronze.printSchema()
        
        df_null_keys = drop_null_keys(df_bronze)
        df_imputed = impute_numerics(spark, df_null_keys)
        df_filled = fill_categoricals(df_imputed)
        
        # Ajuste para nomes em maiúsculo
        cols_outliers = ["PRODUCTION", "AREA", "YIELD"]
        # Filtra apenas colunas que realmente existem no DF para evitar erro
        cols_to_process = [c for c in cols_outliers if c in df_filled.columns]
        
        df_no_outliers = remove_outliers_iqr(df_filled, cols_to_process)
        
        df_silver = standardize_and_filter(df_no_outliers)
        
        # Adicionar Metadados
        df_silver = df_silver.withColumn("data_processamento", current_timestamp())

        # Salvar em Delta Lake
        print(f"Salvando dados Silver em: {SILVER_PATH}")
        
        # option("mergeSchema", "true") previne erros se novas colunas aparecerem
        df_silver.write.format("delta") \
            .mode("overwrite") \
            .option("mergeSchema", "true") \
            .save(SILVER_PATH)
            
        print("--- Lógica Silver (Spark) Concluída ---")
        
    except Exception as e:
        print("--- Erro no Job Silver ---")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    main()