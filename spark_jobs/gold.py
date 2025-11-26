import os
from pyspark.sql import SparkSession, Window, DataFrame
from pyspark.sql.functions import col, sum, mean, stddev, count, lag, when
from spark_jobs.spark_session_manager import get_spark_session

BASE_PATH = os.environ.get('AIRFLOW_HOME', '/opt/airflow')
SILVER_PATH = os.path.join(BASE_PATH, 'data/silver/dados_limpos.delta')
GOLD_PATH = os.path.join(BASE_PATH, 'data/gold')
FS_PATH = os.path.join(BASE_PATH, 'data/gold/feature_store.delta')

def aggregate_production_annual(df: DataFrame) -> DataFrame:
    """Agrega produção por ano e cultura."""
    prod_anual = df.groupBy("YEAR", "CROP").agg(
        sum("AREA").alias("AREA_TOTAL_PLANTADA"),
        sum("PRODUCTION").alias("PRODUCAO_TOTAL")
    )
    prod_anual = prod_anual.withColumn("RENDIMENTO_PONDERADO",
        when(col("AREA_TOTAL_PLANTADA") > 0, col("PRODUCAO_TOTAL") / col("AREA_TOTAL_PLANTADA"))
        .otherwise(0)
    )
    return prod_anual

def aggregate_region_performance(df: DataFrame) -> DataFrame:
    """Analisa performance por região (LOCATION_ID)."""
    return df.groupBy("LOCATION_ID", "CROP").agg(
        sum("AREA").alias("AREA_TOTAL"),
        sum("PRODUCTION").alias("PRODUCAO_TOTAL"),
        mean("YIELD").alias("RENDIMENTO_MEDIO_LOCAL")
    ).orderBy(col("PRODUCAO_TOTAL").desc())

def aggregate_seasonal_analysis(df: DataFrame) -> DataFrame:
    """Analisa impacto da estação e clima (Colunas corrigidas da Bronze)."""
    # Nota: RAIN_JUN_SEP e TEMP_JUN_SEP vêm da renomeação na Bronze
    return df.groupBy("SEASON", "CROP").agg(
        mean("PRODUCTION").alias("PRODUCAO_MEDIA"),
        mean("YIELD").alias("RENDIMENTO_MEDIO"),
        mean("TEMP_JUN_SEP").alias("TEMP_MEDIA_JUN_SEP"),
        mean("RAIN_JUN_SEP").alias("PRECIPITACAO_MEDIA_JUN_SEP")
    ).orderBy(col("RENDIMENTO_MEDIO").desc())

def aggregate_yield_trend(df: DataFrame) -> DataFrame:
    """Calcula tendência de crescimento anual do rendimento."""
    window_spec = Window.partitionBy("CROP").orderBy("YEAR")
    trend_rendimento = df.groupBy("CROP", "YEAR").agg(mean("YIELD").alias("RENDIMENTO_MEDIO"))
    
    trend_rendimento = trend_rendimento.withColumn("RENDIMENTO_ANTERIOR", lag("RENDIMENTO_MEDIO").over(window_spec))
    
    trend_rendimento = trend_rendimento.withColumn("CRESCIMENTO_ANUAL_PCT",
        (when(col("RENDIMENTO_ANTERIOR").isNotNull() & (col("RENDIMENTO_ANTERIOR") != 0),
             (col("RENDIMENTO_MEDIO") - col("RENDIMENTO_ANTERIOR")) / col("RENDIMENTO_ANTERIOR"))
        .otherwise(0)) * 100
    ).drop("RENDIMENTO_ANTERIOR")
    
    return trend_rendimento

def aggregate_regional_benchmark(df: DataFrame) -> DataFrame:
    """Compara rendimento local vs média nacional."""
    media_nacional = df.groupBy("CROP").agg(mean("YIELD").alias("RENDIMENTO_MEDIO_NACIONAL"))
    
    media_regional = df.groupBy("LOCATION_ID", "CROP").agg(
        mean("YIELD").alias("RENDIMENTO_MEDIO_LOCAL")
    )
    
    benchmark_regional = media_regional.join(media_nacional, on="CROP", how="left")
    
    benchmark_regional = benchmark_regional.withColumn("DIFERENCA_MEDIA_PCT",
        (when(col("RENDIMENTO_MEDIO_NACIONAL") != 0,
             (col("RENDIMENTO_MEDIO_LOCAL") - col("RENDIMENTO_MEDIO_NACIONAL")) / col("RENDIMENTO_MEDIO_NACIONAL"))
        .otherwise(0)) * 100
    ).orderBy(col("DIFERENCA_MEDIA_PCT").desc())
    
    return benchmark_regional

def aggregate_climate_profile(df: DataFrame) -> DataFrame:
    """Perfil climático por região."""
    return df.groupBy("LOCATION_ID", "CROP").agg(
        mean("YIELD").alias("RENDIMENTO_MEDIO"),
        mean("RAIN_ANN").alias("PRECIPITACAO_ANUAL_MEDIA"),
        mean("TEMP_JUN_SEP").alias("TEMP_MEDIA_JUN_SEP")
    )

def aggregate_yield_volatility(df: DataFrame) -> DataFrame:
    """Calcula volatilidade (risco) da cultura na região."""
    volatilidade_df = df.groupBy("LOCATION_ID", "CROP").agg(
        mean("YIELD").alias("RENDIMENTO_MEDIO"),
        stddev("YIELD").alias("RENDIMENTO_STD_DEV"),
        count("YIELD").alias("CONTAGEM_REGISTROS")
    )
    
    min_registros = 3
    volatilidade_df = volatilidade_df.filter(col("CONTAGEM_REGISTROS") >= min_registros)
    
    # Nome limpo sem parenteses para facilitar validação e SQL
    volatilidade_df = volatilidade_df.withColumn("COEF_VARIACAO",
        (when(col("RENDIMENTO_MEDIO") != 0,
             (col("RENDIMENTO_STD_DEV") / col("RENDIMENTO_MEDIO")))
        .otherwise(0)) * 100
    ).fillna(0).orderBy(col("COEF_VARIACAO").desc())
    
    return volatilidade_df

def create_feature_store(df_silver: DataFrame, df_volatility: DataFrame) -> DataFrame:
    """
    Cria a Feature Store unindo dados transacionais da Silver 
    com métricas agregadas da Gold (ex: volatilidade histórica).
    """
    print("--- Gerando Feature Store ---")
    # Seleciona apenas colunas relevantes da volatilidade para enriquecer
    df_features_gold = df_volatility.select("LOCATION_ID", "CROP", "COEF_VARIACAO")
    
    # Join Left para manter todos os dados da Silver e adicionar contexto histórico
    df_fs = df_silver.join(df_features_gold, on=["LOCATION_ID", "CROP"], how="left")
    
    # Preencher nulos em features calculadas (caso seja uma cultura/região nova sem histórico suficiente)
    df_fs = df_fs.fillna(0, subset=["COEF_VARIACAO"])
    
    return df_fs

def main():
    spark = get_spark_session("Gold Layer")
    
    try:
        print(f"Lendo Silver de: {SILVER_PATH}")
        df = spark.read.format("delta").load(SILVER_PATH)
        df.cache() # Cache pois será usada múltiplas vezes

        # Dicionário de agregações
        aggregations = {
            "producao_anual_cultura": aggregate_production_annual,
            "desempenho_regiao_cultura": aggregate_region_performance,
            "analise_sazonal_clima": aggregate_seasonal_analysis,
            "tendencia_anual_rendimento": aggregate_yield_trend,
            "benchmark_regional_rendimento": aggregate_regional_benchmark,
            "perfil_climatico_regiao_cultura": aggregate_climate_profile,
            "volatilidade_rendimento_regiao": aggregate_yield_volatility
        }

        df_volatility = None # Variável para guardar o DF de volatilidade para uso na Feature Store

        # Executa e salva cada agregação
        for name, func in aggregations.items():
            print(f"Processando agregação: {name}...")
            agg_df = func(df)
            
            output_path = f"{GOLD_PATH}/{name}.delta"
            agg_df.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(output_path)
            print(f"-> Salvo em: {output_path}")
            
            # Captura o DF de volatilidade para a Feature Store
            if name == "volatilidade_rendimento_regiao":
                df_volatility = agg_df

        # --- GERAÇÃO DA FEATURE STORE ---
        # Necessária para a validação Gold/ML
        if df_volatility:
            df_fs = create_feature_store(df, df_volatility)
            df_fs.write.format("delta").mode("overwrite").option("mergeSchema", "true").save(FS_PATH)
            print(f"Feature Store salva em: {FS_PATH}")
        else:
            print("AVISO: DataFrame de volatilidade não gerado. Feature Store ignorada.")

        df.unpersist()
        print("--- Lógica Gold (Spark) Concluída ---")
        
    except Exception as e:
        print(f"ERRO CRÍTICO na camada Gold: {e}")
        raise e
    finally:
        spark.stop()

if __name__ == "__main__":
    main()