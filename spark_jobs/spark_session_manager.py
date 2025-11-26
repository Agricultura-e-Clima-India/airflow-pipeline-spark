# spark_session_manager.py
from pyspark.sql import SparkSession

def get_spark_session(app_name: str):
    """
    Cria e retorna uma SparkSession com os pacotes Delta Lake e PostgreSQL configurados.
    """
    # ATENÇÃO: Adicionado 'org.postgresql:postgresql:42.6.0' na configuração de pacotes.
    # Isso instrui o Spark a baixar o driver JDBC do repositório Maven automaticamente.
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("local[*]") \
        .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.1.0,org.postgresql:postgresql:42.6.0") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()
    return spark