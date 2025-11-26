from sqlalchemy import text
from db_setup.config import get_engine

# SQL Completo para criar o Schema Estrela e as Tabelas Gold
SQL_SCRIPT = """
-- Limpar tabelas existentes para garantir idempotência
DROP TABLE IF EXISTS fato_producao CASCADE;
DROP TABLE IF EXISTS dim_regiao CASCADE;
DROP TABLE IF EXISTS dim_cultura CASCADE;
DROP TABLE IF EXISTS dim_temporada CASCADE;

-- Tabelas Gold (Drops)
DROP TABLE IF EXISTS producao_anual_cultura CASCADE;
DROP TABLE IF EXISTS desempenho_regiao_cultura CASCADE;
DROP TABLE IF EXISTS analise_sazonal_clima CASCADE;
DROP TABLE IF EXISTS tendencia_anual_rendimento CASCADE;
DROP TABLE IF EXISTS benchmark_regional_rendimento CASCADE;
DROP TABLE IF EXISTS perfil_climatico_regiao_cultura CASCADE;
DROP TABLE IF EXISTS volatilidade_rendimento_regiao CASCADE;

-- ==========================================
-- DIMENSÕES (SCHEMA ESTRELA)
-- ==========================================
CREATE TABLE dim_regiao (
    id_regiao BIGINT PRIMARY KEY,
    "LOCATION_ID" TEXT,
    "REGION" TEXT,
    "DISTRICT" TEXT
);

CREATE TABLE dim_cultura (
    id_cultura BIGINT PRIMARY KEY,
    "CROP" TEXT
);

CREATE TABLE dim_temporada (
    id_temporada BIGINT PRIMARY KEY,
    "SEASON" TEXT
);

-- ==========================================
-- FATO (SCHEMA ESTRELA)
-- ==========================================
CREATE TABLE fato_producao (
    id_regiao BIGINT REFERENCES dim_regiao(id_regiao),
    id_cultura BIGINT REFERENCES dim_cultura(id_cultura),
    id_temporada BIGINT REFERENCES dim_temporada(id_temporada),
    "YEAR" INTEGER,
    "AREA" REAL,
    "PRODUCTION" REAL,
    "YIELD" REAL,
    "data_ingestao" TIMESTAMP,
    "data_processamento" TIMESTAMP,
    "RAIN_ANN" REAL, 
    "RAIN_JAN_FEB" REAL, "RAIN_MAR_MAY" REAL, 
    "RAIN_JUN_SEP" REAL, "RAIN_OCT_DEC" REAL,
    "TEMP_ANNUAL" REAL, 
    "TEMP_JAN_FEB" REAL, "TEMP_MAR_MAY" REAL, 
    "TEMP_JUN_SEP" REAL, "TEMP_OCT_DEC" REAL
);

-- Índices para performance
CREATE INDEX IF NOT EXISTS idx_fato_regiao ON fato_producao (id_regiao);
CREATE INDEX IF NOT EXISTS idx_fato_cultura ON fato_producao (id_cultura);
CREATE INDEX IF NOT EXISTS idx_fato_temporada ON fato_producao (id_temporada);

-- ==========================================
-- TABELAS AGREGADAS (GOLD)
-- ==========================================

CREATE TABLE IF NOT EXISTS producao_anual_cultura (
    "YEAR" INTEGER,
    "CROP" VARCHAR(255),
    "AREA_TOTAL_PLANTADA" DECIMAL,
    "PRODUCAO_TOTAL" DECIMAL,
    "RENDIMENTO_PONDERADO" DECIMAL
);

CREATE TABLE IF NOT EXISTS desempenho_regiao_cultura (
    "LOCATION_ID" VARCHAR(255),
    "CROP" VARCHAR(255),
    "AREA_TOTAL" DECIMAL,
    "PRODUCAO_TOTAL" DECIMAL,
    "RENDIMENTO_MEDIO_LOCAL" DECIMAL
);

CREATE TABLE IF NOT EXISTS analise_sazonal_clima (
    "SEASON" VARCHAR(255),
    "CROP" VARCHAR(255),
    "PRODUCAO_MEDIA" DECIMAL,
    "RENDIMENTO_MEDIO" DECIMAL,
    "TEMP_MEDIA_JUN_SEP" DECIMAL,
    "PRECIPITACAO_MEDIA_JUN_SEP" DECIMAL
);

CREATE TABLE IF NOT EXISTS tendencia_anual_rendimento (
    "CROP" VARCHAR(255),
    "YEAR" INTEGER,
    "RENDIMENTO_MEDIO" DECIMAL,
    "CRESCIMENTO_ANUAL_PCT" DECIMAL
);

CREATE TABLE IF NOT EXISTS benchmark_regional_rendimento (
    "LOCATION_ID" VARCHAR(255),
    "CROP" VARCHAR(255),
    "RENDIMENTO_MEDIO_LOCAL" DECIMAL,
    "RENDIMENTO_MEDIO_NACIONAL" DECIMAL,
    "DIFERENCA_MEDIA_PCT" DECIMAL
);

CREATE TABLE IF NOT EXISTS perfil_climatico_regiao_cultura (
    "LOCATION_ID" VARCHAR(255),
    "CROP" VARCHAR(255),
    "RENDIMENTO_MEDIO" DECIMAL,
    "PRECIPITACAO_ANUAL_MEDIA" DECIMAL,
    "TEMP_MEDIA_JUN_SEP" DECIMAL
);

CREATE TABLE IF NOT EXISTS volatilidade_rendimento_regiao (
    "LOCATION_ID" VARCHAR(255),
    "CROP" VARCHAR(255),
    "RENDIMENTO_MEDIO" DECIMAL,
    "RENDIMENTO_STD_DEV" DECIMAL,
    "CONTAGEM_REGISTROS" BIGINT,
    "COEF_VARIACAO" DECIMAL
);

"""

def create_tables():
    """
    Executa o script DDL usando uma transação explícita.
    """
    print("--- Executing DDL scripts ---")
    engine = get_engine()
    
    with engine.connect() as connection:
        with connection.begin():
            connection.execute(text(SQL_SCRIPT))
                
    print("--- Tables Verified/Created Successfully ---")

def main():
    try:
        create_tables()
    except Exception as e:
        print(f"ERRO ao criar schema: {e}")
        raise e

if __name__ == "__main__":
    main()
  