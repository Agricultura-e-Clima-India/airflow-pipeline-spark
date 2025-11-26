# Pipeline de Dados de Produção Agrícola

Análise de ponta a ponta de dados agrícolas, transformando dados brutos em insights de negócios e modelos de Machine Learning.

## Tabela de Conteúdos
1. [Visão Geral do Projeto](#visão-geral-do-projeto)
2. [Arquitetura e Fluxo de Dados](#arquitetura-e-fluxo-de-dados)
    - [Camada Bronze: Ingestão de Dados Brutos](#camada-bronze-ingestão-de-dados-brutos)
    - [Camada Silver: Limpeza e Validação](#camada-silver-limpeza-e-validação)
    - [Camada Gold: Agregações de Negócios e Feature Store](#camada-gold-agregações-de-negócios-e-feature-store)
3. [Stack de Tecnologia](#stack-de-tecnologia)
4. [Esquema do Banco de Dados](#esquema-do-banco-de-dados)
5. [Como Executar o Projeto](#como-executar-o-projeto)
    - [Pré-requisitos](#pré-requisitos)
    - [Configuração](#configuração)
6. [Estrutura do Projeto](#estrutura-do-projeto)
7. [Análise de Performance e Melhorias Futuras](#análise-de-performance-e-melhorias-futuras)

---

## Visão Geral do Projeto
Este projeto implementa um pipeline de ETL (Extração, Transformação e Carga) de ponta a ponta para processar dados de produção agrícola da Índia. O objetivo é transformar dados brutos (CSV) em um Data Warehouse estruturado e em tabelas agregadas que sirvam tanto para análises de Business Intelligence (BI) quanto para a criação de modelos de Machine Learning (ML).

O pipeline é orquestrado com o **Apache Airflow** e o processamento de dados é realizado com o **Apache Spark**, utilizando o formato **Delta Lake** para garantir a confiabilidade e o versionamento dos dados em cada etapa da transformação.

## Arquitetura e Fluxo de Dados
A pipeline segue a arquitetura **Medallion (Bronze, Silver, Gold)**, que promove a melhoria progressiva da qualidade dos dados à medida que eles se movem através das camadas.

```
          +-----------------+      +----------------+      +-----------------+
          |   Dados Brutos  |      |  Camada Bronze |      |  Camada Silver  |
          |     (CSV)       +----->+ (Delta Lake)   +----->+  (Delta Lake)   |
          +-----------------+      +----------------+      +-----------------+
                                                                   |
                                                                   v
          +-----------------+      +-----------------+      +-----------------+
          |   PostgreSQL    |      |  Camada Gold    |      |   Validação     |
          | (Data Warehouse)<------+ (Delta Lake)   |<-----+    (Great Exp.) |
          +-----------------+      +-----------------+      +-----------------+

```

### Camada Bronze: Ingestão de Dados Brutos
- **Fonte:** Arquivos `APY.csv` e `data`.
- **Processo:** Os dados brutos são lidos e combinados em um único DataFrame Spark. Nenhuma transformação de limpeza é aplicada nesta fase.
- **Saída:** Os dados são salvos em formato Delta Lake no diretório `data/bronze/`. Esta camada serve como um "data lake" de dados brutos, garantindo que a fonte original seja preservada.

### Camada Silver: Limpeza e Validação
- **Fonte:** Camada Bronze.
- **Processo:**
    1.  **Limpeza de Dados:** Nomes de colunas são padronizados, tipos de dados são corrigidos, e valores nulos em colunas críticas são tratados.
    2.  **Remoção de Outliers:** Outliers na coluna `Production` são identificados e removidos usando o método IQR (Intervalo Interquartil).
    3.  **Imputação de Dados:** Valores ausentes em colunas numéricas (`Yield` e `Production`) são preenchidos com a mediana.
    4.  **Validação de Dados:** Após a transformação, um conjunto de expectativas é executado para garantir a qualidade dos dados (ex: valores de `Production` não podem ser negativos).
- **Saída:** Um DataFrame limpo e validado é salvo em formato Delta Lake no diretório `data/silver/`.

### Camada Gold: Agregações de Negócios e Feature Store
- **Fonte:** Camada Silver.
- **Processo:** A camada Gold cria tabelas agregadas para análises específicas de negócios e uma "Feature Store" para modelos de Machine Learning.
- **Tabelas de BI Geradas:**
    1.  `producao_anual_cultura`: Produção total por cultura ao longo dos anos.
    2.  `tendencia_anual_rendimento`: Tendência de rendimento (produção por área) ano a ano.
    3.  `desempenho_regiao_cultura`: Análise de desempenho por região e cultura.
    4.  `volatilidade_rendimento_regiao`: Coeficiente de variação do rendimento por região.
    5.  `benchmark_regional_rendimento`: Comparativo de rendimento entre diferentes regiões.
    6.  `perfil_climatico_regiao_cultura`: Análise de produção por estação do ano.
    7.  `analise_sazonal_clima`: Produção agregada por estação climática.
- **Feature Store:** Uma tabela (`feature_store.delta`) é criada com features prontas para serem usadas em modelos de ML, incluindo o coeficiente de variação.
- **Carga no Data Warehouse:** Após a criação das tabelas Gold, os dados são carregados em um **Data Warehouse PostgreSQL** com um **esquema estrela**.

## Stack de Tecnologia
- **Orquestração:** Apache Airflow
- **Processamento de Dados:** Apache Spark
- **Formato de Tabela:** Delta Lake
- **Data Warehouse:** PostgreSQL
- **Contêineres:** Docker e Docker Compose
- **Validação de Dados:** Great Expectations (utilizada conceitualmente nos scripts de validação)

## Esquema do Banco de Dados
Os dados são carregados em um esquema estrela no PostgreSQL para otimizar consultas analíticas.
- **Tabela Fato:** `fato_producao`
    - Contém as métricas principais (`Production`, `Yield`) e chaves estrangeiras para as dimensões.
- **Tabelas de Dimensão:**
    - `dim_cultura`: Detalhes sobre as culturas.
    - `dim_regiao`: Detalhes sobre os estados e distritos.
    - `dim_data`: Detalhes sobre o ano da colheita.
    - `dim_estacao`: Detalhes sobre as estações do ano.

Além do esquema estrela, as sete tabelas agregadas da camada Gold também são carregadas no PostgreSQL para acesso direto por ferramentas de BI.

## Como Executar o Projeto

### Pré-requisitos
- Docker
- Docker Compose

### Configuração
1.  **Clone o repositório:**
    ```bash
    git clone <url-do-repositorio>
    cd <diretorio-do-projeto>
    ```

2.  **Configure as variáveis de ambiente:**
    - Renomeie o arquivo `.env~` para `.env`.
    - Preencha o arquivo `config/kaggle.json` com suas credenciais da API do Kaggle (se necessário para baixar os dados).

3.  **Inicie os serviços:**
    Use o Docker Compose para construir e iniciar todos os serviços (Airflow, Spark, PostgreSQL).
    ```bash
    docker-compose up --build
    ```
    - O Airflow UI estará disponível em `http://localhost:8080`.
    - O login padrão é `airflow` / `airflow`.

4.  **Ative o DAG:**
    - Na UI do Airflow, ative o DAG `pipeline_agricultura_fase03`.
    - O pipeline será executado de acordo com o agendamento (`@daily`) ou pode ser acionado manualmente.

## Estrutura do Projeto

```
.
├── config/                # Arquivos de configuração (airflow.cfg, kaggle.json)
├── dags/                  # Definição do DAG do Airflow
│   └── pipeline_agricultura_dag.py
├── data/                  # Dados processados (Bronze, Silver, Gold)
├── db_setup/              # Scripts para configuração do schema do banco
├── spark_jobs/            # Lógica de processamento do Spark para cada camada
│   ├── bronze.py
│   ├── silver.py
│   ├── gold.py
│   ├── load_to_postgres.py
│   ├── validate.py
│   └── spark_session_manager.py
├── docker-compose.yaml    # Orquestração dos contêineres
├── Dockerfile             # Imagem customizada do Airflow
└── requirements.txt       # Dependências Python
```

## Análise de Performance e Melhorias Futuras

Durante a análise do projeto, foi identificada uma **oportunidade crítica de otimização**:

- **Problema Principal:** Os trabalhos Spark estão sendo executados em modo `local` no worker do Airflow, o que limita severamente a performance e não utiliza o poder de processamento distribuído do Spark.
- **Recomendação de Alto Impacto:**
    1.  **Desacoplar o Spark do Airflow:** Migrar do `PythonOperator` para o `SparkSubmitOperator` no Airflow.
    2.  **Utilizar um Cluster Spark:** Configurar um cluster Spark dedicado (Standalone, EMR, Databricks) e submeter os trabalhos a ele.
- **Otimizações Secundárias:**
    - **Otimizar Código Spark:** Evitar `inferSchema`, reparticionar dados para combater o problema de "arquivos pequenos" e refatorar lógicas de agregação e carga.
    - **Otimizar Delta Lake:** Executar o comando `OPTIMIZE` para compactar arquivos.

Estas melhorias transformariam a pipeline de um processo de "nó único" para uma arquitetura verdadeiramente distribuída e escalável.
