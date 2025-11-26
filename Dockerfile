# Usando uma versão estável do Airflow com Python
FROM apache/airflow:2.10.2-python3.10

USER root

# Instala OpenJDK-17 (Necessário para o Spark) e utilitários
RUN apt-get update \
  && apt-get install -y --no-install-recommends \
         openjdk-17-jre-headless \
         procps \
  && apt-get autoremove -yqq --purge \
  && apt-get clean \
  && rm -rf /var/lib/apt/lists/*

# Define JAVA_HOME
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

# Copia e instala as dependências Python
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt \
  && pip install --upgrade --no-cache-dir kaggle kagglehub \
  && rm -rf /tmp/pip*