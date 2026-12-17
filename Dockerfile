# Imagem base: Debian 12 (bookworm) enxuto com Python 3.12 já instalado.
FROM python:3.12-slim-bookworm

# O Spark roda na JVM, então precisamos do Java (só o runtime, sem compilador).
# Apagar as listas do apt no mesmo RUN deixa a camada menor.
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*

# Variáveis de ambiente válidas dentro de todo container criado desta imagem.
ENV PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    STACKRADAR_DATA_DIR=/app/data

# Pasta de trabalho: os comandos seguintes rodam a partir daqui.
WORKDIR /app

# 1º só o pyproject.toml: enquanto ele não mudar, o Docker reaproveita
# a camada das dependências (a mais demorada) mesmo que o código mude.
COPY pyproject.toml .
RUN pip install "requests>=2.31" "pyspark==4.1.1" "delta-spark==4.3.1"

# Abre (e fecha) uma sessão Spark com Delta durante o build: isso força o download
# dos jars do Delta para o cache do Ivy, que fica salvo nesta camada da imagem.
# Sem isso, todo container novo baixaria os jars de novo ao iniciar.
# Fica antes do COPY do código para não ser refeito a cada mudança num .py.
RUN python -c "from delta import configure_spark_with_delta_pip as c; from pyspark.sql import SparkSession as S; c(S.builder.master('local[1]')).getOrCreate().stop()"

# 2º o código. Instalação editável (-e) para que functions/config.py
# continue achando a pasta seeds/ relativa ao projeto.
COPY functions/ functions/
COPY ingestion/ ingestion/
COPY transformations/ transformations/
COPY seeds/ seeds/
COPY pipeline.py .
RUN pip install --no-deps -e .

# Comando padrão ao rodar o container (pode ser trocado no docker run).
CMD ["python", "-m", "pipeline"]
