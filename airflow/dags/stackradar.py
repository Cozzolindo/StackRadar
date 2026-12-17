"""DAG do StackRadar: coleta a API do Remotive e monta silver e gold.

Cada task sobe um container da imagem "stackradar" (a mesma do `docker compose run pipeline`)
e roda uma camada só, via `python -m pipeline --step <camada>`. O Airflow não precisa ter
Spark nem Java: ele só pede ao Docker do host para criar os containers, na ordem certa.
"""
import os
from datetime import datetime

from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sdk import DAG
from docker.types import Mount

# Caminho da pasta data/ NO HOST (o WSL), não dentro do container do Airflow: quem cria o
# container do pipeline e monta a pasta é o Docker do host, então ele precisa do caminho dele.
HOST_DATA_DIR = os.environ["STACKRADAR_HOST_DATA_DIR"]

with DAG(
    dag_id="stackradar",
    description="Remotive API -> bronze -> silver -> gold",
    # None = só roda quando alguém dispara (botão Trigger). O agendamento diário entra no passo 4.
    schedule=None,
    start_date=datetime(2026, 12, 1),
    catchup=False,
    tags=["stackradar", "elt"],
) as dag:

    def pipeline_step(step):
        return DockerOperator(
            task_id=step,
            image="stackradar",
            command=["python", "-m", "pipeline", "--step", step],
            # Fala com o Docker do host pelo socket montado no container do scheduler.
            docker_url="unix://var/run/docker.sock",
            # Mesmo bind mount do docker-compose: bronze/silver/gold continuam em ./data.
            mounts=[Mount(source=HOST_DATA_DIR, target="/app/data", type="bind")],
            # Sem isso, o operator tenta montar uma pasta temporária que só existe dentro do
            # container do Airflow e o Docker do host não encontra.
            mount_tmp_dir=False,
            # Apaga o container quando dá certo; se falhar, ele fica para você inspecionar.
            auto_remove="success",
        )

    extract = pipeline_step("extract")
    silver = pipeline_step("silver")
    gold = pipeline_step("gold")

    # Silver só roda se o extract deu certo; gold só se a silver deu certo.
    extract >> silver >> gold
