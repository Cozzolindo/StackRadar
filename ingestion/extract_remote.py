import logging
from datetime import datetime

from functions.config import TIMEZONE, bronze_path
from functions.utils import atomic_write_json, atomic_write_text, generate_filename, get_session, hash_data

logger = logging.getLogger(__name__)

SOURCE = "remotive"
URL = "https://remotive.com/api/remote-jobs"
HASH_FILE = "_last_hash"  # o '_' no início faz o Spark não ler o arquivo como dado


def fetch_jobs(session):
    response = session.get(URL)
    response.raise_for_status()
    return response.status_code, response.json()


def build_envelope(payload, status, ingested_at):
    jobs = payload["jobs"]
    return {
        "_metadata": {
            "source": SOURCE,
            "endpoint": URL,
            "ingested_at": ingested_at.isoformat(),
            "http_status": status,
            "record_count": len(jobs),
            "payload_hash": hash_data(jobs),
        },
        "payload": payload,
    }


def write_bronze(envelope, ingested_at):
    base_path = bronze_path(SOURCE)/f"ingestion_date={ingested_at.strftime('%Y-%m-%d')}"
    base_path.mkdir(parents=True, exist_ok=True)

    hash_file = base_path/HASH_FILE
    payload_hash = envelope["_metadata"]["payload_hash"]

    if hash_file.exists() and hash_file.read_text() == payload_hash:
        logger.info("Payload unchanged since last run, skipping write.")
        return None

    # Primeiro os dados, depois o hash: uma falha no meio causa regravação, nunca perda de dados.
    file_path = generate_filename(base_path, SOURCE, ingested_at)
    atomic_write_json(file_path, envelope)
    atomic_write_text(hash_file, payload_hash)

    logger.info("Wrote %d jobs to %s", envelope["_metadata"]["record_count"], file_path)
    return file_path


def extract_jobs(session=None):
    # Lê o relógio uma única vez para que a data da partição e o nome do arquivo sempre coincidam.
    ingested_at = datetime.now(TIMEZONE).replace(microsecond=0)
    status, payload = fetch_jobs(session or get_session())
    envelope = build_envelope(payload, status, ingested_at)
    return write_bronze(envelope, ingested_at)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    extract_jobs()
