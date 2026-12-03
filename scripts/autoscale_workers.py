from argparse import ArgumentParser
from datetime import datetime, timezone
from pathlib import Path
import re
import subprocess
import time

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DOCKER = ["docker", "--context", "desktop-linux"]
COMPOSE = [
    "compose", "--project-directory", str(PROJECT_ROOT),
    "-f", str(PROJECT_ROOT / "compose.yaml"),
    "--project-name", "trabalhoworkflowativ2",
]
MAX_WORKERS = 5
POLL_SECONDS = 3
IDLE_SECONDS = 15
BATCH_SIZE = 5
BASELINE_SECONDS = 9

DEMAND_QUERY = """
    SELECT count(*) FILTER (WHERE dag_id = 'marketplace_pipeline'
                        AND state IN ('scheduled', 'queued')),
        count(*) FILTER (WHERE dag_id = 'marketplace_pipeline'
                        AND state IN ('running', 'restarting')),
        count(*) + (SELECT count(*) FROM dag_run WHERE state IN ('queued', 'running'))
    FROM task_instance
    WHERE state IN ('scheduled', 'queued', 'running', 'restarting');
"""

WARM_SHUTDOWN = """
import os
from pathlib import Path
import signal

children = Path("/proc/1/task/1/children").read_text().split()
workers = []
for child in children:
    cmdline = Path(f"/proc/{child}/cmdline")
    try:
        command = cmdline.read_bytes()
    except FileNotFoundError:
        continue
    if b"MainProcess" in command and b"celery worker" in command:
        workers.append(int(child))
if len(workers) != 1:
    raise SystemExit("Processo principal do Celery ausente ou ambiguo.")
os.kill(workers[0], signal.SIGTERM)
"""

TRIGGER_BATCH = """
from datetime import datetime, timedelta, timezone
import sys

from airflow.api.common.trigger_dag import trigger_dag

batch_id = sys.argv[1]
batch_size = int(sys.argv[2])
start = datetime.now(timezone.utc) - timedelta(seconds=1)
for index in range(batch_size):
    run = trigger_dag(
        dag_id="marketplace_pipeline",
        run_id=f"{batch_id}_{index + 1}",
        conf={"capture_delay_seconds": 20},
        execution_date=start + timedelta(microseconds=index),
        replace_microseconds=False,
    )
    if run is None:
        raise RuntimeError(f"O disparo {index + 1} nao foi criado.")
"""


def docker(*args: str, input_text: str | None = None) -> str:
    result = subprocess.run(
        [*DOCKER, *args],
        input=input_text,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(result.stderr.strip() or result.stdout.strip() or "Docker falhou.")
    return result.stdout.strip()

def query_metadata(query: str) -> str:
    return docker(
        *COMPOSE, "exec", "-T", "postgres", "psql", "-XAt",
        "-v", "ON_ERROR_STOP=1", "-U", "airflow", "-d", "airflow", "-c", query,
    )


def read_demand() -> tuple[int, int, int]:
    counts = query_metadata(DEMAND_QUERY)
    if not re.fullmatch(r"[0-9]+\|[0-9]+\|[0-9]+", counts):
        raise RuntimeError(f"RuntimeError ao consultar a demanda: {counts!r}")
    waiting, running, busy = map(int, counts.split("|"))
    return waiting, running, busy


def read_workers() -> tuple[list[str], list[str]]:
    entries = docker(
        *COMPOSE, "ps", "--all", "--format", "{{.ID}} {{.State}}", "airflow-worker",
    )
    running = []
    stopped = []
    for line in entries.splitlines():
        container_id, state = line.split()
        if not re.fullmatch(r"[a-f0-9]{12,64}", container_id):
            raise RuntimeError("Identificador de container inesperado.")
        if state == "running":
            running.append(container_id)
        elif state in {"created", "exited"}:
            stopped.append(container_id)
        else:
            raise RuntimeError(f"Worker RuntimeError: {state}.")
    if len(running) > MAX_WORKERS:
        raise RuntimeError("RuntimeError: Laboratório > 5 workers.")
    return running, stopped

def target_workers(current: int, demand: int, busy: int, idle_for: float) -> int:
    if current == 0 or demand > current:
        return max(1, min(MAX_WORKERS, demand))
    if busy == 0 and idle_for >= IDLE_SECONDS and current > 1:
        return current - 1
    return current

def stop_worker(container_id: str) -> None:
    docker("exec", "-i", container_id, "python", "-", input_text=WARM_SHUTDOWN)
    exit_code = docker("container", "wait", container_id)
    if exit_code != "0":
        raise RuntimeError(f"RuntimeError: Worker {container_id} encerrou com código {exit_code}.")
    docker("container", "rm", container_id)

def log(message: str) -> None:
    print(f"[{datetime.now():%H:%M:%S}] {message}", flush=True)

def trigger_batch() -> str:
    batch_id = datetime.now(timezone.utc).strftime("pico_%Y%m%d_%H%M%S_%f")
    docker(
        *COMPOSE, "exec", "-T", "airflow-scheduler", "python", "-", batch_id, str(BATCH_SIZE),
        input_text=TRIGGER_BATCH,
    )
    return batch_id


def verify_batch(batch_id: str, peak: int) -> None:
    run_ids = ", ".join(f"'{batch_id}_{number}'" for number in range(1, BATCH_SIZE + 1))
    result = query_metadata(
        "SELECT count(*), count(*) FILTER (WHERE state = 'success') "
        f"FROM dag_run WHERE dag_id = 'marketplace_pipeline' AND run_id IN ({run_ids});"
    )
    if result != f"{BATCH_SIZE}|{BATCH_SIZE}":
        raise RuntimeError(f"Lote {batch_id} incompleto ou com falhas. Confira os estados no Airflow.")
    if peak != MAX_WORKERS:
        raise RuntimeError(f"O lote terminou, mas o maior número observado foi {peak} workers.")
    log(f"Teste concluído: {BATCH_SIZE}/{BATCH_SIZE} execuções em sucesso, pico de {peak} workers e retorno a 1.")


def main(demo: bool = False) -> None:
    idle_since = None
    last_status = None
    baseline_since = None
    batch_id = None
    peak = 0
    if demo:
        paused = query_metadata("SELECT is_paused FROM dag WHERE dag_id = 'marketplace_pipeline' AND is_active;")
        if paused != "f" or read_demand()[2] != 0:
            raise RuntimeError("O teste exige a DAG habilitada e nenhuma execução em andamento.")
        log("Teste de escala: aguardando a capacidade inicial de 1 worker.")

    while True:
        workers, stopped = read_workers()
        waiting, running, busy = read_demand()
        now = time.monotonic()
        if busy:
            idle_since = None
        elif idle_since is None:
            idle_since = now

        idle_for = 0 if idle_since is None else now - idle_since
        current = len(workers)
        desired = target_workers(current, waiting + running, busy, idle_for)
        status = (current, waiting, running)
        if status != last_status:
            log(f"workers={current} aguardando={waiting} em_execucao={running}")
            last_status = status

        if demo and batch_id is None:
            if current != 1 or busy:
                baseline_since = None
            elif baseline_since is None:
                baseline_since = now
                log(f"Base de 1 worker confirmada. O pico começa em {BASELINE_SECONDS} segundos.")
            elif now - baseline_since >= BASELINE_SECONDS:
                log("Disparando as cinco execuções da DAG.")
                batch_id = trigger_batch()
                log(f"Lote criado: {batch_id}")
                idle_since = None
                continue
        elif demo:
            peak = max(peak, current)
            if busy == 0 and current == 1 and idle_for >= IDLE_SECONDS:
                verify_batch(batch_id, peak)
                return

        if desired > current:
            log(f"Aumento de workers: {current} -> {desired}")
            if stopped:
                docker("container", "rm", *stopped)
            docker(
                *COMPOSE, "up", "-d", "--no-deps", "--no-recreate",
                "--scale", f"airflow-worker={desired}", "airflow-worker",
            )
        elif desired < current:
            log(f"Redução de workers: {current} -> {desired}, com espera pelo encerramento")
            stop_worker(workers[-1])

        time.sleep(POLL_SECONDS)

if __name__ == "__main__":
    parser = ArgumentParser(description="Monitora a escala do Airflow.")
    parser.add_argument("--demo", action="store_true", help="Dispara e verifica um lote de teste.")
    args = parser.parse_args()
    try:
        main(demo=args.demo)
    except KeyboardInterrupt:
        log("Monitoramento encerrado.")
    except (OSError, RuntimeError, ValueError) as error:
        raise SystemExit(f"Escala interrompida: {error}") from error
