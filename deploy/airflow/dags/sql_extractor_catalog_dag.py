"""Catalog-driven Airflow DAG factory for headless `sql-extractor` containers.

Reads `entries.json` (mounted or synced from your repo/ConfigMap/volume) and
creates one Airflow DAG per `schedule` tag present on enabled catalog entries.

Two container operator backends are supported via `SQL_EXTRACTOR_OPERATOR`:
- `kubernetes` (default): uses `KubernetesPodOperator`.
- `docker`: uses `DockerOperator` (for local/VM Docker Compose deployments).

Two execution modes are supported via `SQL_EXTRACTOR_EXECUTION_MODE`:
- `per_table` (default, Option 2): one container task per table (ordered by
  `priority` descending) using `--tables "<schema>.<table>"`.
- `batch` (Option 1): one container task per schedule tag using
  `--schedule <tag>` and `--concurrency`.
"""

from __future__ import annotations

import json
import logging
import os
import re
import shlex
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

from airflow import DAG
from airflow.models.param import Param

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Configuration (override via Airflow worker environment variables)
# ---------------------------------------------------------------------------
OPERATOR_BACKEND = os.environ.get("SQL_EXTRACTOR_OPERATOR", "kubernetes").lower()  # "kubernetes" | "docker"
IMAGE = os.environ.get("SQL_EXTRACTOR_IMAGE", "ghcr.io/arthursteijn/sql-extractor:headless")
IMAGE_PULL_POLICY = os.environ.get("SQL_EXTRACTOR_IMAGE_PULL_POLICY", "IfNotPresent")

# Kubernetes settings (used when SQL_EXTRACTOR_OPERATOR=kubernetes)
K8S_NAMESPACE = os.environ.get("SQL_EXTRACTOR_K8S_NAMESPACE", "data-pipelines")
K8S_SECRET_NAME = os.environ.get("SQL_EXTRACTOR_K8S_SECRET", "sql-extractor-secrets")
K8S_SERVICE_ACCOUNT = os.environ.get("SQL_EXTRACTOR_K8S_SERVICE_ACCOUNT", "").strip() or None
CATALOG_CONFIGMAP_NAME = os.environ.get("SQL_EXTRACTOR_CATALOG_CONFIGMAP", "sql-extractor-catalog")
CATALOG_PVC_NAME = os.environ.get("SQL_EXTRACTOR_CATALOG_PVC", "").strip()

# Docker settings (used when SQL_EXTRACTOR_OPERATOR=docker)
DOCKER_URL = os.environ.get("SQL_EXTRACTOR_DOCKER_URL", "unix://var/run/docker.sock")
DOCKER_NETWORK = os.environ.get("SQL_EXTRACTOR_DOCKER_NETWORK", "sql_extractor_airflow")
DOCKER_CATALOG_VOLUME = os.environ.get("SQL_EXTRACTOR_CATALOG_VOLUME", "sql_extractor_catalog")
DOCKER_OUTPUT_VOLUME = os.environ.get("SQL_EXTRACTOR_OUTPUT_VOLUME", "sql_extractor_output")

# Path where the Airflow scheduler/DAG parser can read entries.json
CATALOG_JSON_PATH = Path(
    os.environ.get("SQL_EXTRACTOR_CATALOG_PATH", "/opt/airflow/dags/catalog/entries.json")
)

# Container paths & destination
CONTAINER_CATALOG_DIR = "/etc/sql-extractor/catalog"
OUTPUT_URI = os.environ.get("SQL_EXTRACTOR_OUTPUT_URI", "abfss://raw@myaccount.dfs.core.windows.net/sql")
EXECUTION_MODE = os.environ.get("SQL_EXTRACTOR_EXECUTION_MODE", "per_table")  # "per_table" | "batch"
READ_ONLY_CATALOG = os.environ.get("SQL_EXTRACTOR_NO_CATALOG_SAVE", "true").lower() in {
    "1",
    "true",
    "yes",
}
BATCH_SIZE = int(os.environ.get("SQL_EXTRACTOR_BATCH_SIZE", "50000"))
BATCH_CONCURRENCY = int(os.environ.get("SQL_EXTRACTOR_CONCURRENCY", "4"))

# Map catalog `schedule` tags -> Airflow cron expressions
SCHEDULE_CRONS: dict[str, str] = {
    "hourly": "0 * * * *",
    "daily": "0 2 * * *",
    "weekly": "0 3 * * 0",
}

FORWARDED_ENV_KEYS = (
    "MSSQL_CONN",
    "SQL_EXTRACTOR_CONNECTOR",
    "ADBC_DRIVER",
    "ADBC_DRIVER_PATH",
    "SQL_EXTRACTOR_PARTITIONS",
    "SQL_EXTRACTOR_TARGET_FILE_SIZE_MB",
    "SQL_EXTRACTOR_PARQUET_COMPRESSION",
    "RUST_LOG",
    "AZURE_CLIENT_ID",
    "AZURE_CLIENT_SECRET",
    "AZURE_TENANT_ID",
    "AZURE_STORAGE_TOKEN",
    "ONELAKE_BEARER_TOKEN",
    "AZURE_STORAGE_ACCOUNT_KEY",
    "AZURE_STORAGE_SAS_TOKEN",
    "SQL_EXTRACTOR_AZURE_AUTH",
)


def _sanitize_task_id(raw: str) -> str:
    return re.sub(r"[^a-zA-Z0-9_.-]+", "_", raw).strip("_")[:250]


def _load_entries_by_schedule(catalog_path: Path) -> dict[str, list[dict[str, Any]]]:
    if not catalog_path.exists():
        logger.warning(
            "Catalog file %s not found during DAG parse; no sql-extractor DAGs generated.",
            catalog_path,
        )
        return {}

    try:
        entries = json.loads(catalog_path.read_text(encoding="utf-8"))
    except Exception:
        logger.exception("Failed to parse catalog file %s", catalog_path)
        return {}

    grouped: dict[str, list[dict[str, Any]]] = {}
    for entry in entries:
        if not entry.get("enabled", True):
            continue
        tag = entry.get("schedule")
        if not tag:
            continue
        grouped.setdefault(str(tag), []).append(entry)

    for items in grouped.values():
        items.sort(key=lambda e: int(e.get("priority", 0)), reverse=True)
    return grouped


def _build_extract_args(
    schedule_tag: str,
    table_name: str | None = None,
    concurrency: int = 1,
) -> list[str]:
    args: list[str] = [
        "extract",
        "--catalog-dir",
        CONTAINER_CATALOG_DIR,
        "--output",
        OUTPUT_URI,
        "--format",
        "delta",
        "--batch-size",
        str(BATCH_SIZE),
        "--concurrency",
        str(concurrency),
        "--schedule",
        schedule_tag,
    ]
    if table_name:
        args.extend(["--tables", table_name])
    if READ_ONLY_CATALOG:
        args.append("--no-catalog-save")
    return args


def _build_docker_command(
    schedule_tag: str,
    table_name: str | None = None,
    concurrency: int = 1,
) -> str:
    quoted = " ".join(
        shlex.quote(a)
        for a in _build_extract_args(schedule_tag, table_name=table_name, concurrency=concurrency)
    )
    return (
        f"exec sql-extractor {quoted}"
        "{% if params.force_full %} --force-full{% endif %}"
        "{% if params.track_deletes %} --track-deletes{% endif %}"
        "{% if params.auto_reseed_on_gap %} --auto-reseed-on-gap{% endif %}"
    )


def _forwarded_docker_env() -> dict[str, str]:
    env = {"RUST_LOG": "info,rust_sql_extractor=info,buoyant_kernel=warn,datafusion=warn"}
    for key in FORWARDED_ENV_KEYS:
        val = os.environ.get(key)
        if val:
            env[key] = val
    return env


def _make_k8s_task(
    task_id: str,
    schedule_tag: str,
    table_name: str | None = None,
    concurrency: int = 1,
):
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
    from kubernetes.client import models as k8s

    catalog_volume = (
        k8s.V1Volume(
            name="catalog",
            persistent_volume_claim=k8s.V1PersistentVolumeClaimVolumeSource(
                claim_name=CATALOG_PVC_NAME
            ),
        )
        if CATALOG_PVC_NAME
        else k8s.V1Volume(
            name="catalog",
            config_map=k8s.V1ConfigMapVolumeSource(name=CATALOG_CONFIGMAP_NAME),
        )
    )
    volumes = [catalog_volume]
    mounts = [
        k8s.V1VolumeMount(
            name="catalog",
            mount_path=CONTAINER_CATALOG_DIR,
            read_only=READ_ONLY_CATALOG,
        )
    ]

    raw_args = _build_extract_args(schedule_tag, table_name=table_name, concurrency=concurrency) + [
        "{% if params.force_full %}--force-full{% endif %}",
        "{% if params.track_deletes %}--track-deletes{% endif %}",
        "{% if params.auto_reseed_on_gap %}--auto-reseed-on-gap{% endif %}",
    ]
    shell_cmd = (
        'args=(); for a in "$@"; do [ -n "$a" ] && args+=("$a"); done; '
        'exec sql-extractor "${args[@]}"'
    )

    return KubernetesPodOperator(
        task_id=task_id,
        name=_sanitize_task_id(f"sql-extractor-{task_id}").lower().replace("_", "-")[:63],
        namespace=K8S_NAMESPACE,
        service_account_name=K8S_SERVICE_ACCOUNT,
        image=IMAGE,
        image_pull_policy=IMAGE_PULL_POLICY,
        cmds=["sh", "-c", shell_cmd, "--"],
        arguments=raw_args,
        env_from=[
            k8s.V1EnvFromSource(
                secret_ref=k8s.V1SecretEnvSource(name=K8S_SECRET_NAME)
            )
        ],
        env_vars=[
            k8s.V1EnvVar(
                name="RUST_LOG",
                value="info,rust_sql_extractor=info,buoyant_kernel=warn,datafusion=warn",
            ),
        ],
        volumes=volumes,
        volume_mounts=mounts,
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "500m", "memory": "1Gi"},
            limits={"cpu": "2000m", "memory": "4Gi"},
        ),
        is_delete_operator_pod=True,
        get_logs=True,
        in_cluster=True,
    )


def _make_docker_task(
    task_id: str,
    schedule_tag: str,
    table_name: str | None = None,
    concurrency: int = 1,
):
    from airflow.providers.docker.operators.docker import DockerOperator
    from docker.types import Mount

    mounts = [
        Mount(
            source=DOCKER_CATALOG_VOLUME,
            target=CONTAINER_CATALOG_DIR,
            type="volume",
            read_only=READ_ONLY_CATALOG,
        )
    ]
    if "://" not in OUTPUT_URI:
        mounts.append(
            Mount(
                source=DOCKER_OUTPUT_VOLUME,
                target=OUTPUT_URI,
                type="volume",
                read_only=False,
            )
        )

    return DockerOperator(
        task_id=task_id,
        image=IMAGE,
        api_version="auto",
        auto_remove="force",
        docker_url=DOCKER_URL,
        network_mode=DOCKER_NETWORK,
        mount_tmp_dir=False,
        entrypoint=["sh", "-c"],
        command=[_build_docker_command(schedule_tag, table_name=table_name, concurrency=concurrency)],
        mounts=mounts,
        environment=_forwarded_docker_env(),
    )


def _make_container_task(
    task_id: str,
    schedule_tag: str,
    table_name: str | None = None,
    concurrency: int = 1,
):
    if OPERATOR_BACKEND == "docker":
        return _make_docker_task(task_id, schedule_tag, table_name=table_name, concurrency=concurrency)
    return _make_k8s_task(task_id, schedule_tag, table_name=table_name, concurrency=concurrency)


def _create_dag(schedule_tag: str, entries: list[dict[str, Any]]) -> DAG:
    cron = SCHEDULE_CRONS.get(schedule_tag)
    if not cron:
        logger.warning(
            "No cron mapping in SCHEDULE_CRONS for catalog schedule %r; DAG will be manual-only.",
            schedule_tag,
        )

    dag = DAG(
        dag_id=f"sql_extractor_{_sanitize_task_id(schedule_tag)}",
        description=f"Headless sql-extractor pipeline for catalog schedule '{schedule_tag}'",
        schedule=cron,
        start_date=datetime(2026, 1, 1),
        catchup=False,
        max_active_runs=1,
        default_args={
            "owner": "data-engineering",
            "retries": 2,
            "retry_delay": timedelta(minutes=5),
            "retry_exponential_backoff": True,
        },
        params={
            "force_full": Param(False, type="boolean", description="Ignore incremental state and run full extract"),
            "track_deletes": Param(False, type="boolean", description="Apply CDC/CT deletes via Delta merge"),
            "auto_reseed_on_gap": Param(False, type="boolean", description="Auto-reseed full extract if retention expired"),
        },
        tags=["sql-extractor", f"schedule:{schedule_tag}"],
    )

    with dag:
        if EXECUTION_MODE == "batch":
            _make_container_task(
                task_id=f"extract_{_sanitize_task_id(schedule_tag)}",
                schedule_tag=schedule_tag,
                concurrency=BATCH_CONCURRENCY,
            )
        else:
            # Option 2: one container task per enabled catalog table.
            # Note: If `entries.json` is not readable by the Airflow scheduler,
            # you can replace this static loop with a discovery task running
            # `sql-extractor tables --schedule <tag> --format json` (pushed to XCom)
            # followed by `.expand()` dynamic task mapping.
            for entry in entries:
                full_name = f"{entry['schema']}.{entry['table']}"
                _make_container_task(
                    task_id=_sanitize_task_id(f"extract_{full_name}"),
                    schedule_tag=schedule_tag,
                    table_name=full_name,
                    concurrency=1,
                )

    return dag


for _tag, _table_entries in _load_entries_by_schedule(CATALOG_JSON_PATH).items():
    _dag = _create_dag(_tag, _table_entries)
    globals()[_dag.dag_id] = _dag
