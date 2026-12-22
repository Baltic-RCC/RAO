"""Manual validation of curative remedial actions (Baltic-RCC/RAO#52): re-publishes the archived SAR of a CSA run
unchanged to the RAO input queue, with headers that make RAO optimize only the selected remedial actions, as curative
actions on one contingency, in the topology stage. RAO keeps its violation filter, the contingency must have a
violation in the SAR. Fire-and-forget: results go to rao-results and logs to rao-logs as usual, tagged
trigger=manual-validation, find them with the printed message id.

Credentials come from the environment, names as in config/.example.env: MINIO_SERVER, MINIO_USERNAME, MINIO_PASSWORD,
RMQ_SERVER, RMQ_PORT, RMQ_VHOST, RMQ_USERNAME, RMQ_PASSWORD.

    python scripts/manual_rao.py --sar-reference CSA/ID/20261130/SAR_20261130_ID_09_<uuid>.xml
        --content-reference <CGM reference> --scenario-time 2026-11-30T22:30:00Z --time-horizon ID --run-id 09
        --contingency-id <contingency mRID> --ra-mrids <RA mRID>,<RA mRID>

Needs only pika, minio, loguru, pydantic-settings, lxml, requests and aniso8601: pandas, pypowsybl and the RAO
handlers are never imported.
"""
import argparse
import os
import sys
import types
import uuid
from datetime import datetime, timedelta
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT))

# Importing the config package sets up the RAO logging (config/__init__.py), which needs pypowsybl and elasticsearch.
# Only its settings module is used here, the package is registered without running its __init__
if "config" not in sys.modules:
    config_package = types.ModuleType("config")
    config_package.__path__ = [str(REPO_ROOT / "config")]
    sys.modules["config"] = config_package

import pika  # noqa: E402
from loguru import logger  # noqa: E402
from config.settings import RmqSettings  # noqa: E402
from rao.settings import OperatorConsumerSettings, RaoHandlerSettings  # noqa: E402

DEFAULT_QUEUE = OperatorConsumerSettings.model_fields["rmq_queue_in"].default
LOADFLOW_SETTINGS_HEADER = RaoHandlerSettings.model_fields["loadflow_settings_header"].default
# Results of this trigger are left out of the SAR generated from RAO results (rao.sar.MANUAL_VALIDATION_TRIGGER)
TRIGGER = "manual-validation"
SOURCE_MODULE = "rao-manual-validation"
# Bucket of the SAR profiles archived by CSA, the SAR reference is the object name in it as exported by CSA
SAR_BUCKET = "opde-confidential-analyses"
# Jenkins build user (build user vars plugin) first, then the user running the script
USERNAME_VARIABLES = ("BUILD_USER_ID", "BUILD_USER", "USERNAME", "USER")


def parse_scenario_time(value: str) -> str:
    """ISO timestamp in UTC (offset 0 or none), passed on as given, RAO parses it with datetime.fromisoformat."""
    try:
        timestamp = datetime.fromisoformat(value.strip())
    except ValueError:
        raise argparse.ArgumentTypeError(f"not an ISO timestamp: '{value}'")
    if timestamp.utcoffset() not in (None, timedelta(0)):
        raise argparse.ArgumentTypeError(f"not in UTC: '{value}'")
    return value.strip()


def parse_ra_mrids(value: str) -> list[str]:
    """Comma separated remedial action mRIDs, stripped, duplicates removed (order kept)."""
    mrids = list(dict.fromkeys(i.strip() for i in value.split(",") if i.strip()))
    if not mrids:
        raise argparse.ArgumentTypeError("no remedial action mRID given")
    return mrids


def not_empty(value: str) -> str:
    if not value.strip():
        raise argparse.ArgumentTypeError("must not be empty")
    return value.strip()


def default_username() -> str:
    return next((os.environ[name] for name in USERNAME_VARIABLES if os.environ.get(name)), "unknown")


def build_headers(args: argparse.Namespace, message_id: str) -> dict:
    """RMQ headers of the re-published SAR, the manual ones are read by rao.handlers (MANUAL_*_HEADER)."""
    headers = {
        "content-reference": args.content_reference,
        "scenario-time": args.scenario_time,
        "time-horizon": args.time_horizon,
        "run-id": args.run_id,
        "manual-contingency-id": args.contingency_id,
        "manual-ra-ids": ",".join(args.ra_mrids),
        "trigger": TRIGGER,
        "username": (args.username or "").strip() or default_username(),
        "message-id": message_id,
        "source-module": SOURCE_MODULE,
    }
    if loadflow_settings := (args.loadflow_settings or "").strip():
        headers[LOADFLOW_SETTINGS_HEADER] = loadflow_settings
    return headers


def download_sar(reference: str) -> bytes:
    # Imported here, the MinIO settings need the credentials on import (--help works without them)
    from integrations.s3_storage import S3Minio

    logger.info(f"Downloading SAR from bucket {SAR_BUCKET}: {reference}")
    content = S3Minio().download_object(bucket_name=SAR_BUCKET, object_name=reference)
    if content is None:
        raise SystemExit(f"SAR not found in bucket {SAR_BUCKET}: {reference}")
    return content


def publish(body: bytes, headers: dict, queue: str):
    """Publish persistent to the queue through the default exchange, confirmed by the broker (fails if not routed)."""
    settings = RmqSettings()
    credentials = pika.PlainCredentials(settings.rmq_username, settings.rmq_password.get_secret_value())
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=settings.rmq_server,
                                                                   port=settings.rmq_port,
                                                                   virtual_host=settings.rmq_vhost,
                                                                   credentials=credentials))
    try:
        channel = connection.channel()
        channel.confirm_delivery()
        channel.basic_publish(exchange="",
                              routing_key=queue,
                              body=body,
                              properties=pika.BasicProperties(headers=headers,
                                                              delivery_mode=2,
                                                              content_type="application/octet-stream"),
                              mandatory=True)
    finally:
        connection.close()
    logger.info(f"SAR ({len(body)} bytes) published to queue {queue}")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--sar-reference", required=True, type=not_empty,
                        help=f"archived SAR of the CSA run as exported by CSA (CSA/ID/...), in bucket {SAR_BUCKET}")
    parser.add_argument("--content-reference", required=True, type=not_empty, help="CGM reference of the CSA run")
    parser.add_argument("--scenario-time", required=True, type=parse_scenario_time,
                        help="ISO timestamp in UTC, e.g. 2026-11-30T22:30:00Z")
    parser.add_argument("--time-horizon", required=True, choices=["ID", "1D"])
    parser.add_argument("--run-id", required=True, type=not_empty, help="run id of the CSA run, e.g. 09")
    parser.add_argument("--contingency-id", required=True, type=not_empty, help="contingency mRID")
    parser.add_argument("--ra-mrids", required=True, type=parse_ra_mrids,
                        help="comma separated GridStateAlterationRemedialAction mRIDs of the remedial action lists")
    parser.add_argument("--loadflow-settings", help="loadflow settings key, the RAO default when not given")
    parser.add_argument("--username", help=f"who validates, default from {', '.join(USERNAME_VARIABLES)}")
    parser.add_argument("--queue", default=DEFAULT_QUEUE, help=f"RAO input queue, default {DEFAULT_QUEUE}")
    args = parser.parse_args()

    message_id = str(uuid.uuid4())
    headers = build_headers(args, message_id)
    logger.info(f"Manual validation headers: {headers}")

    publish(body=download_sar(args.sar_reference), headers=headers, queue=args.queue)

    print(f"--- Published manual validation, message-id: {message_id}")
    print(f"--- Kibana filters, results in rao-results*: rmq.message-id : \"{message_id}\"")
    print(f"---                logs in rao-logs*:       message-id : \"{message_id}\"")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        # Local run emulating the parametrized Jenkins job: fill in the job parameters, each is passed as the argument
        # of the same name (SAR_REFERENCE -> --sar-reference), empty ones are left out. Credentials (MINIO_*, RMQ_*)
        # come from the environment or config/.env. Publishes for real, RAO optimizes the message
        jenkins_parameters = {
            "SAR_REFERENCE": "CSA/ID/20261130/SAR_20261130_ID_09_<uuid>.xml",  # as exported by CSA, bucket SAR_BUCKET
            "CONTENT_REFERENCE": "<CGM content reference>",
            "SCENARIO_TIME": "2026-11-30T22:30:00Z",
            "TIME_HORIZON": "ID",  # ID or 1D
            "RUN_ID": "09",
            "CONTINGENCY_ID": "<contingency mRID>",
            "RA_MRIDS": "<RA mRID 1>,<RA mRID 2>",
            "LOADFLOW_SETTINGS": "",  # optional, the RAO default when empty
            "USERNAME": "",  # optional, default from BUILD_USER_ID, BUILD_USER, USERNAME, USER
            "QUEUE": "",  # optional, default rao.violations
        }
        for name, value in jenkins_parameters.items():
            if value:
                sys.argv += [f"--{name.lower().replace('_', '-')}", value]
    main()
