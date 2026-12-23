"""Manual validation of curative remedial actions (Baltic-RCC/RAO#52): runs the RAO virtual operator here for one
contingency of a past CSA run, with only the selected remedial actions, as curative actions in the topology stage, and
publishes its optimization task to the RAO optimizer workers. RAO keeps its violation filter, the contingency must have
a violation in the SAR. Results go to rao-results as usual, tagged trigger=manual-validation, find them with the
printed message id.

Runs in the RAO image, with the RAO settings (config/.example.env): MinIO, RabbitMQ and Elastic.

    python scripts/manual_rao.py --sar-reference CSA/ID/20261130/SAR_20261130_ID_09_<uuid>.xml
        --content-reference <CGM reference> --scenario-time 2026-11-30T22:30:00Z --time-horizon ID --run-id 09
        --contingency-id <contingency mRID> --ra-mrids <RA mRID>,<RA mRID>
"""
import argparse
import functools
import json
import os
import sys
import uuid
from datetime import datetime, timedelta
from pathlib import Path
import pika
from lxml import etree
from loguru import logger
from config.settings import RmqSettings
from rao.crac.builder import CracBuilder
from rao.crac.costs import OPPOSITE_DIRECTION_SUFFIX
from rao.handlers import HandlerVirtualOperator, RAO_PARAMETERS_HEADER, conf
from rao.sar import MANUAL_VALIDATION_TRIGGER

# Bucket of the SAR profiles archived by CSA, the SAR reference is the object name in it as exported by CSA
SAR_BUCKET = "opde-confidential-analyses"
SOURCE_MODULE = "rao-manual-validation"
TOPOLOGY_SEARCH_TREE = "extensions.open-rao-search-tree-parameters.topological-actions-optimization"
RDF_RESOURCE = "{http://www.w3.org/1999/02/22-rdf-syntax-ns#}resource"
# User running the script, when no --username is given
USERNAME_VARIABLES = ("USERNAME", "USER")


class MissingRemedialActions(Exception):
    """Selected remedial actions without a network action in the CRAC."""


class SelectedActionsCracBuilder(CracBuilder):
    """CRAC of the topology stage with only the selected remedial actions, as curative actions whatever their kind or
    normalAvailable. A selected remedial action without a network action in the CRAC fails the validation."""

    def __init__(self, data, remedial_action_ids: list[str], **kwargs):
        self.remedial_action_ids = remedial_action_ids
        # Selected remedial actions curative and available, in the remedial action lists data
        selected = data.ID.isin(data.loc[(data.KEY == "IdentifiedObject.mRID") & data.VALUE.isin(remedial_action_ids),
                                         "ID"])
        data = data.copy()
        kind = selected & (data.KEY == "RemedialAction.kind")
        data.loc[kind, "VALUE"] = data.loc[kind, "VALUE"].str.rsplit(".", n=1).str[0] + ".curative"
        data.loc[selected & (data.KEY == "RemedialAction.normalAvailable"), "VALUE"] = "true"
        super().__init__(data=data, **kwargs)

    def build_stage_cracs(self, stages: list[str], **kwargs) -> dict[str, dict]:
        crac = super().build_stage_cracs(stages=["topology"], **kwargs)["topology"]
        # The opposite direction action of an 'upAndDown' pair can be the only one kept of it
        crac["networkActions"] = [action for action in crac.get("networkActions", [])
                                  if action["id"].removesuffix(OPPOSITE_DIRECTION_SUFFIX) in self.remedial_action_ids]
        found = {action["id"].removesuffix(OPPOSITE_DIRECTION_SUFFIX) for action in crac["networkActions"]}
        if missing := [i for i in self.remedial_action_ids if i not in found]:
            raise MissingRemedialActions(f"Remedial actions not in the CRAC: {', '.join(missing)}. Possible reasons: not in the remedial action lists of the scenario time, costly or unsupported alteration type, equipment not in the network model")
        return {"topology": crac}

class PublishCounter:
    """RabbitMQ channel publishing persistent and confirmed by the broker (fails if not routed), counts the messages."""

    def __init__(self, channel):
        self.channel = channel
        self.published = 0

    def basic_publish(self, **kwargs):
        self.channel.basic_publish(**kwargs, mandatory=True)
        self.published += 1


def contingency_results_only(sar: bytes, contingency_id: str) -> tuple[bytes, int]:
    """SAR without the power flow results of other contingencies, so the operator optimizes only this one.
    Returns the SAR and the number of results of the contingency."""
    root = etree.fromstring(sar)
    kept = 0
    for reference in list(root.iter("{*}ContingencyPowerFlowResult.Contingency")):
        value = (reference.get(RDF_RESOURCE) or reference.text or "").strip()
        if value.removeprefix("urn:uuid:").removeprefix("#").removeprefix("_") == contingency_id:
            kept += 1
        else:
            result = reference.getparent()
            result.getparent().remove(result)
    return etree.tostring(root, xml_declaration=True, encoding="utf-8"), kept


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
    """Headers of the operator message, copied to the optimization task and its results (rmq.*). The results carry the
    run id of the CSA run, SAR generation (rao.sar) leaves them out by their trigger."""
    headers = {
        "content-reference": args.content_reference,
        "scenario-time": args.scenario_time,
        "time-horizon": args.time_horizon,
        "run-id": args.run_id,
        "manual-contingency-id": args.contingency_id,
        "manual-ra-ids": ",".join(args.ra_mrids),
        "trigger": MANUAL_VALIDATION_TRIGGER,
        "username": (args.username or "").strip() or default_username(),
        "message-id": message_id,
        "source-module": SOURCE_MODULE,
        # The curative search tree can combine all selected remedial actions, none skipped for its distance
        RAO_PARAMETERS_HEADER: json.dumps({f"{TOPOLOGY_SEARCH_TREE}.max-curative-search-tree-depth": len(args.ra_mrids),
                                           f"{TOPOLOGY_SEARCH_TREE}.skip-actions-far-from-most-limiting-element": False}),
    }
    if loadflow_settings := (args.loadflow_settings or "").strip():
        headers[conf.loadflow_settings_header] = loadflow_settings
    return headers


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
    args = parser.parse_args()

    message_id = str(uuid.uuid4())
    headers = build_headers(args, message_id)
    logger.info(f"Manual validation headers: {headers}")

    operator = HandlerVirtualOperator()
    operator.crac_builder = functools.partial(SelectedActionsCracBuilder, remedial_action_ids=args.ra_mrids)
    sar = operator.object_storage.s3_service.download_object(bucket_name=SAR_BUCKET, object_name=args.sar_reference)
    if sar is None:
        raise SystemExit(f"SAR not found in bucket {SAR_BUCKET}: {args.sar_reference}")
    sar, results = contingency_results_only(sar, args.contingency_id)
    if not results:
        raise SystemExit(f"SAR has no results of contingency {args.contingency_id}")

    settings = RmqSettings()
    credentials = pika.PlainCredentials(settings.rmq_username, settings.rmq_password.get_secret_value())
    connection = pika.BlockingConnection(pika.ConnectionParameters(host=settings.rmq_server, port=settings.rmq_port,
                                                                   virtual_host=settings.rmq_vhost,
                                                                   credentials=credentials))
    try:
        channel = connection.channel()
        channel.confirm_delivery()
        tasks = PublishCounter(channel)
        operator.handle(message=sar, properties=pika.BasicProperties(headers=headers), channel=tasks)
    except MissingRemedialActions as error:
        raise SystemExit(f"No optimization task published. {error}")
    finally:
        connection.close()
    if not tasks.published:
        raise SystemExit(f"No optimization task published, contingency {args.contingency_id} has no violation that "
                         f"RAO optimizes (see the log above)")

    print(f"--- Optimization task published to {conf.rmq_queue_out}, message-id: {message_id}")
    print(f"--- Kibana filter, results in rao-results*: rmq.message-id : \"{message_id}\"")


if __name__ == "__main__":
    if len(sys.argv) == 1:
        # Local run emulating the parametrized job: fill in the job parameters, each is passed as the argument of the
        # same name (SAR_REFERENCE -> --sar-reference), empty ones are left out. Settings (MinIO, RabbitMQ, Elastic)
        # come from the environment or config/.env. Publishes for real, RAO optimizes the task
        job_parameters = {
            "SAR_REFERENCE": "CSA/ID/20261130/SAR_20261130_ID_09_<uuid>.xml",  # as exported by CSA, bucket SAR_BUCKET
            "CONTENT_REFERENCE": "<CGM content reference>",
            "SCENARIO_TIME": "2026-11-30T22:30:00Z",
            "TIME_HORIZON": "ID",  # ID or 1D
            "RUN_ID": "09",
            "CONTINGENCY_ID": "<contingency mRID>",
            "RA_MRIDS": "<RA mRID 1>,<RA mRID 2>",
            "LOADFLOW_SETTINGS": "",  # optional, the RAO default when empty
            "USERNAME": "",  # optional, default the system user (USERNAME, USER)
        }
        for name, value in job_parameters.items():
            if value:
                sys.argv += [f"--{name.lower().replace('_', '-')}", value]
    main()
