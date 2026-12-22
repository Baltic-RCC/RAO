import uuid
from datetime import datetime, timezone
import pika
from io import BytesIO
import pandas as pd
import numpy as np
import json
import pypowsybl
import itertools
import config
from typing import Any
from common.object_storage import ObjectStorage, conf
from common.decorators import performance_counter
from rao.crac.builder import CracBuilder
from rao.crac.context import CracWorkaroundContext
from rao.crac.costs import CostConfig, OPPOSITE_DIRECTION_SUFFIX
from rao.parameters.manager import RaoSettingsManager
from rao.parameters.manager import LoadflowSettingsManager
from rao.parameters.profiles import OBJECTIVE_OVERRIDES, RAO_PROFILES
from rao.optimizer import Optimizer
from rao.settings import RaoHandlerSettings
from rao.stages import final_stage, overload_left, solved
from rao.voltage_monitoring import build_applied_actions
from rao.find_low_impedance_gap import find_threshold_gap_branches, zero_out
from rao.voltage_monitoring import build_voltage_documents
from loguru import logger

conf = RaoHandlerSettings()

# Manual remedial action validation (scripts/manual_rao.py): RMQ headers of the re-published SAR
MANUAL_RA_IDS_HEADER = "manual-ra-ids"
MANUAL_CONTINGENCY_HEADER = "manual-contingency-id"
TOPOLOGY_SEARCH_TREE = "extensions.open-rao-search-tree-parameters.topological-actions-optimization"


def manual_ra_ids(headers: dict) -> list[str]:
    """Remedial action mRIDs selected for manual validation (comma separated header), empty when not a manual run."""
    value = (headers or {}).get(MANUAL_RA_IDS_HEADER) or ""
    return list(dict.fromkeys(i.strip() for i in str(value).split(",") if i.strip()))


def violations_of_contingency(violations: pd.DataFrame, contingency_id: str) -> pd.DataFrame:
    """Violations of one contingency, none when the SAR has no contingency results."""
    column = "ContingencyPowerFlowResult.Contingency"
    if column not in violations.columns:
        return violations.iloc[0:0]
    return violations[violations[column].astype(str).str.strip() == contingency_id.strip()]


def missing_remedial_actions(crac: dict | None, ra_ids: list[str]) -> list[str]:
    """Selected remedial action mRIDs without a network action in the CRAC. The opposite direction action of an
    'upAndDown' pair counts, remove_ineffective_up_and_down_actions() can keep only that one."""
    action_ids = {action["id"] for action in (crac or {}).get("networkActions", [])}
    return [i for i in ra_ids if i not in action_ids and f"{i}{OPPOSITE_DIRECTION_SUFFIX}" not in action_ids]


def manual_validation_overrides(headers: dict) -> dict:
    """RAO parameter overrides of a manual validation: the curative search tree can combine all selected remedial
    actions and none is skipped for being far from the most limiting element. Empty when not a manual run."""
    ra_ids = manual_ra_ids(headers)
    if not ra_ids:
        return {}
    return {f"{TOPOLOGY_SEARCH_TREE}.max-curative-search-tree-depth": len(ra_ids),
            f"{TOPOLOGY_SEARCH_TREE}.skip-actions-far-from-most-limiting-element": False}


class HandlerVirtualOperator:

    def __init__(self, current_violations_only: bool = conf.optimize_only_current_violations, debug: bool = conf.debug):

        self.current_violations_only = current_violations_only
        self.debug = debug
        self.network = None
        self.crac = None

        # Services initialization
        try:
            self.object_storage = ObjectStorage()
        except Exception as e:
            logger.error(f"Failed to initialize ObjectStorage service: {e}")

        # Metadata
        self.scenario_timestamp = None
        self.network_model_meta = None

    def get_input_profiles(self):
        requested_profile_types = ["CO", "AE", "RA"]
        received_profiles = self.object_storage.get_input_data_for_timestamp(type_keyword=requested_profile_types,
                                                                             scenario_timestamp=self.scenario_timestamp)

        if not received_profiles:
            logger.warning(f"[FALLBACK] Requesting all latest available input data files")
            received_profiles = self.object_storage.get_latest_available_input_data(
                type_keyword=requested_profile_types,
                scenario_timestamp=self.scenario_timestamp,
            )

        # Validate received profiles
        df = pd.DataFrame(received_profiles)
        included = self.network_model_meta.get('included')
        if not included:
            # Models without a merge report (e.g. OPI) do not list the TSOs they include
            logger.warning(f"Network model metadata does not define included TSOs, skipping per-TSO completeness check")
        elif 'entity' in df.columns:
            expected = set(itertools.product(set(requested_profile_types), set(included)))
            received = set(zip(df['keyword'], df['entity']))
            missing = expected - received

            # Apply fallback
            for element in missing:
                logger.warning(f"[FALLBACK] Requesting latest available input data for: {element}")
                fallback_profile = self.object_storage.get_latest_available_input_data(
                    type_keyword=[element[0]],
                    scenario_timestamp=self.scenario_timestamp,
                    entity=[element[1]],
                )
                received_profiles.extend(fallback_profile)
        else:
            # Completeness is defined per TSO, so it cannot be established without
            # the entity. Proceed with whatever the object storage returned.
            logger.warning(f"Input profiles carry no entity, skipping per-TSO completeness check. "
                           f"Received profile types: {sorted(set(df['keyword']))}")

        return [profile['content'] for profile in received_profiles]

    def get_network_model(self, content_reference: str):
        # Query merge reports
        metadata = {'content_reference': content_reference}
        self.network_model_meta, content = self.object_storage.get_network_model(metadata=metadata)

        return content

    def get_loadflow_settings_key(self, headers: dict) -> str:
        """Return the key of loadflow settings used during model merge.

        The merge report of the model takes precedence, then the message header (models without
        a merge report, e.g. OPI), then the default settings.
        """
        if key := self.network_model_meta.get("loadflow_settings"):
            logger.info(f"Loadflow settings defined by received merged model: {key}")
        elif key := headers.get(conf.loadflow_settings_header):
            logger.info(f"Loadflow settings defined by message header '{conf.loadflow_settings_header}': {key}")
        else:
            key = conf.loadflow_settings_default
            logger.warning(f"Loadflow settings defined neither by received merged model nor by message header, "
                           f"using default: {key}")

        return key

    @performance_counter(units='seconds')
    def handle(self, message: bytes, properties: object, **kwargs):
        """
        Process received SAR profile: prepare network model and CRACs, then fan out
        one optimization task per contingency to the optimizer workers
        """
        # Get unique x-message-id from headers, if not there - create
        message_id = properties.headers.get('message-id', str(uuid.uuid4()))
        if getattr(config.initialize_logging, 'elastic_handler', None):
            config.initialize_logging.elastic_handler.extra.update({
                'message-id': message_id,
                'source-module': properties.headers.get('source-module', 'unknown')
            })
        logger.info(f"Handling message with id: {message_id}")

        # Manual remedial action validation: only the selected remedial actions, curative on one contingency
        ra_ids = manual_ra_ids(properties.headers)
        manual_contingency_id = str(properties.headers.get(MANUAL_CONTINGENCY_HEADER) or "").strip()
        if ra_ids:
            logger.info(f"Manual remedial action validation by {properties.headers.get('username', 'unknown')}: "
                        f"contingency {manual_contingency_id or '<missing>'}, remedial actions {', '.join(ra_ids)}")
            if not manual_contingency_id:
                logger.error(f"Manual validation message has no '{MANUAL_CONTINGENCY_HEADER}' header, "
                             f"exiting VirtualOperator process")
                return message, properties

        # Get metadata from properties
        self.scenario_timestamp = getattr(properties, 'headers').get('scenario-time', datetime.now(timezone.utc))
        if isinstance(self.scenario_timestamp, str):
            self.scenario_timestamp = datetime.fromisoformat(self.scenario_timestamp)

        # Store SAR to BytesIO object and load to triplets to scan violations
        sar = BytesIO(message)
        sar.name = f"{getattr(properties, 'headers').get('project-name', 'undefined')}.xml"
        logger.info(f"Loading received SAR profile")
        sar_data = pd.read_RDF([sar])
        for key, value in sar_data.types_dict().items():
            logger.debug(f"Loaded objects: {value} {key}")

        # Get all violations from SAR profile
        violations = sar_data.key_tableview("PowerFlowResult.isViolation")
        violations = violations[violations["PowerFlowResult.isViolation"] == "true"]

        # Filter by violation deadband
        violations = violations[violations["PowerFlowResult.value"] >= conf.violation_threshold_percent]

        # Filter to current violations only if defined by configuration
        if self.current_violations_only:
            if 'PowerFlowResult.valueA' in violations.columns:
                violations = violations[violations['PowerFlowResult.valueA'].notna()]
            else:
                violations = pd.DataFrame()

        # Manual validation optimizes only the selected contingency, before the contingency count check
        if ra_ids:
            violations = violations_of_contingency(violations, manual_contingency_id)
            if violations.empty:
                logger.error(f"Manual contingency {manual_contingency_id} has no relevant violations in the SAR, "
                             f"exiting VirtualOperator process")
                return message, properties

        # Exit if there is no relevant violations
        if violations.empty:
            logger.info("No violations found in SAR profile, exiting VirtualOperator process")
            return message, properties
        else:
            logger.info(f"SAR profile contains number of relevant violations: {len(violations)}")

        # Exit if there are more unique contingencies to be optimized than configured limit
        if 'ContingencyPowerFlowResult.Contingency' in violations.columns:
            _contingencies_count = len(violations['ContingencyPowerFlowResult.Contingency'].unique())
            logger.info(f"SAR profile contains number of unique contingencies: {_contingencies_count}")
            if _contingencies_count > conf.contingencies_count_threshold:
                logger.error("Number of unique contingencies is above threshold and message can not be processed")
                return message, properties

        # Get network model from object storage
        content_reference = properties.headers.get('content-reference', None)
        if not content_reference:
            logger.error(f"RMQ message does not have content reference in headers")
            return message, properties
        network_object = self.get_network_model(content_reference=content_reference)

        # Determine used loadflow settings during model merge
        _loadflow_settings_key = self.get_loadflow_settings_key(headers=properties.headers)

        lf_settings_manager = LoadflowSettingsManager(
            elastic_server=self.object_storage.elastic_service.server,
            elastic_api_key=self.object_storage.elastic_service.api_key,
            settings_keyword=_loadflow_settings_key,
        )

        logger.info(f"Loading network model to pypowsybl")
        import_parameters = dict(lf_settings_manager.config['CGMES_IMPORT_PARAMETERS'])
        if "countertrade" in conf.rao_stages:
            # HVDC countertrade acts on the boundary generators created by this import option
            import_parameters["iidm.import.cgmes.convert-boundary"] = "True"
        self.network = pypowsybl.network.load_from_binary_buffer(buffer=network_object, parameters=import_parameters)

        # TODO Temporary: Replace 3w transformers with 3 x 2w transformers in the network
        three_w_trafos = self.network.get_3_windings_transformers()
        # Replace only 3w transformers that are XNEs
        three_w_trafos_to_replace = three_w_trafos.index[ three_w_trafos[ "rated_u1" ] >= 330 ].tolist()
        for tid in three_w_trafos_to_replace:
            if tid not in self.network.get_3_windings_transformers().index:
                logger.warning(f"Skipping {tid}: deleted from network [removed eq error not solved]")
                continue
            try:
                pypowsybl.network.replace_3_windings_transformers_with_3_2_windings_transformers(self.network, [tid])
            except Exception as e:
                logger.error(f"Failed to replace {tid}: {e}")
        logger.info("[TEMPORARY] Replaced 3w transformers with 3 x 2w transformers in the network")
        two_w_trafos = self.network.get_2_windings_transformers()
        replaced_ids = set(three_w_trafos_to_replace)
        replaced_3w_trafos = two_w_trafos[ two_w_trafos.index.str.split("-Leg", n=1).str[ 0 ].isin(replaced_ids) ]

        workaround_ctx = CracWorkaroundContext(
            enable_3w_trafo_replacement=True,
            replaced_3w_trafos=replaced_3w_trafos
        )

        # Solve initial loadflow on retrieved model
        logger.info(f"Solve initial loadflow analysis")
        lf_result = pypowsybl.loadflow.run_ac(
            network=self.network,
            parameters=lf_settings_manager.build_pypowsybl_parameters())
        logger.info(f"Loadflow status: {lf_result[0]}")
        if lf_result[0].status.value:
            logger.error(f"Initial load flow computation failed, exiting message handling")
            return message, properties

        # Scan for low impedance gaps in the model (for lines, trafos) and zero them out.
        # Network-wide, so done once here instead of per contingency
        gap, neg_x, _ = find_threshold_gap_branches(self.network, lo=1e-8, hi=3e-5)
        logger.info(f"LOW-Z {len(gap)} elements in [1e-8 - 3e-5] pu: {gap.groupby('kind').size().to_dict()}")
        for eid, row in gap.iterrows():
            logger.info(f"LOW-Z {row.kind} {eid}: r={row.r:.3e} x={row.x:.3e} |z|={row.z_pu:.3e}")
        zero_out(self.network, gap)

        # Get other input data from object storage
        input_file_objects = self.get_input_profiles()

        # Load input files and SAR to triplets
        logger.info(f"Loading additional input data")
        input_files_data = pd.read_RDF(input_file_objects)
        for key, value in input_files_data.types_dict().items():
            logger.debug(f"Loaded objects: {value} {key}")

        # Get default optimization parameters
        optimizer_settings = RaoSettingsManager()

        # Create CRAC service
        logger.info(f"Loading network to triplets for CRAC service")
        network_triplets = pd.read_RDF(network_object)
        crac_costs = CostConfig.from_file(conf.crac_costs_path) if conf.crac_costs_path else None
        weak_substation_min_kv = conf.crac_weak_substation_min_kv if conf.crac_weak_substation_check else None
        crac_service = CracBuilder(data=input_files_data, network=network_triplets, workaround=workaround_ctx,
                                   costs=crac_costs, iidm_network=self.network,
                                   weak_substation_min_kv=weak_substation_min_kv,
                                   remedial_action_ids=set(ra_ids) or None)
        crac_service.get_limits()  # get limits from model and store in CRAC service object

        # Store prepared network (with workarounds applied) so optimizer workers do not repeat them
        batch_id = str(uuid.uuid4())
        file_prefix = f"{properties.headers['time-horizon']}_{self.scenario_timestamp:%Y%m%dT%H%M}"
        network_prepared = self.network.save_to_binary_buffer(format="XIIDM")
        network_prepared.name = f"{conf.s3_prepared_model_prefix}/NETWORK_{file_prefix}_{batch_id}.zip"
        self.object_storage.s3_service.upload_object(file_path_or_file_object=network_prepared,
                                                     bucket_name=conf.s3_prepared_model_bucket,
                                                     metadata=properties.headers)

        # Build CRACs per contingency (one per optimization stage) and publish one optimization task for each.
        # Manual validation runs the topology stage only, the import above stays as configured by RAO_STAGES
        rao_stages = ["topology"] if ra_ids else conf.rao_stages
        contingencies = violations.groupby("ContingencyPowerFlowResult.Contingency")
        rmq_channel = kwargs.get('channel')
        for mrid, data in contingencies:
            logger.info(f"Processing contingency: {mrid} with {len(data)} violations")
            logger.info(f"Violations on network elements: {data['PowerFlowResult.EquipmentName'].to_list()}")

            # Violated elements, most loaded first: redispatch (countertrade) is scoped to their TSO (countries)
            violated_element_ids = data.sort_values("PowerFlowResult.value", ascending=False, key=pd.to_numeric)[
                "PowerFlowResult.ACDCTerminal"].astype(str).tolist()
            cracs = crac_service.build_stage_cracs(stages=rao_stages, contingency_ids=[mrid],
                                                   violated_element_ids=violated_element_ids)
            if ra_ids and (missing := missing_remedial_actions(cracs.get("topology"), ra_ids)):
                logger.error(f"Manual validation remedial actions not in the CRAC of contingency {mrid}: "
                             f"{', '.join(missing)}. Possible reasons: not in the remedial action lists of the "
                             f"scenario time, costly or unsupported alteration type, equipment not in the network "
                             f"model, or all its actions dropped. No optimization task published")
                return message, properties
            if not cracs:
                logger.warning(f"No optimization stage with remedial actions for contingency: {mrid}, not optimized")
                continue
            stages = []
            for stage, crac in cracs.items():
                crac_object = BytesIO(json.dumps(crac, ensure_ascii=False, indent=2).encode('utf-8'))
                crac_object.name = f"{conf.s3_crac_prefix}/CRAC_{file_prefix}_CO_{mrid}_{stage}.json"
                self.object_storage.s3_service.upload_object(file_path_or_file_object=crac_object,
                                                             bucket_name=conf.s3_crac_bucket,
                                                             metadata=properties.headers)
                stages.append({'name': stage, 'crac_reference': crac_object.name})

            task = {
                'contingency_id': mrid,
                'network_bucket': conf.s3_prepared_model_bucket,
                'network_reference': network_prepared.name,
                'crac_bucket': conf.s3_crac_bucket,
                'stages': stages,
                'loadflow_settings': _loadflow_settings_key,
                'violation_terminals': data['PowerFlowResult.ACDCTerminal'].astype(str).tolist(),
            }
            headers = {
                **properties.headers,
                'contingency-id': mrid,
                'batch-id': batch_id,
                'batch-size': contingencies.ngroups,
            }
            rmq_channel.basic_publish(body=json.dumps(task),
                                      exchange="",
                                      routing_key=conf.rmq_queue_out,
                                      properties=pika.BasicProperties(headers=headers, delivery_mode=2))
            logger.info(f"Optimization task published for contingency: {mrid}, stages: {list(cracs)}")

        logger.success(f"Message handling completed, published {contingencies.ngroups} optimization tasks")

        return message, properties


class HandlerOptimizer:
    """Run the RAO for a single contingency task published by HandlerVirtualOperator."""

    def __init__(self, debug: bool = conf.debug):
        self.debug = debug
        self.object_storage = ObjectStorage()

        self.network = None
        self.crac = None

    def _download(self, bucket: str, reference: str) -> BytesIO:
        content = self.object_storage.s3_service.download_object(bucket_name=bucket, object_name=reference)
        if content is None:
            raise FileNotFoundError(f"Object not found in bucket {bucket}: {reference}")
        buffer = BytesIO(content)
        buffer.name = reference
        return buffer

    def optimize(self, crac_object: BytesIO, loadflow_parameters, overrides: dict | None = None):
        """Run RAO with each profile in order and return the first successful attempt.

        If all profiles fail, the last attempt is returned so its failure status still reaches Elastic.
        The overrides (manual validation) are applied on top of every profile.
        """
        optimizer, profile = None, None
        for profile in RAO_PROFILES:
            settings = RaoSettingsManager()
            settings.profile = profile
            settings.set(OBJECTIVE_OVERRIDES[conf.rao_objective])
            settings.set(profile["overrides"])
            if overrides:
                settings.set(overrides)
            logger.info(f"Running optimization with RAO profile: {profile['name']}, "
                        f"objective function: {settings.get('objective-function.type')}")

            optimizer = Optimizer(network=self.network,
                                  crac_source=crac_object,
                                  parameters_source=settings.to_bytesio(),
                                  loadflow_parameters=loadflow_parameters,
                                  debug=self.debug)
            optimizer.run()

            if optimizer.results is not None and optimizer.results.to_json()['computationStatus'] != 'failure':
                logger.info(f"Optimization succeeded with RAO profile: {profile['name']}")
                return optimizer, profile, settings
            logger.warning(f"Optimization failed with RAO profile: {profile['name']}")

        return optimizer, profile, settings

    def map_substations_to_results(self, results: pd.DataFrame):
        identifiables = self.network.get_identifiables(id=results['cnec.networkElementId'].unique().tolist())
        elements = []
        for type, gdf in identifiables.groupby('type'):
            single_type_df = self.network.get_elements(element_type=getattr(pypowsybl.network.ElementType, type),
                                                       id=gdf.index)
            single_type_df['type'] = type
            elements.append(single_type_df)
        if elements:
            elements = pd.concat(elements)

        voltage_level_ids = elements.reindex(columns=["voltage_level_id", "voltage_level1_id"])
        elements["voltage_level_id"] = voltage_level_ids["voltage_level_id"].combine_first(voltage_level_ids["voltage_level1_id"])
        voltage_levels = self.network.get_voltage_levels(all_attributes=True).rename(
            columns={"name": "voltage_level_name"})
        substations = self.network.get_substations(all_attributes=True).rename(columns={"name": "substation_name"})

        elements = elements.merge(voltage_levels, left_on='voltage_level_id', right_index=True, suffixes=(None, '_voltage_level'))
        elements = elements.merge(substations, left_on='substation_id', right_index=True, suffixes=(None, '_substation'))

        mapping = elements["substation_name"].to_dict()
        results["cnec.substation"] = results["cnec.networkElementId"].map(mapping)

        return results

    @performance_counter(units='seconds')
    def post_process_results(self, results: pd.DataFrame):

        # Separate actions from CNEC results
        _cols_to_pop = ["networkActionResults", "rangeActionResults"]
        actions = results[_cols_to_pop]
        results = results.drop(columns=_cols_to_pop)

        # Transform dataframe from wide format to long by results type using melt
        # Voltage monitoring is logged after RAO and deliberately does not alter
        # the persisted flow-CNEC result schema.
        _cols_to_melt = ["flowCnecResults"]
        results = results.melt(id_vars=[col for col in results.columns if col not in _cols_to_melt],
                               value_vars=_cols_to_melt,
                               var_name='cnecResultsType',
                               value_name='cnecResults')

        # Drop CNEC result types where it is empty
        results = results.explode(column=["cnecResults"]).dropna(subset=["cnecResults"])
        results = pd.json_normalize(results.to_dict("records"))

        # Map CNEC data
        cnec_df = pd.DataFrame(self.crac['flowCnecs'])
        cnec_df.columns = [f"cnec.{col}" for col in cnec_df.columns]
        results = results.merge(cnec_df, how='left', left_on='cnecResults.flowCnecId', right_on='cnec.id').drop(columns='cnec.id')

        # Map substations names to CNECs
        results = self.map_substations_to_results(results=results)

        # Map contingency data
        contingency_df = pd.DataFrame(self.crac['contingencies'])
        if not contingency_df.empty:
            contingency_df.columns = [f"contingency.{col}" for col in contingency_df.columns]
            results = results.merge(contingency_df,
                                    how='left',
                                    left_on='cnec.contingencyId',
                                    right_on='contingency.id').drop(columns='contingency.id')

        # Normalize thresholds
        results = pd.json_normalize(results.explode("cnec.thresholds").to_dict('records'))

        # Flatten network and range actions (redispatch, countertrade), one row per (action, activated state)
        actions = pd.json_normalize([
            {**action, 'actionId': action.get('networkActionId') or action.get('rangeActionId'), 'activatedStates': state}
            for column in _cols_to_pop for row in actions[column] for action in (row or [])
            for state in (action.get('activatedStates') or [])
        ])
        if not actions.empty:
            # Combine dataframes
            results = results.merge(actions,
                                    how='left',
                                    left_on=["cnec.instant", "cnec.contingencyId"],
                                    right_on=["activatedStates.instant", "activatedStates.contingency"])

            # Map network and injection range action data
            action_df = pd.DataFrame(self.crac.get('networkActions', []) + (self.crac.get('injectionRangeActions') or []))
            if not action_df.empty:
                action_df.columns = [f"action.{col}" for col in action_df.columns]
                results = results.merge(action_df,
                                        how='left',
                                        left_on='actionId',
                                        right_on='action.id').drop(columns='action.id')

        # TODO - explode by optimized network actions
        # results = results.explode("action.terminalsConnectionActions")

        # Calculate CNEC loading percentages
        _min_thresholds = results['cnec.thresholds.min']
        _max_thresholds = results['cnec.thresholds.max']
        _unit = results['cnec.thresholds.unit']
        for col in results.filter(regex=r'^cnecResults\.[^.]+\.[^.]+\.side1\.flow$').columns:
            _unit_key = col.split(".")[2]  # -> "ampere" / "megawatt"
            _loading_col_name = col.replace("flow", "loading")
            # choose + or - limit based on sign of the flow
            _denominator = np.where(results[col].ge(0), _max_thresholds, _min_thresholds)
            # compute only for matching unit and non-zero limit
            _mask = (_unit == _unit_key) & (_denominator != 0)
            results[_loading_col_name] = np.where(_mask, results[col] / _denominator, np.nan)

        return results

    def publish_flow_results_to_elastic(self, results: pd.DataFrame):
        data_to_send = results.astype(object).where(pd.notna(results), None).to_dict("records")
        logger.info(f"Sending optimization results to Elastic index: {conf.elastic_results_index}")
        self.object_storage.elastic_service.send_to_elastic_bulk(index=conf.elastic_results_index,
                                                                 json_message_list=data_to_send)

    def publish_voltage_results_to_elastic(self, results: list):
        logger.info(f"Sending {len(results)} voltage monitoring results to Elastic")
        # Derive the document id so re-running a scenario overwrites its
        # results instead of adding a second copy of every document.
        self.object_storage.elastic_service.send_to_elastic_bulk(
            index=conf.elastic_voltage_results_index,
            json_message_list=results,
            id_from_metadata=True,
            id_metadata_list=['@time_horizon', '@scenario_timestamp', 'cnec_id', 'limit_type', '@stage'],
            hashing=True,
        )

    def run_stages(self, task: dict, loadflow_parameters, overrides: dict | None = None) -> list[dict]:
        """Run the optimization stages of the task in order (rao.stages) until one leaves no overload.

        Returns the stages with results: stage number and name, CRAC, optimizer, RAO settings and results.
        """
        # Tasks published before the optimization stages have a single CRAC
        stages = task.get('stages') or [{'name': 'topology', 'crac_reference': task['crac_reference']}]
        runs = []
        for number, stage in enumerate(stages, start=1):
            logger.info(f"Optimization stage {number}/{len(stages)}: {stage['name']}")
            crac_object = self._download(task['crac_bucket'], stage['crac_reference'])
            optimizer, profile, settings = self.optimize(crac_object=crac_object,
                                                         loadflow_parameters=loadflow_parameters,
                                                         overrides=overrides)
            if optimizer.results is None:
                logger.error(f"Optimizer has no results for stage: {stage['name']}")
                continue

            rao_results = optimizer.results.to_json()
            runs.append({'number': number, 'name': stage['name'], 'crac': json.loads(crac_object.getvalue()),
                         'optimizer': optimizer, 'settings': settings, 'results': rao_results})
            if solved(rao_results):
                logger.info(f"Stage {stage['name']} left no overload")
                break
            logger.warning(f"Stage {stage['name']} left an overload of {overload_left(rao_results)} "
                           f"(computation status: {rao_results['computationStatus']})")

        return runs

    def publish_stage(self, run: dict, stage: dict, headers: dict, violation_terminals: list):
        """Post-process the RAO result of one stage and send it to Elastic, every document tagged with the stage."""
        self.crac = run['crac']
        rao_results = run['results']
        if not rao_results['networkActionResults'] and not rao_results['rangeActionResults']:
            logger.warning(f"No possible actions proposed by optimizer in stage: {stage['name']}")
        for optimized_action in rao_results['networkActionResults']:
            logger.info(f"Optimized network action: {optimized_action}")
        for optimized_action in rao_results['rangeActionResults']:
            logger.info(f"Optimized range action: {optimized_action}")

        logger.info(f"Post-processing results of stage: {stage['name']}")
        results = self.post_process_results(results=pd.json_normalize(rao_results))

        # Strip -Leg1/Leg2 from the 2w trafo CNECs that were replaced with the 3w-2w workaround
        violation_ids = {f"_{terminal}" for terminal in violation_terminals}
        base_element_ids = results["cnec.networkElementId"].astype(str).str.replace(r'-Leg\d+$', '', regex=True)

        # Flag CNECs which were identified as violations from received SAR profile
        results['cnec.sourceViolation'] = base_element_ids.isin(violation_ids)

        # Include message properties, optimization main relevant settings and the stage as meta
        results['rmq'] = [headers] * len(results)
        results['settings'] = [run['settings'].profile] * len(results)
        results['stage'] = [stage] * len(results)

        # Send results to Elastic
        self.publish_flow_results_to_elastic(results=results)

        # Voltage monitoring results to Elastic
        optimizer = run['optimizer']
        if optimizer.voltage_monitoring_results is not None:
            voltage_results = optimizer.voltage_monitoring_results.get_voltage_cnec_results()
            if not voltage_results.empty:
                applied_actions = build_applied_actions(rao_results=rao_results, crac=self.crac)
                voltage_docs = build_voltage_documents(voltage_results=voltage_results,
                                                       crac=self.crac,
                                                       network=self.network,
                                                       headers=headers,
                                                       applied_actions=applied_actions)
                for doc in voltage_docs:
                    doc['stage'] = stage
                    doc['@stage'] = stage['name']  # document id, the stages do not overwrite each other
                self.publish_voltage_results_to_elastic(results=voltage_docs)

    @performance_counter(units='seconds')
    def handle(self, message: bytes, properties: object, **kwargs):
        headers = properties.headers
        task = json.loads(message)
        contingency_id = task['contingency_id']
        violation_terminals = task['violation_terminals']

        message_id = headers.get('message-id', str(uuid.uuid4()))
        if getattr(config.initialize_logging, 'elastic_handler', None):
            config.initialize_logging.elastic_handler.extra.update({
                'message-id': message_id,
                'batch-id': headers.get('batch-id'),
                'contingency-id': contingency_id,
            })
        logger.info(f"Optimizing contingency: {contingency_id} (batch {headers.get('batch-id')})")

        # Load prepared network built by the virtual operator, every RAO resets it to its initial state
        self.network = pypowsybl.network.load_from_binary_buffer(
            buffer=self._download(task['network_bucket'], task['network_reference']))

        lf_settings_manager = LoadflowSettingsManager(
            elastic_server=self.object_storage.elastic_service.server,
            elastic_api_key=self.object_storage.elastic_service.api_key,
            settings_keyword=task['loadflow_settings'],
        )

        # Manual validation: the search tree can combine all selected remedial actions
        overrides = manual_validation_overrides(headers)
        if overrides:
            logger.info(f"Manual remedial action validation, RAO parameter overrides: {overrides}")

        runs = self.run_stages(task=task, loadflow_parameters=lf_settings_manager.build_pypowsybl_parameters(),
                               overrides=overrides)
        if not runs:
            logger.error(f"Optimizer has no results for contingency: {contingency_id}")
            return message, properties

        # Send every stage to Elastic, the final one is the stage with the least overload left
        final = final_stage([run['results'] for run in runs])
        logger.info(f"Final optimization stage: {runs[final]['name']}")
        for index, run in enumerate(runs):
            stage = {'number': run['number'], 'name': run['name'], 'solved': solved(run['results']),
                     'final': index == final, 'overload': overload_left(run['results'])}
            self.publish_stage(run=run, stage=stage, headers=headers, violation_terminals=violation_terminals)

        logger.success(f"Optimization handling completed for contingency: {contingency_id}")

        return message, properties


if __name__ == '__main__':
    # Define RMQ test message
    headers = {
        "baCorrelationID": f"{uuid.uuid4()}",
        "baMessageID": f"{uuid.uuid4()}",
        "businessType": "CSA-INPUT",
        "messageID": f"{uuid.uuid4()}",
        "sendTimestamp": datetime.utcnow().isoformat(),
        "sender": "TSOX",
        "senderApplication": "APPX",
        "service": "INPUT-DATA",
        "scenario-time": "2026-11-30T22:30:00",
        "time-horizon": "ID",
        "loadflow-settings": "BA_DEFAULT",
        "content-reference": "OPI/WK/OPI_RMM_WK_003_20261204T0930Z_BA_dfe478cf-3375-4434-8660-a7d0b5cb4c05.zip",
    }
    properties = pika.BasicProperties(
        content_type='application/octet-stream',
        delivery_mode=2,
        priority=4,
        message_id=f"{uuid.uuid4()}",
        timestamp=1747208205,
        headers=headers,
    )
    with open(r"C:\Users\lukas.navickas\Documents\test_data_rao\opi\SAR_20261204T0930Z_WK_3_76328926-a1b5-41ee-b6d8-11f1b416f361(1).xml", "rb") as file:
        file_bytes = file.read()

    # Create instance
    class LocalChannel:
        def __init__(self):
            self.published = []

        def basic_publish(self, body, exchange, routing_key, properties):
            self.published.append((body, properties))

    channel = LocalChannel()
    HandlerVirtualOperator().handle(message=file_bytes, properties=properties, channel=channel)

    optimizer = HandlerOptimizer()
    for body, task_properties in channel.published: #add [:1] to optimize only first contingency of SAR
        optimizer.handle(message=body, properties=task_properties)

    # Test input data
    # contingencies = r"../test-data/TC1_contingencies.xml"
    # assessed_elements = r"../test-data/TC1_assessed_elements.xml"
    # remedial_actions = r"../test-data/TC1_remedial_actions.xml"
