from math import isnan
import re
from loguru import logger
import pandas as pd
import triplets
from rao.crac import models
import json
from common.decorators import performance_counter
from rao.crac.bay_switches import BaySwitches
from rao.crac.context import CracWorkaroundContext
from rao.crac.costly_ra.countertrade import (build_countertrade_actions, element_countries, neighbour_countries,
                                             network_generators, scope_countries)
from rao.crac.costly_ra.redispatch import build_injection_range_actions
from rao.crac.costly_ra.sources import NcRemedialActionRowSource
from rao.crac.costly_ra.boundary_injection_lookup import (COUNTRIES_TO_COUNTERTRADE, find_boundary_generators,
                                                          find_boundary_lines)
from rao.crac.costs import (CostConfig, OPPOSITE_DIRECTION_SUFFIX, boundary_line_actions, injection_range_action_types,
                            network_action_types)
from rao.crac.substation_security import SubstationLines, weak_substation_actions


class CracBuilder:
    """
    PreProcessor class for handling pre-processing tasks.
    This class is a placeholder and can be extended with specific pre-processing methods.
    """

    # TODO move to rao/settings.py once the monitoring scope is agreed
    # Voltage monitoring scope: all transmission VoltageLevels in the merged model,
    # including PSE VoltageLevels in the Baltic CCR.
    MIN_MONITORED_NOMINAL_VOLTAGE_KV = 330.0
    EXCLUDED_MODEL_AUTHORS = ()

    def __init__(self, data: pd.DataFrame, network: pd.DataFrame | None, workaround: CracWorkaroundContext | None = None,
                 costs: CostConfig | None = None, iidm_network=None, weak_substation_min_kv: float | None = None,
                 remedial_action_ids: set[str] | None = None):
        logger.info(f"CRAC builder initialized")
        self.data = data
        self.network = network
        self.limits = None
        self._crac = None
        self.workaround = workaround or CracWorkaroundContext()
        self.costs = costs
        # Manual validation (scripts/manual_rao.py): only these GridStateAlterationRemedialAction mRIDs, as curative
        # actions whatever their kind or normalAvailable. None builds all remedial actions of the lists
        self.remedial_action_ids = remedial_action_ids
        # pypowsybl network the RAO runs on: countertrade keys follow its target_p, boundary lines and weakly
        # connected substations (costs), open bay switches and the equipment status are read from it
        self.iidm_network = iidm_network
        # Lines counted from this voltage for weakly connected substations, None disables the check
        self.weak_substation_min_kv = weak_substation_min_kv
        self._substation_lines = None
        self._bay_switches = None
        self._in_service = None
        # Ids of both actions of the 'upAndDown' topology action pairs (reserve actions)
        self._up_and_down_ids = set()

        # BaseVoltage nominal voltages live in the EQ boundary file, capture them before it is excluded
        self.base_voltages = {}
        try:
            self.base_voltages = self.network.type_tableview(
                "BaseVoltage", string_to_number=True)["BaseVoltage.nominalVoltage"].to_dict()
        except Exception:
            logger.warning("BaseVoltage nominal voltages not available in network model")

        # TODO [TEMPORARY] exclude boundary set
        boundary_files = self.network[(self.network.KEY == 'label') & (self.network.VALUE.str.contains("ENTSOE"))]
        self.network = self.network[~self.network.INSTANCE_ID.isin(boundary_files.INSTANCE_ID)]

    @property
    def crac(self):
        if self._crac is None:
            logger.error("CRAC model is not built yet. Please call build_crac() method first.")
            return None
        return self._crac.model_dump(exclude_none=True, by_alias=True)

    @property
    def crac_pprint(self):
        return print(json.dumps(self.crac, indent=2))

    def apply_workarounds(self):
        if not self.workaround.has_3w_replacement():
            return
        logger.info("[WORKAROUND] Applying 3w transformer replacement workaround to CRAC file")

    """
    3W -> 3x2W transformer workaround helpers
    """
    @staticmethod
    def _normalize_grid_element_id(eid: str | None) -> str | None:
        """Normalize grid element ID to avoid double leading underscores.

        The source data (especially contingencies) may contain IDs with two leading
        underscores ("__..."). CRAC typically uses single-underscore IDs ("_...").

        - If the ID starts with one or more underscores, collapse them to a single one.
        - If the ID does not start with an underscore, keep it unchanged.
        """
        if eid is None:
            return None
        s = str(eid)
        if s.startswith("_"):
            return s.lstrip("_")
        return s

    def _infer_hv_mv_nominal_kv(self, base_equipment_id: str) -> tuple[float, float]:
        """Infer HV and MV nominal voltages (kV) for a 3W autotransformer.

        We only have the original 3W transformer in the binary object model, so we
        approximate nominal voltages from SvVoltage values present in `self.limits`.

        Returns:
            (hv_kv, mv_kv)

        Fallbacks:
            - hv_kv defaults to 330 kV
            - mv_kv defaults to 115 kV
        """
        default_hv = 330.0
        default_mv = 115.0

        try:
            if self.limits is None or "SvVoltage.v" not in self.limits.columns or "ID_Equipment" not in self.limits.columns:
                return default_hv, default_mv

            base_id = str(base_equipment_id).lstrip("_")
            vs = self.limits.loc[self.limits["ID_Equipment"] == base_id, "SvVoltage.v"]
            if vs is None or vs.empty:
                return default_hv, default_mv

            vals = pd.to_numeric(vs, errors="coerce").dropna()
            if vals.empty:
                return default_hv, default_mv

            # SvVoltage.v is assumed to be in kV (see MW approximation in get_limits())
            rounded = vals.round(0)
            levels = sorted({float(v) for v in rounded.tolist() if v is not None and float(v) > 1.0})
            if not levels:
                return default_hv, default_mv

            hv = max(levels) if levels else default_hv
            # For 3W, the MV is typically the 2nd highest voltage level.
            mv = levels[-2] if len(levels) >= 2 else default_mv

            # Sanity checks
            if hv <= 0:
                hv = default_hv
            if mv <= 0 or mv >= hv:
                # If we cannot reliably infer, fall back to default MV
                mv = default_mv

            return hv, mv
        except Exception:
            return default_hv, default_mv

    def _get_base_to_legs_map(self, include_leg3: bool = True) -> dict[str, list[str]]:
        """Build mapping from replaced 3W transformer base ID to its 2W leg equipment IDs.

        The mapping is derived from workaround.replaced_3w_trafos index, which contains the
        leg equipment IDs with suffix '-LegX'. The base ID is matched by stripping any leading
        underscores and removing the '-Leg...' suffix.

        Args:
            include_leg3: if False, returns only Leg1 and Leg2 (Leg3 is LV side and not monitored).
        """
        if not self.workaround or not self.workaround.has_3w_replacement():
            return {}

        replaced_3w_trafos = getattr(self.workaround, "replaced_3w_trafos", None)
        if replaced_3w_trafos is None or getattr(replaced_3w_trafos, "empty", True):
            return {}

        df = replaced_3w_trafos.copy()
        # Ensure index is string-like
        df.index = df.index.astype(str)

        if not include_leg3:
            df = df[df.index.str.contains(r"-Leg[12]$", case=False, regex=True)]
            if df.empty:
                return {}

        df = df.assign(
            base_id=lambda x: (x.index.to_series().str.split("-Leg", n=1).str[0]).str.lstrip("_")
        )

        return (
            df.groupby("base_id")
            .apply(lambda g: g.index.tolist())
            .to_dict()
        )

    def get_limits_for_replaced_3w_trafos(self, limits: dict, kind: str | None = None) -> dict:
        """Extend a limits dictionary with entries for replaced 3W transformer legs (Leg1 & Leg2).

        Limits in the binary object model are only available on the original 3W transformer equipment ID
        (base ID, no '-Leg' suffix). When the 3W is replaced with 3x2W, FlowCNECs are created on the legs.
        This function copies the already-retrieved base limit value to the corresponding Leg1/Leg2 IDs.

        Args:
            limits: dict keyed by equipment ID (grid element ID) -> limit value.
            kind: Optional hint about what the limit represents.
                - "current": values are in ampere; Leg2 is scaled by HV/MV nominal voltage ratio.
                - any other value / None: no scaling is applied.

        Notes:
          - Leg3 is intentionally NOT mapped (LV side).
          - Leading underscore variants are added (no underscore, single '_', double '__') to be robust.
          - Existing non-missing leg limits are not overwritten.
        """

        def _is_missing(v) -> bool:
            if v is None:
                return True
            try:
                return bool(pd.isna(v))
            except Exception:
                return False

        def _variants(eid: str) -> list[str]:
            base = str(eid).lstrip("_")
            return [base, "_" + base, "__" + base]

        leg_re = re.compile(r"-Leg(?P<num>[0-9]+)$", re.IGNORECASE)

        def _leg_num(leg_id: str) -> int | None:
            m = leg_re.search(str(leg_id))
            if not m:
                return None
            try:
                return int(m.group("num"))
            except Exception:
                return None

        if not limits:
            return limits

        base_to_legs = self._get_base_to_legs_map(include_leg3=False)
        if not base_to_legs:
            return limits

        # Work on a copy to avoid side-effects surprises
        out = dict(limits)

        mapped = 0
        for base_id, legs in base_to_legs.items():
            # Find base value under any underscore-variant key
            base_value = None
            for key in _variants(base_id):
                v = out.get(key)
                if not _is_missing(v):
                    base_value = v
                    break

            if _is_missing(base_value):
                continue

            # Ensure base aliases exist as well
            for key in _variants(base_id):
                if _is_missing(out.get(key)):
                    out[key] = base_value

            # If this is a current limit, scale Leg2 by HV/MV ratio.
            # Base current limit is assumed to be on the HV side (Leg1).
            scale_leg2 = 1.0
            if kind == "current":
                hv_kv, mv_kv = self._infer_hv_mv_nominal_kv(base_id)
                if mv_kv and mv_kv > 0:
                    scale_leg2 = hv_kv / mv_kv

            # Map base value to Leg1 & Leg2 (with underscore variants)
            for leg_id in legs:
                leg_clean = str(leg_id).lstrip("_")
                leg_num = _leg_num(leg_clean)

                leg_value = base_value
                if kind == "current" and leg_num == 2:
                    # Only scale if we have a numeric value
                    try:
                        leg_value = float(base_value) * float(scale_leg2)
                    except Exception:
                        leg_value = base_value

                for key in _variants(leg_clean):
                    existing = out.get(key)
                    if _is_missing(existing):
                        out[key] = leg_value
                        mapped += 1
                    elif kind == "current" and leg_num == 2:
                        # If earlier logic copied Leg1 current limit to Leg2 unscaled, correct it.
                        # We only overwrite if the existing value equals the base HV value.
                        try:
                            if float(existing) == float(base_value) and float(existing) != float(leg_value):
                                out[key] = leg_value
                                mapped += 1
                        except Exception:
                            pass

        if mapped:
            logger.info(f"[WORKAROUND] Mapped {mapped} limit entries from replaced 3W transformers to 2W legs (Leg1/Leg2)")

        return out

    def flowcnecs_3w_workaround(self):
        """Replace FlowCNECs on replaced 3W transformers with FlowCNECs on their 2W legs.

        - Replaces a FlowCNEC whose networkElementId matches a replaced 3W base ID
          with two FlowCNECs: one for Leg1 and one for Leg2.
        - Leg3 is omitted from FlowCNECs entirely.
        - New IDs follow pattern: '<originalIdBase>-leg{n}-preventive/curative'.
        """
        if not self.workaround or not self.workaround.has_3w_replacement():
            return

        base_to_legs = self._get_base_to_legs_map(include_leg3=False)
        if not base_to_legs:
            return

        flow_cnecs = list(getattr(self._crac, "flowCnecs", []) or [])
        if not flow_cnecs:
            return

        leg_re = re.compile(r"-Leg(?P<num>[0-9]+)$", re.IGNORECASE)

        def _extract_leg_num(leg_id: str, fallback: int) -> int:
            m = leg_re.search(str(leg_id))
            if not m:
                return fallback
            try:
                return int(m.group("num"))
            except Exception:
                return fallback

        def _inject_leg_into_id(flowcnec_id: str, leg_num: int) -> str:
            if flowcnec_id.endswith("-preventive"):
                base = flowcnec_id[: -len("-preventive")]
                return f"{base}-leg{leg_num}-preventive"
            if flowcnec_id.endswith("-curative"):
                base = flowcnec_id[: -len("-curative")]
                return f"{base}-leg{leg_num}-curative"
            return f"{flowcnec_id}-leg{leg_num}"

        new_flow_cnecs = []
        replaced_count = 0
        created_count = 0

        for cnec in flow_cnecs:
            elem_id = getattr(cnec, "networkElementId", "") or ""
            elem_norm = str(elem_id).lstrip("_")

            # Drop any Leg3 CNECs related to replaced 3W transformers (LV side not monitored)
            if "-Leg" in elem_norm:
                base_norm = elem_norm.split("-Leg", 1)[0]
                if base_norm in base_to_legs and elem_norm.lower().endswith("-leg3"):
                    continue

            if elem_norm not in base_to_legs:
                new_flow_cnecs.append(cnec)
                continue

            # Replace base 3W FlowCNEC with Leg1 & Leg2 FlowCNECs
            replaced_count += 1
            legs = base_to_legs[elem_norm]
            for idx, leg_id in enumerate(legs, start=1):
                leg_num = _extract_leg_num(leg_id, fallback=idx)
                # Normalize to a single leading underscore if the source contains underscores
                leg_network_id = self._normalize_grid_element_id(str(leg_id))

                updates = {
                    "networkElementId": leg_network_id,
                    "id": _inject_leg_into_id(getattr(cnec, "id", ""), leg_num=leg_num),
                }
                new_flow_cnecs.append(cnec.model_copy(update=updates))
                created_count += 1

        setattr(self._crac, "flowCnecs", new_flow_cnecs)

        if replaced_count:
            logger.info(
                f"[WORKAROUND] FlowCNECs: replaced {replaced_count} 3W-monitored FlowCNECs "
                f"with {created_count} leg-specific FlowCNECs (Leg1/Leg2 only)"
            )

    def get_limits(self):

        if self.network is None:
            logger.error("Network model is not provided. Cannot retrieve limits.")
            return

        logger.info(f"Retrieving operational limits from network model")

        # Get Limit Sets
        limits = self.network.type_tableview('OperationalLimitSet', string_to_number=False).reset_index()

        # Add OperationalLimits
        limits = limits.merge(self.network.key_tableview('OperationalLimit.OperationalLimitSet').reset_index(),
                              left_on='ID',
                              right_on='OperationalLimit.OperationalLimitSet',
                              suffixes=("_OperationalLimitSet", "_OperationalLimit"))

        # Add LimitTypes
        limits = limits.merge(self.network.type_tableview("OperationalLimitType", string_to_number=False).reset_index(),
                              right_on="ID", left_on="OperationalLimit.OperationalLimitType")

        # Resolve the constrained equipment. Flow limits generally refer to a terminal,
        # whereas VoltageLimits refer directly to a BusBarSection through
        # OperationalLimitSet.Equipment. Keep both forms: an inner join here would
        # otherwise discard every direct-equipment VoltageLimit.
        limits["ID_Equipment"] = pd.Series(pd.NA, index=limits.index, dtype="object")
        if 'OperationalLimitSet.Equipment' in limits.columns:
            limits["ID_Equipment"] = limits["ID_Equipment"].fillna(limits['OperationalLimitSet.Equipment'])

        terminals = self.network.type_tableview('Terminal', string_to_number=False)
        terminals = terminals.reset_index() if terminals is not None else pd.DataFrame()
        if 'OperationalLimitSet.Terminal' in limits.columns and 'ID' in terminals.columns:
            limits = limits.merge(
                terminals,
                how="left",
                left_on="OperationalLimitSet.Terminal",
                right_on="ID",
                suffixes=("", "_Terminal"),
            )
            if 'Terminal.ConductingEquipment' in limits.columns:
                limits["ID_Equipment"] = limits["ID_Equipment"].fillna(limits["Terminal.ConductingEquipment"])

        # Add equipment type
        # limits = limits.merge(data.query("KEY == 'Type'"), left_on="ID_Equipment", right_on="ID", suffixes=("", "_Type"))

        # Ensure that Active Power Limits column would be present
        if "ActivePowerLimit.value" not in limits.columns:
            limits["ActivePowerLimit.value"] = pd.NA

        # Get voltages on terminals to convert A limits to MW. VoltageLimits have no
        # terminal and do not require this enrichment, so retain those rows.
        sv_voltages = self.network.type_tableview("SvVoltage", string_to_number=False)
        sv_voltages = sv_voltages.reset_index() if sv_voltages is not None else pd.DataFrame()
        if ('Terminal.TopologicalNode' in limits.columns
                and 'SvVoltage.TopologicalNode' in sv_voltages.columns):
            limits = limits.merge(
                sv_voltages,
                how="left",
                left_on="Terminal.TopologicalNode",
                right_on="SvVoltage.TopologicalNode",
                suffixes=("", "_SvVoltage"),
            )

        # Compute MW approximation where ActivePowerLimit is NaN and Current/Voltage are available
        if "CurrentLimit.value" in limits.columns and "SvVoltage.v" in limits.columns:
            limits["CurrentLimit.value"] = pd.to_numeric(limits["CurrentLimit.value"], errors="coerce")
            limits["SvVoltage.v"] = pd.to_numeric(limits["SvVoltage.v"], errors="coerce")

            condition = limits["ActivePowerLimit.value"].isna() & limits["CurrentLimit.value"].notna() & limits["SvVoltage.v"].notna()
            # Calculate MW and assign
            limits.loc[condition, "ActivePowerLimit.value"] = round(
                ((3 ** 0.5) * limits.loc[condition, "CurrentLimit.value"] * limits.loc[condition, "SvVoltage.v"]) / 1000, 1)

        self.limits = limits

    def update_limits_from_network(self,):

        def _get_limit_fallback_to_patl(instance: object, primary: dict, fallback: dict):
            value = primary.get(instance.networkElementId)
            if value is None:
                fallback_value = fallback.get(instance.networkElementId)
                if fallback_value is not None:
                    logger.warning(f"TATL limit is missing for {instance.name}, using PATL value instead")
                    return fallback_value
            return value

        if self.limits is None:
            self.get_limits()

        logger.info(f"Updating operational limits on CNECs from network model")

        patl_limits = self.limits[self.limits["OperationalLimitType.limitType"].str.endswith(".patl")].groupby("ID_Equipment")
        tatl_limits = self.limits[self.limits["OperationalLimitType.limitType"].str.endswith(".tatl")].groupby("ID_Equipment")

        # Generate mean and max voltages for equipment
        # voltages = patl_limits["SvVoltage.v"].mean().round(1).to_dict()
        # max_voltage = patl_limits["SvVoltage.v"].max().round(1).to_dict()

        patl_current_limits = {}
        tatl_current_limits = {}
        if "CurrentLimit.value" in self.limits.columns:
            patl_current_limits = patl_limits["CurrentLimit.value"].min().to_dict()
            tatl_current_limits = tatl_limits["CurrentLimit.value"].min().to_dict()

        patl_active_power_limits = {}
        tatl_active_power_limits = {}
        if "ActivePowerLimit.value" in self.limits.columns:
            patl_active_power_limits = patl_limits["ActivePowerLimit.value"].min().to_dict()
            tatl_active_power_limits = tatl_limits["ActivePowerLimit.value"].min().to_dict()

        patl_apparent_power_limits = {}
        tatl_apparent_power_limits = {}
        if "ApparentPowerLimit.value" in self.limits.columns:
            patl_apparent_power_limits = patl_limits["ApparentPowerLimit.value"].min().to_dict()
            tatl_apparent_power_limits = tatl_limits["ApparentPowerLimit.value"].min().to_dict()

        # 3W -> 3x2W workaround: map base 3W trafo limits to Leg1 & Leg2 IDs
        if self.workaround and self.workaround.has_3w_replacement():
            patl_current_limits = self.get_limits_for_replaced_3w_trafos(patl_current_limits, kind="current")
            tatl_current_limits = self.get_limits_for_replaced_3w_trafos(tatl_current_limits, kind="current")
            patl_active_power_limits = self.get_limits_for_replaced_3w_trafos(patl_active_power_limits)
            tatl_active_power_limits = self.get_limits_for_replaced_3w_trafos(tatl_active_power_limits)
            patl_apparent_power_limits = self.get_limits_for_replaced_3w_trafos(patl_apparent_power_limits)
            tatl_apparent_power_limits = self.get_limits_for_replaced_3w_trafos(tatl_apparent_power_limits)

        for monitored_element in self._crac.flowCnecs:

            # TODO figure out optimization that same CNEC on preventive and curative instance would be updated

            # Set nominal voltage to operational voltages, taken from SV
            # if operational_voltage := voltages.get(monitored_element.networkElementId):
            #     # TODO add both sides of the equipment when building CRAC nominal voltages
            #     if "_AT" in monitored_element.name:
            #         max_op_voltage = max_voltage.get(monitored_element.networkElementId)
            #         monitored_element.nominalV = [max_op_voltage]
            #         logger.debug(f"Flow CNEC {monitored_element.name} [{monitored_element.instant}] max operational voltage selected: {max_op_voltage}")
            #     else:
            #         monitored_element.nominalV = [operational_voltage]
            #         logger.debug(f"Flow CNEC {monitored_element.name} [{monitored_element.instant}] nominal voltage updated: {operational_voltage}")
            # else:
            #     logger.warning(f"Flow CNEC {monitored_element.name} operational voltage not available, using nominal")

            # Select limits by instant of CNEC
            if monitored_element.instant == "preventive":
                current_limits = patl_current_limits
                active_power_limits = patl_active_power_limits
                apparent_power_limits = patl_apparent_power_limits
            else:
                current_limits = tatl_current_limits
                active_power_limits = tatl_active_power_limits
                apparent_power_limits = tatl_apparent_power_limits

            # Get actual limits
            if limit := _get_limit_fallback_to_patl(instance=monitored_element,
                                                    primary=current_limits,
                                                    fallback=patl_current_limits):
                unit = "ampere"
            elif limit := _get_limit_fallback_to_patl(instance=monitored_element,
                                                      primary=active_power_limits,
                                                      fallback=patl_active_power_limits):
                unit = "megawatt"
            elif limit := _get_limit_fallback_to_patl(instance=monitored_element,
                                                      primary=apparent_power_limits,
                                                      fallback=patl_apparent_power_limits):
                unit = "apparent"
            else:
                logger.warning(f"Limit not found for {monitored_element.name} with element id: {monitored_element.networkElementId}")
                continue

            # Set update thresholds (limits)
            monitored_element.thresholds = [models.Threshold(max=limit, min=limit * -1, side=1, unit=unit)]

    def process_contingencies(self, specific_contingencies: list | None = None):

        contingency_equipment = self.data.type_tableview("ContingencyEquipment", string_to_number=False)
        contingencies = self.data.key_tableview("Contingency.normalMustStudy", string_to_number=False)
        contingencies = contingencies.merge(contingency_equipment,
                                            left_on="IdentifiedObject.mRID",
                                            right_on="ContingencyElement.Contingency",
                                            suffixes=("_ContingencyElement", "_ContingencyEquipment"))

        # Filter contingencies if specific_contingencies is provided
        if specific_contingencies:
            contingencies = contingencies[contingencies['IdentifiedObject.mRID_ContingencyElement'].isin(specific_contingencies)]
            if contingencies.empty:
                logger.warning(f"No contingencies found for specified IDs: {specific_contingencies}")
                return

        for mrid, data in contingencies.groupby("IdentifiedObject.mRID_ContingencyElement"):
            name = data["IdentifiedObject.name_ContingencyElement"].iloc[0]
            contingency_type = data["Type_ContingencyElement"].iloc[0]

            # TODO [TEMPORARY] - perform consistency check
            if not all(data['ContingencyEquipment.Equipment'].isin(self.network.ID)):
                logger.warning(f"At least one of the contingency equipment does not exist in network model: {name}")

            contingency = models.Contingency(
                id=mrid,
                name=name,
                networkElementsIds=data['ContingencyEquipment.Equipment'].to_list()
            )
            self._crac.contingencies.append(contingency)
            logger.debug(f"Added contingency of type {contingency_type}: {name}")

    def contingencies_3w_workaround(self):
        """
        If replace 3w trafo with 3x 2w trafo workaround is enabled, re-build contingencies to ensure that all the replaced 3w transformer legs are part of the contingency element(s)
        Returns: Replaced contingency (if a 3w trafo contingency was passed) with correct one that has all the replaced 3w trafo legs grid element IDs included
        """
        if not self.workaround.has_3w_replacement():
            return

        # Map: base_3w_id -> list of 2w leg ids (include Leg3 for contingencies)
        base_to_legs = self._get_base_to_legs_map(include_leg3=True)

        for contingency in self._crac.contingencies:

            original_ids = contingency.networkElementsIds or [ ]
            if not original_ids:
                continue

            new_ids: list[ str ] = [ ]
            replaced = False

            for elem_id in original_ids:
                elem_str = str(elem_id)
                elem_norm = elem_str.lstrip("_")

                # If the contingency already references a leg id ('...-LegX'), use its base id
                base_norm = elem_norm.split("-Leg", 1)[ 0 ]

                if base_norm in base_to_legs:
                    # Replace the 3W element (or any single leg) with *all* its 2W legs
                    new_ids.extend(base_to_legs[ base_norm ])
                    replaced = True
                else:
                    new_ids.append(elem_str)

            # Always normalize leading underscores (fix '__' -> '_') and deduplicate while preserving order
            new_ids = [ self._normalize_grid_element_id(x) for x in new_ids if x ]
            contingency.networkElementsIds = list(dict.fromkeys(new_ids))

            if replaced:
                logger.info(f"[WORKAROUND] Contingency {contingency.name} 3W elements replaced with 2W elements")

    def process_cnecs(self):
        """
        We want to always monitor all assessed elements, so we create CNECs for each assessed element.
        This process always looks in already defined contingencies to have in synchronized.
        """

        assessed_elements = self.data.type_tableview("AssessedElement", string_to_number=False)

        # Flow CNECs must reference ConductingEquipment. Voltage and angle CNECs
        # are not built from the AE profile.
        if 'AssessedElement.ConductingEquipment' not in assessed_elements.columns:
            assessed_elements['AssessedElement.ConductingEquipment'] = pd.NA
        assessed_elements = assessed_elements.dropna(subset=['AssessedElement.ConductingEquipment'])

        # TODO [TEMPORARY] - perform consistency check
        missing = assessed_elements[~assessed_elements['AssessedElement.ConductingEquipment'].isin(self.network.ID)]
        for _, row in missing.iterrows():
            logger.warning(f"Assessed element does not exist in network model: {row['IdentifiedObject.name']}")
        assessed_elements = assessed_elements.drop(index=missing.index)

        # TODO [TEMPORARY] - pre-emptive exclusion of 3W transformers from CNECs, disabled due to 3W workaround.
        # _power_transformers = self.network.type_tableview('PowerTransformer')
        # _transformer_ends = self.network.type_tableview('PowerTransformerEnd')
        # _power_transformers = _power_transformers.merge(
        #     _transformer_ends['PowerTransformerEnd.PowerTransformer'].value_counts(),
        #     left_index=True,
        #     right_index=True,
        #     how='left'
        # )
        # transformers_3w = _power_transformers[_power_transformers['count'] == 3]
        # exclude = assessed_elements[assessed_elements['AssessedElement.ConductingEquipment'].isin(transformers_3w.index)]
        # for _, row in exclude.iterrows():
        #     logger.warning(f"Assessed element excluded as 3W transformers not supported: {row['IdentifiedObject.name']}")
        # assessed_elements = assessed_elements.drop(index=exclude.index)

        for ae in assessed_elements.to_dict('records'):

            # Exclude assessed elements which normalEnabled = false
            if ae.get('AssessedElement.normalEnabled', 'false') == 'false':
                logger.warning(f"Assessed element excluded due to 'normalEnabled' is false or missing: {ae['IdentifiedObject.name']}")
                continue

            # Get flag whether assessed element should be included in preventive state
            in_base_case = ae.get("AssessedElement.inBaseCase", "false").lower() == 'true'

            # Define whether element secured/scanned
            secured = bool(ae.get("AssessedElement.SecuredForRegion", False))
            scanned = bool(ae.get("AssessedElement.ScannedForRegion", False))

            # Create CNEC object for assessed element
            cnec = models.FlowCnec(
                id=f"{ae['IdentifiedObject.mRID']}",
                name=ae['IdentifiedObject.name'],
                description=ae['IdentifiedObject.description'] or "",
                networkElementId=ae['AssessedElement.ConductingEquipment'],
                operator=ae['AssessedElement.AssessedSystemOperator'],
                thresholds=[models.Threshold()],
                optimized=secured,
                monitored=scanned,
            )

            # Include CNEC in preventive state if defined
            if in_base_case:
                cnec_preventive = cnec.model_copy(
                    update={"instant": "preventive", "id": f"{ae['IdentifiedObject.mRID']}-preventive"}
                )
                self._crac.flowCnecs.append(cnec_preventive)
                logger.debug(f"Added CNEC {ae['IdentifiedObject.name']} for preventive state")
            else:
                logger.warning(f"Assessed element excluded from preventive state due to 'inBaseCase' is false: {ae['IdentifiedObject.name']}")

            # Include curative CNEC for each contingency defined
            for contingency in self._crac.contingencies:
                cnec_curative = cnec.model_copy(
                    update={"contingencyId": contingency.id, "instant": "curative", "id": f"{ae['IdentifiedObject.mRID']}-curative"}
                )
                self._crac.flowCnecs.append(cnec_curative)
                logger.debug(f"Added CNEC {ae['IdentifiedObject.name']} for curative state on contingency: {contingency.name}")

    """Dormant ER VoltageAngleLimit -> AngleCnec support."""
    def _get_object_attributes(self, object_id: str | None) -> dict:
        """Collect an object's attributes from the NC and EQ triplet stores."""
        if not object_id:
            return {}

        attributes = {}
        for store in (self.data, self.network):
            if store is None:
                continue
            rows = store[store.ID == object_id]
            for key, value in zip(rows.KEY, rows.VALUE):
                attributes.setdefault(key, value)
        return attributes

    def _resolve_terminal_equipment(self, terminal_id: str | None) -> str | None:
        """Resolve a Terminal reference to its ConductingEquipment."""
        return self._get_object_attributes(terminal_id).get("Terminal.ConductingEquipment")

    def _append_angle_cnec(self, cnec: models.AngleCnec, in_base_case: bool) -> None:
        """Append preventive and contingency-specific copies of an angle CNEC."""
        if self._crac.angleCnecs is None:
            self._crac.angleCnecs = []

        if in_base_case:
            self._crac.angleCnecs.append(cnec.model_copy(update={
                "instant": "preventive",
                "id": f"{cnec.id}-preventive",
            }))
        else:
            logger.warning(f"AngleCnec excluded from preventive state because inBaseCase is false: {cnec.name}")

        for contingency in self._crac.contingencies:
            self._crac.angleCnecs.append(cnec.model_copy(update={
                "contingencyId": contingency.id,
                "instant": "curative",
                "id": f"{cnec.id}-curative",
            }))

    def _create_angle_cnec(self, assessed_element: dict, limit_attributes: dict) -> None:
        """Create an AngleCnec from one ER VoltageAngleLimit."""
        name = assessed_element["IdentifiedObject.name"]
        limit_type = self._get_object_attributes(
            limit_attributes.get("OperationalLimit.OperationalLimitType")
        )
        limit_set = self._get_object_attributes(
            limit_attributes.get("OperationalLimit.OperationalLimitSet")
        )

        try:
            value = float(limit_attributes.get("VoltageAngleLimit.normalValue"))
        except (TypeError, ValueError):
            logger.warning(f"AngleCnec excluded due to missing or invalid VoltageAngleLimit normalValue: {name}")
            return
        if value < 0:
            logger.warning(f"AngleCnec excluded because VoltageAngleLimit normalValue is negative: {name}")
            return

        direction = str(limit_type.get("OperationalLimitType.direction", ""))
        flow_to_reference = limit_attributes.get("VoltageAngleLimit.isFlowToRefTerminal")
        if direction.endswith("absoluteValue"):
            threshold = models.MonitoringThreshold(unit="degree", min=-value, max=value)
        elif direction.endswith(".high"):
            threshold = models.MonitoringThreshold(unit="degree", max=value)
        elif direction.endswith(".low"):
            threshold = models.MonitoringThreshold(unit="degree", min=-value)
        else:
            logger.warning(f"AngleCnec excluded due to unsupported OperationalLimitType direction '{direction}': {name}")
            return
        if not direction.endswith("absoluteValue") and flow_to_reference is None:
            logger.warning(f"AngleCnec excluded because isFlowToRefTerminal is missing: {name}")
            return

        reference_element = self._resolve_terminal_equipment(
            limit_attributes.get("VoltageAngleLimit.AngleReferenceTerminal")
        )
        limited_element = self._resolve_terminal_equipment(
            limit_set.get("OperationalLimitSet.Terminal")
        )
        if not reference_element or not limited_element:
            logger.warning(f"AngleCnec excluded because its terminal equipment could not be resolved: {name}")
            return

        if str(flow_to_reference).lower() == "true":
            exporting_element, importing_element = reference_element, limited_element
        else:
            exporting_element, importing_element = limited_element, reference_element

        cnec = models.AngleCnec(
            id=str(assessed_element["IdentifiedObject.mRID"]),
            name=name,
            description=assessed_element.get("IdentifiedObject.description") or "",
            exportingNetworkElementId=exporting_element,
            importingNetworkElementId=importing_element,
            operator=assessed_element.get("AssessedElement.AssessedSystemOperator") or "",
            thresholds=[threshold],
        )
        in_base_case = str(assessed_element.get("AssessedElement.inBaseCase", "false")).lower() == "true"
        self._append_angle_cnec(cnec, in_base_case)

    def process_angle_cnecs_from_data(self) -> None:
        """Create AngleCnecs from ER VoltageAngleLimits when explicitly requested.

        This method is intentionally not called by :meth:`build_crac`. It is retained
        for the future ER-profile angle-monitoring workflow.
        """
        try:
            angle_limits = self.data.type_tableview("VoltageAngleLimit", string_to_number=False)
        except Exception:
            angle_limits = None

        if angle_limits is None or angle_limits.empty:
            logger.info("No ER VoltageAngleLimits found, skipping angle CNEC creation")
            return

        created_before = len(self._crac.angleCnecs or [])
        existing = {
            str(cnec.id).rsplit("-", 1)[0]
            for cnec in self._crac.angleCnecs or []
        }
        for limit_id, row in angle_limits.iterrows():
            limit_attributes = row.to_dict()
            mrid = limit_attributes.get("IdentifiedObject.mRID") or limit_id
            if str(mrid) in existing:
                logger.debug(f"AngleCnec already exists for VoltageAngleLimit: {mrid}")
                continue

            self._create_angle_cnec({
                "IdentifiedObject.mRID": mrid,
                "IdentifiedObject.name": limit_attributes.get("IdentifiedObject.name") or str(mrid),
                "IdentifiedObject.description": limit_attributes.get("IdentifiedObject.description") or "",
                "AssessedElement.inBaseCase": "true",
            }, limit_attributes)

        logger.info(
            f"Created {len(self._crac.angleCnecs or []) - created_before} angle CNECs from ER VoltageAngleLimits"
        )

    """
    Voltage CNECs derived directly from the network model (EQ profile)
    """
    def _build_voltage_level_map(self) -> dict[str, str]:
        """Build an equipment -> containing VoltageLevel map in a single pass.

        Resolving several hundred BusBarSections one by one is prohibitively slow,
        so the containment hierarchy is collected once and traversed in memory.
        """
        if self.network is None:
            return {}

        def _table(object_type: str):
            try:
                table = self.network.type_tableview(object_type, string_to_number=False)
            except Exception:
                return None
            if table is None or getattr(table, "empty", True):
                return None
            return table

        voltage_levels_table = _table("VoltageLevel")
        voltage_levels = set(voltage_levels_table.index) if voltage_levels_table is not None else set()

        # Collect containment references: BusBarSection -> (Bay) -> VoltageLevel
        containers: dict[str, str] = {}
        for object_type in ("BusbarSection", "Bay"):
            table = _table(object_type)
            if table is None:
                continue
            for column in ("Equipment.EquipmentContainer", "Bay.VoltageLevel"):
                if column in table.columns:
                    containers.update(table[column].dropna().to_dict())

        resolved: dict[str, str] = {}
        for element_id in containers:
            current = element_id
            for _ in range(3):
                if current in voltage_levels:
                    resolved[element_id] = current
                    break
                current = containers.get(current)
                if current is None:
                    break

        return resolved

    def _build_voltage_level_tso_map(self) -> dict[str, str]:
        """Map a VoltageLevel to the modeling authority of its source EQ profile.

        CGMES carries the TSO responsible for a model in the FullModel header as
        ``Model.modelingAuthoritySet``. Every triplet retains the source profile's
        ``INSTANCE_ID``; this lets us use that authority without inferring TSO
        ownership from an equipment name or geography.
        """
        if self.network is None:
            return {}

        authorities = self.network.loc[
            self.network["KEY"].eq("Model.modelingAuthoritySet"),
            ["INSTANCE_ID", "VALUE"],
        ].dropna(subset=["VALUE"])
        if authorities.empty:
            logger.info("No CGMES modeling-authority header found; voltage CNEC TSO will be unknown")
            return {}

        authority_by_instance = (
            authorities.drop_duplicates(subset="INSTANCE_ID", keep="first")
            .set_index("INSTANCE_ID")["VALUE"]
            .to_dict()
        )
        voltage_level_instances = self.network.loc[
            self.network["KEY"].eq("Type") & self.network["VALUE"].eq("VoltageLevel"),
            ["ID", "INSTANCE_ID"],
        ]
        return voltage_level_instances.assign(
            operator=voltage_level_instances["INSTANCE_ID"].map(authority_by_instance)
        ).dropna(subset=["operator"]).drop_duplicates(subset="ID", keep="first").set_index("ID")["operator"].to_dict()

    def process_voltage_cnecs_from_network(self):
        """Create VoltageCnecs from the VoltageLimits defined in the network model (EQ profile).

        Voltage CNECs are derived directly from EQ VoltageLimits; the AE profile is not used.

        Monitoring scope:
            - all TSOs in the merged model, including PSE
            - transmission voltage levels only (nominal voltage >= MIN_MONITORED_NOMINAL_VOLTAGE_KV)

        Thresholds are permanent high- and low-voltage limits. Temporary limits are intentionally not used.

        Voltage CNECs are only monitored (never optimised), so they are created for the curative
        instant alone - the state after a contingency, where voltage deviations actually occur.
        """
        if self.network is None:
            logger.warning("Network model is not available, skipping voltage CNEC creation")
            return

        try:
            voltage_limits = self.network.type_tableview("VoltageLimit", string_to_number=False)
        except Exception:
            voltage_limits = None

        if voltage_limits is None or voltage_limits.empty or "VoltageLimit.value" not in voltage_limits.columns:
            logger.info("No VoltageLimits found in network model, skipping voltage CNEC creation")
            return

        if not self._crac.contingencies:
            logger.warning("No contingencies defined, skipping voltage CNEC creation (curative instant only)")
            return

        # Resolve each voltage limit independently from the FlowCNEC limit table.
        # That table requires Terminal/SvVoltage joins which are not present for
        # OperationalLimitSet.Equipment-based voltage limits.
        try:
            limit_sets = self.network.type_tableview("OperationalLimitSet", string_to_number=False)
            limit_types = self.network.type_tableview("OperationalLimitType", string_to_number=False)
            terminals = self.network.type_tableview("Terminal", string_to_number=False)
        except Exception as error:
            logger.warning(f"Unable to retrieve voltage-limit references from network model: {error}")
            return

        if "OperationalLimit.OperationalLimitSet" not in voltage_limits.columns:
            logger.warning("VoltageLimits have no OperationalLimitSet reference, skipping voltage CNEC creation")
            return

        equipment_by_limit_set = {}
        if "OperationalLimitSet.Equipment" in limit_sets.columns:
            equipment_by_limit_set.update(limit_sets["OperationalLimitSet.Equipment"].dropna().to_dict())
        if ("OperationalLimitSet.Terminal" in limit_sets.columns
                and "Terminal.ConductingEquipment" in terminals.columns):
            terminal_equipment = terminals["Terminal.ConductingEquipment"].dropna().to_dict()
            for limit_set_id, terminal_id in limit_sets["OperationalLimitSet.Terminal"].dropna().items():
                equipment_by_limit_set.setdefault(limit_set_id, terminal_equipment.get(terminal_id))

        limit_kind_by_type = (limit_types["OperationalLimitType.limitType"].fillna("").astype(str).to_dict()
                              if "OperationalLimitType.limitType" in limit_types.columns else {})
        infinite_duration_by_type = (limit_types["OperationalLimitType.isInfiniteDuration"].to_dict()
                                     if "OperationalLimitType.isInfiniteDuration" in limit_types.columns else {})

        equipment = voltage_limits["OperationalLimit.OperationalLimitSet"].map(equipment_by_limit_set)
        limit_type = (voltage_limits["OperationalLimit.OperationalLimitType"]
                      if "OperationalLimit.OperationalLimitType" in voltage_limits.columns
                      else pd.Series(pd.NA, index=voltage_limits.index, dtype="object"))
        limit_kind = limit_type.map(limit_kind_by_type).fillna("").astype(str)
        is_permanent = limit_type.map(infinite_duration_by_type).fillna("true").astype(str).str.lower() != "false"
        value = pd.to_numeric(voltage_limits["VoltageLimit.value"], errors="coerce")

        # Several busbars can belong to the same VoltageLevel, group the limits accordingly.
        voltage_level_map = self._build_voltage_level_map()
        tso_by_voltage_level = self._build_voltage_level_tso_map()
        voltage_level = equipment.map(voltage_level_map)

        def _aggregate(mask, how: str) -> dict:
            selection = mask & value.gt(0) & voltage_level.notna()
            if not selection.any():
                return {}
            return value[selection].groupby(voltage_level[selection]).agg(how).to_dict()

        # Permanent limits only, strictest value per voltage level.
        high = _aggregate(limit_kind.str.endswith("highVoltage") & is_permanent, "min")
        low = _aggregate(limit_kind.str.endswith("lowVoltage") & is_permanent, "max")

        unresolved = int((value.notna() & equipment.notna() & voltage_level.isna()).sum())
        if unresolved:
            logger.debug(f"{unresolved} VoltageLimits skipped, containing VoltageLevel could not be resolved")

        # Nominal voltage per VoltageLevel, used to keep only the transmission levels
        nominal_voltages = {}
        names = {}
        try:
            voltage_levels = self.network.type_tableview("VoltageLevel", string_to_number=False)
            if "VoltageLevel.BaseVoltage" in voltage_levels.columns:
                nominal_voltages = voltage_levels["VoltageLevel.BaseVoltage"].map(self.base_voltages).dropna().to_dict()
            if "IdentifiedObject.name" in voltage_levels.columns:
                names = voltage_levels["IdentifiedObject.name"].to_dict()
        except Exception:
            pass
        if not nominal_voltages:
            logger.warning("Nominal voltages unavailable, voltage level threshold filter is not applied")

        created = 0
        skipped_below_threshold = 0

        for element_id in sorted(set(high) | set(low)):
            nominal = nominal_voltages.get(element_id)
            if nominal is not None and float(nominal) < self.MIN_MONITORED_NOMINAL_VOLTAGE_KV:
                skipped_below_threshold += 1
                continue

            name = names.get(element_id) or element_id
            thresholds = [models.MonitoringThreshold(unit="kilovolt", max=high.get(element_id), min=low.get(element_id))]
            operator = tso_by_voltage_level.get(element_id, "")

            for contingency in self._crac.contingencies:
                self._crac.voltageCnecs.append(models.VoltageCnec(
                    id=f"{element_id}-voltage-curative-{contingency.id}",
                    name=f"{name} voltage",
                    description="",
                    networkElementId=element_id,
                    operator=operator,
                    thresholds=thresholds,
                    instant="curative",
                    contingencyId=contingency.id,
                ))
                created += 1
                logger.debug(f"Added VoltageCnec {name} for curative state on contingency: {contingency.name}")

        if skipped_below_threshold:
            logger.info(f"{skipped_below_threshold} voltage levels skipped, nominal voltage below {self.MIN_MONITORED_NOMINAL_VOLTAGE_KV} kV")
        logger.info(f"Created {created} voltage CNECs from network model VoltageLimits")

    def process_remedial_actions(self):
        """
        TopologyAction type grid alteration can only have property range with direction "none" or "upAndDown"
        "none" - sets value only what defined under normalValue
        "upAndDown" - allows RAO to connect or disconnect equipment not depending on what in normalValue, the action
        not changing the current status of the equipment is removed by remove_ineffective_up_and_down_actions()
        """

        def _get_opposite_terminal_connection_value(value: str):
            return "open" if value == "close" else "close"

        self._up_and_down_ids = set()

        # Grid state alteration remedial actions
        grid_state_alteration = self.data.key_tableview("GridStateAlteration.GridStateAlterationRemedialAction",
                                                        string_to_number=False)
        remedial_actions = self.data.type_tableview("GridStateAlterationRemedialAction", string_to_number=False)
        manual = self.remedial_action_ids is not None
        if manual:
            remedial_actions = remedial_actions[remedial_actions["IdentifiedObject.mRID"].isin(self.remedial_action_ids)]
            logger.info(f"Manual validation: {len(remedial_actions)} of {len(self.remedial_action_ids)} selected "
                        f"remedial actions found in the remedial action lists")
        # Exclude remedial actions which normalAvailable = false, the selected ones of a manual validation are kept
        not_available = remedial_actions["RemedialAction.normalAvailable"].astype(str).str.lower() == "false"
        for name in remedial_actions.loc[not_available, "IdentifiedObject.name"]:
            if manual:
                logger.info(f"Remedial action 'normalAvailable' false ignored for manual validation: {name}")
            else:
                logger.warning(f"Remedial action excluded due to 'normalAvailable' is false: {name}")
        if not manual:
            remedial_actions = remedial_actions[~not_available]
        remedial_actions = remedial_actions.merge(grid_state_alteration,
                                                  left_on="IdentifiedObject.mRID",
                                                  right_on="GridStateAlteration.GridStateAlterationRemedialAction",
                                                  suffixes=("_GridStateAlterationRemedialAction", "_GridStateAlteration"))
        property_ranges = self.data.type_tableview("StaticPropertyRange", string_to_number=False)

        for mrid, data in remedial_actions.groupby("IdentifiedObject.mRID_GridStateAlterationRemedialAction"):

            # Get relevant property ranges for the remedial action
            ranges = property_ranges[property_ranges['RangeConstraint.GridStateAlteration'].isin(data['IdentifiedObject.mRID_GridStateAlteration'])]
            # Validate whether all alterations similar direction attribute of property ranges
            directions = ranges['RangeConstraint.direction'].apply(lambda x: x.split(".")[-1])
            if len(directions.unique()) > 1:
                logger.warning(f"Remedial action contains alterations with different property range directions: {mrid}")
                logger.warning(f"Not supported by CRAC builder, ignoring remedial action")
                continue

            # Create network elements property modification
            actions = []
            for action in data.to_dict("records"):

                # Get type of alteration action
                action_type = action.get("Type_GridStateAlteration", None)
                if action_type is None:
                    logger.warning(f"Grid state alteration type is unknown or not supported: {action['IdentifiedObject.mRID_GridStateAlteration']}")
                    continue

                # Get relevant property ranges for the action
                ranges = property_ranges[property_ranges['RangeConstraint.GridStateAlteration'] == action['IdentifiedObject.mRID_GridStateAlteration']]
                if ranges.empty:
                    logger.warning(f"No relevant property ranges found for {action_type}: {action['IdentifiedObject.mRID_GridStateAlteration']}")
                    logger.warning(f"Using default property range value: 0")
                    normal_value = 0
                else:
                    # TODO Need support if multiple property ranges are defined
                    # Use the first range's normal value
                    normal_value = ranges.iloc[0]['RangeConstraint.normalValue']

                # TODO create a mapping table of supported action type
                # TODO give normal value under generic name like "normalValue" to models and handle with alias
                if action_type == 'TopologyAction':
                    # TODO map different types of actions, depending on current state of equipment (might need SIS NC profile implementation)
                    element_id = action.get("TopologyAction.Equipment")
                    referenced_action = models.TerminalsAction
                elif action_type == 'ShuntCompensatorModification':
                    element_id = action.get("ShuntCompensatorModification.ShuntCompensator")
                    referenced_action = models.ShuntCompensatorPositionAction
                else:
                    logger.warning(f"Grid state alteration type is not supported: {action_type}")
                    continue

                # TODO [TEMPORARY] - perform consistency check of action (not optimal doing one by one)
                if element_id not in self.network.ID.values:
                    logger.warning(f"Alteration equipment of remedial action does not exist in network model: {action['IdentifiedObject.name_GridStateAlteration']}")
                    continue

                # Create action object
                action = referenced_action(networkElementId=element_id, normalValue=normal_value)
                actions.append(action)

            # Create network action object if any of the actions were created
            if not actions:
                logger.warning(f"No actions available for GridStateAlterationRemedialAction: {mrid}")
                continue

            network_action = models.NetworkAction(
                id=data['IdentifiedObject.mRID_GridStateAlterationRemedialAction'].iloc[0],
                name=data['IdentifiedObject.name_GridStateAlterationRemedialAction'].iloc[0],
                operator=data['RemedialAction.RemedialActionSystemOperator'].iloc[0],
                onInstantUsageRules=[
                    {
                        # "usageMethod": "available", # Not supported in CRAC version 2.11
                        # Manual validation checks curative remedial actions only
                        "instant": "curative" if manual else data["RemedialAction.kind"].iloc[0].split(".")[-1]
                    }
                ],
                terminalsConnectionActions=[i for i in actions if isinstance(i, models.TerminalsAction)],
                shuntCompensatorPositionActions=[i for i in actions if isinstance(i, models.ShuntCompensatorPositionAction)],
            )
            self._crac.networkActions.append(network_action)

            # Check whether directions is "upAndDown", then multiple network actions have to be defined in CRAC
            if directions.unique().item() == "upAndDown" and getattr(network_action, "terminalsConnectionActions", None):
                logger.debug(f"Remedial action defined with 'upAndDown' direction, adding opposite terminal connection actions")
                _opposite_terminal_actions = [x.model_copy(update={"actionType": _get_opposite_terminal_connection_value(x.actionType)}) for x in actions]
                _updates = {
                    "id": f"{data['IdentifiedObject.mRID_GridStateAlterationRemedialAction'].iloc[0]}{OPPOSITE_DIRECTION_SUFFIX}",
                    "terminalsConnectionActions": _opposite_terminal_actions,
                }
                opposite_network_action = network_action.model_copy(update=_updates)
                self._crac.networkActions.append(opposite_network_action)
                self._up_and_down_ids.update({network_action.id, opposite_network_action.id})

    def _violation_operator(self, violated_element_ids: list[str]) -> str | None:
        """
        TSO (CNEC operator) of the violated elements, taken from the CNECs already built.
        SAR ACDCTerminal ids are resolved to their equipment when they are Terminals; 3W legs
        ('-LegN') match their base transformer. Ids are ordered by loading, the first one wins.
        """
        operators = {}
        for cnec in self._crac.flowCnecs:
            operators.setdefault(re.sub(r"-Leg\d+$", "", str(cnec.networkElementId)).lstrip("_"), cnec.operator)

        found = []
        for element_id in violated_element_ids:
            element_id = str(element_id).lstrip("_")
            equipment = str(self._resolve_terminal_equipment(element_id) or element_id).lstrip("_")
            if operator := operators.get(equipment):
                found.append(operator)
        if len(set(found)) > 1:
            logger.warning(f"Violations in several TSOs {sorted(set(found))}, redispatch scoped to the most loaded: {found[0]}")
        return found[0] if found else None

    def process_redispatch_actions(self, instant: str = "curative", violated_element_ids: list[str] | None = None):
        """
        Redispatching RotatingMachineAction remedial actions -> one InjectionRangeAction per unit.

        Retrieved from the same remedial action data (NC RemedialAction profile) as the topology
        actions. Pmin/Pmax come from the StaticPropertyRange normalValue of the DOWN/UP alterations
        and availability from normalAvailable/normalEnabled; the network model is not used.
        Costs are assigned afterwards for all remedial actions by apply_costs().
        With violated_element_ids, only the redispatch actions of the TSO that has the violation
        are kept (see _violation_operator); without a TSO match no redispatch action is added.
        See rao.crac.costly_ra.redispatch for the mapping rules.
        """
        rows = NcRemedialActionRowSource(self.data).read()
        if violated_element_ids is not None:
            operator = self._violation_operator(violated_element_ids)
            if operator is None:
                logger.warning(f"No CNEC operator found for violated elements {list(violated_element_ids)}, "
                               f"no redispatch actions added")
                rows = []
            else:
                rows = [row for row in rows if row.party == operator]
                logger.info(f"Redispatch scoped to violation TSO {operator}: {len(rows)} remedial action rows")
        result = build_injection_range_actions(rows, instant=instant)
        logger.debug(f"Redispatch remedial actions:\n{result.summary()}")
        if result.actions:
            self._crac.injectionRangeActions = list(self._crac.injectionRangeActions or []) + result.actions
        return result

    def _violation_countries(self, violated_element_ids: list[str]) -> list[str]:
        """Countries of the first violated element found in the network (ids ordered by loading), two for a tie-line."""
        countries = element_countries(self.iidm_network)
        for element_id in violated_element_ids:
            element_id = str(element_id).lstrip("_")
            equipment = str(self._resolve_terminal_equipment(element_id) or element_id).lstrip("_")
            if found := countries.get(re.sub(r"-Leg\d+$", "", equipment)):
                return sorted(found)
        return []

    def process_countertrade_actions(self, instant: str = "curative", violated_element_ids: list[str] | None = None):
        """
        Countertrade injection range actions: one per country (RA list units, keys = share of the
        current output in the network) and one per HVDC boundary injection.

        With violated_element_ids, only the countries of the most loaded violation and their
        neighbours in the network (neighbour_countries) are included; without a match no countertrade
        action is added. See rao.crac.costly_ra.countertrade for the mapping rules.
        """
        if self.iidm_network is None:
            logger.warning("No pypowsybl network given to the CRAC builder, no countertrade actions added")
            return None
        countries = set(COUNTRIES_TO_COUNTERTRADE)
        if violated_element_ids is not None:
            violation = self._violation_countries(violated_element_ids)
            neighbours = neighbour_countries(self.iidm_network)
            logger.debug(f"Neighbour countries in the network: {neighbours}")
            countries = scope_countries(violation, COUNTRIES_TO_COUNTERTRADE, neighbours)
            if not countries:
                logger.warning(f"No country found for violated elements {list(violated_element_ids)}, "
                               f"no countertrade actions added")
                return None
            logger.info(f"Countertrade scoped to violation countries {violation}: {sorted(countries)}")
        result = build_countertrade_actions(NcRemedialActionRowSource(self.data).read(),
                                            network_generators(self.iidm_network), countries,
                                            boundary_generators=find_boundary_generators(self.iidm_network),
                                            instant=instant)
        logger.debug(f"Countertrade remedial actions:\n{result.summary()}")
        if result.actions:
            self._crac.injectionRangeActions = list(self._crac.injectionRangeActions or []) + result.actions
        return result

    def _get_replaced_3w_grid_state_alteration_ids(self) -> dict[str, list[str]]:
        """Map replaced 3W transformer IDs to CRAC grid-state alteration IDs.

        The original CRAC remedial action data references the 3W transformer as
        topology action equipment. After the network workaround replaces that
        transformer with 2W legs, this mapping identifies which grid-state
        alterations originally targeted each replaced 3W transformer.
        """
        if not self.workaround or not self.workaround.has_3w_replacement():
            return {}

        base_to_legs = self._get_base_to_legs_map(include_leg3=True)
        if not base_to_legs:
            return {}

        try:
            topology_actions = self.data.type_tableview("TopologyAction", string_to_number=False)
        except Exception:
            return {}

        if topology_actions is None or topology_actions.empty:
            return {}

        equipment_column = None
        for candidate in "TopologyAction.Equipment":
            if "TopologyAction.Equipment" in topology_actions.columns:
                equipment_column = candidate
                break

        if equipment_column is None or "IdentifiedObject.mRID" not in topology_actions.columns:
            return {}

        base_ids = set(base_to_legs)
        result: dict[str, list[str]] = {base_id: [] for base_id in base_ids}

        for row in topology_actions.to_dict("records"):
            equipment_id = row.get(equipment_column)
            if equipment_id is None:
                continue

            equipment_norm = str(equipment_id).lstrip("_")
            base_norm = equipment_norm.split("-Leg", 1)[0]
            if base_norm not in base_ids:
                continue

            alteration_id = row.get("IdentifiedObject.mRID")
            if alteration_id and alteration_id not in result[base_norm]:
                result[base_norm].append(alteration_id)

        return {base_id: alteration_ids for base_id, alteration_ids in result.items() if alteration_ids}

    def remedial_actions_3w_workaround(self):
        """
        If replace 3w trafo with 3x 2w trafo workaround is enabled, re-build remedial actions
        to ensure terminal connection actions targeting replaced 3w transformers target all
        replacement 2w transformer legs instead.
        """
        if not self.workaround or not self.workaround.has_3w_replacement():
            return

        base_to_legs = self._get_base_to_legs_map(include_leg3=True)
        if not base_to_legs:
            return

        network_actions = list(getattr(self._crac, "networkActions", []) or [])
        if not network_actions:
            return

        leg_re = re.compile(r"-Leg(?P<num>[0-9]+)$", re.IGNORECASE)

        def _leg_sort_key(leg_id: str) -> tuple[int, str]:
            m = leg_re.search(str(leg_id))
            if not m:
                return (999, str(leg_id))
            try:
                return (int(m.group("num")), str(leg_id))
            except Exception:
                return (999, str(leg_id))

        alteration_ids_by_3w = self._get_replaced_3w_grid_state_alteration_ids()
        if alteration_ids_by_3w:
            logger.debug(
                f"[WORKAROUND] Found remedial action grid-state alterations for replaced 3W transformers: {alteration_ids_by_3w}")

        replaced_count = 0
        created_count = 0

        for network_action in network_actions:
            terminal_actions = getattr(network_action, "terminalsConnectionActions", None)
            if not terminal_actions:
                continue

            new_terminal_actions: list[models.TerminalsAction] = []
            replaced_in_network_action = False

            for terminal_action in terminal_actions:
                elem_id = getattr(terminal_action, "networkElementId", "") or ""
                elem_norm = str(elem_id).lstrip("_")
                base_norm = elem_norm.split("-Leg", 1)[0]

                if base_norm not in base_to_legs:
                    new_terminal_actions.append(terminal_action.model_copy())
                    continue

                legs = sorted(base_to_legs[base_norm], key=_leg_sort_key)
                if not legs:
                    logger.warning(f"[WORKAROUND] Remedial action {network_action.name} references replaced 3W transformer {elem_id}, but no replacement 2W legs were found")
                    new_terminal_actions.append(terminal_action.model_copy())
                    continue

                replaced_in_network_action = True
                replaced_count += 1
                for leg_id in legs:
                    new_terminal_actions.append(
                        terminal_action.model_copy(
                            update={"networkElementId": self._normalize_grid_element_id(str(leg_id))}
                        )
                    )
                    created_count += 1

            if replaced_in_network_action:
                network_action.terminalsConnectionActions = new_terminal_actions

        if replaced_count:
            logger.info(f"[WORKAROUND] Remedial actions: replaced {replaced_count} 3W terminal connection actions with {created_count} leg-specific terminal connection actions"
            )

    def _equipment_in_service(self) -> dict[str, bool]:
        """
        Equipment id (without leading '_') -> connected at all its ends in the pypowsybl network, a branch
        disconnected at one end is out of service. In node-breaker voltage levels pypowsybl derives the terminal
        connection from the switches, equipment behind an open breaker or disconnector is disconnected.
        """
        if self._in_service is None:
            # Once per network, the CRAC is built once per contingency
            network = self.iidm_network
            frames = [network.get_branches(attributes=["connected1", "connected2"]),
                      network.get_3_windings_transformers(attributes=["connected1", "connected2", "connected3"]),
                      # Boundary lines (tie line halves), generators, loads, shunt compensators, ...
                      network.get_injections(attributes=["connected"])]
            self._in_service = {str(element_id).lstrip("_"): bool(connected)
                                for frame in frames for element_id, connected in frame.all(axis=1).items()}
        return self._in_service

    def remove_ineffective_up_and_down_actions(self):
        """
        Of each 'upAndDown' topology action pair (reserve actions) keep the action that changes the current status
        of its equipment: 'close' when it is out of service, 'open' when it is in service. Both are kept when their
        equipment is not found in the pypowsybl network or is partly in service.
        """
        if self.iidm_network is None or not self._up_and_down_ids:
            return
        in_service = self._equipment_in_service()

        def _ineffective(action: models.NetworkAction) -> bool:
            terminals = action.terminalsConnectionActions or []
            return bool(terminals) and all(in_service.get(t.networkElementId.lstrip("_")) is (t.actionType == "close")
                                           for t in terminals)

        removed = [a for a in self._crac.networkActions if a.id in self._up_and_down_ids and _ineffective(a)]
        if not removed:
            return
        removed_ids = {action.id for action in removed}
        self._crac.networkActions = [a for a in self._crac.networkActions if a.id not in removed_ids]
        for action in removed:
            logger.debug(f"Remedial action {action.name} ({action.id}) removed: its equipment is already "
                         f"{'in' if action.terminalsConnectionActions[0].actionType == 'close' else 'out of'} service")
        logger.info(f"Removed {len(removed)} 'upAndDown' topology actions not changing the status of their equipment, "
                    f"{len(self._up_and_down_ids) - len(removed)} of {len(self._up_and_down_ids)} kept")

    def attach_bay_switch_actions(self):
        """
        Close the open bay switches (rao.crac.bay_switches) together with each terminals 'close' action. Equipment
        taken out by an open breaker or disconnector keeps its terminals connected, a terminals 'close' alone does
        nothing then. 'open' actions are left as they are, opening by terminal works in every modelling style.
        Needs the pypowsybl network (only read), switches are looked up once per equipment.
        """
        if self.iidm_network is None:
            return
        if self._bay_switches is None:
            # Once per network, the CRAC is built once per contingency
            self._bay_switches = BaySwitches(self.iidm_network)

        close_actions = attached = no_path = not_found = ties = 0
        for network_action in self._crac.networkActions:
            closing = [t for t in network_action.terminalsConnectionActions or [] if t.actionType == "close"]
            if not closing:
                continue
            close_actions += 1
            switch_ids, missing, unknown, tie = [], False, False, False
            for terminal_action in closing:
                element_id = f"_{terminal_action.networkElementId}"
                if element_id not in self._bay_switches:
                    # e.g. not imported (bay without topological node) or a 3w transformer that was not replaced
                    unknown = True
                    logger.warning(f"{terminal_action.networkElementId} of remedial action {network_action.name} "
                                   f"({network_action.id}) is not a line, 2w transformer or boundary line of the "
                                   f"pypowsybl network, bay switches not looked up")
                    continue
                found, found_tie = self._bay_switches.find(element_id)
                if found is None:
                    missing = True
                    logger.warning(f"No path from {terminal_action.networkElementId} to other equipment of its voltage "
                                   f"level, no bay switches closed for it by remedial action {network_action.name} "
                                   f"({network_action.id})")
                    continue
                # Model ids are kept without the leading '_', the serializer adds it
                switch_ids += [i for i in map(self._normalize_grid_element_id, found) if i not in switch_ids]
                tie |= found_tie
            no_path += missing
            not_found += unknown
            if not switch_ids:
                continue
            network_action.switchActions = [models.SwitchAction(networkElementId=i, actionType="close")
                                            for i in switch_ids]
            attached += 1
            ties += tie
            logger.info(f"Remedial action {network_action.name} ({network_action.id}) closes bay switches: "
                        f"{', '.join(switch_ids)}"
                        f"{' (open switches tie, picked by switch id order)' if tie else ''}")

        if close_actions:
            logger.info(f"Bay switches: {attached} of {close_actions} network actions with a terminals 'close' got "
                        f"switch actions, {no_path} without a path to other equipment, {not_found} with equipment "
                        f"not found in the network, {ties} with a tie-break")

    @performance_counter(units='seconds')
    def apply_costs(self) -> dict[str, list[str]]:
        """
        Assign costs (rao.crac.costs) to all remedial actions of the CRAC: activationCost on
        network (topological) actions and injection range actions, variationCosts on range
        actions. Activation costs follow the remedial action type (cheapest first): upAndDown
        topology actions putting equipment in service, then taking it out of service, other network
        actions, topology actions leaving a substation weakly
        connected, countertrade, topology actions on boundary lines, redispatch. Without a cost config
        the built-in costs are used (only the MIN_COST objective uses costs).
        Runs after the contingencies and all remedial actions are built (weak substations are checked
        in the contingency states, opposite-direction actions included).
        Returns {action id: cost values taken from defaults}.
        """
        costs = self.costs or CostConfig()
        network_actions = self._crac.networkActions
        # Redispatch and countertrade injection range actions, when added to the CRAC
        injection_actions = self._crac.injectionRangeActions or []

        # Boundary lines come from the pypowsybl network, the remedial action lists do not mark them
        if self.iidm_network is None:
            logger.debug("No pypowsybl network, topology actions on boundary lines are not detected")
            boundary_line_ids = set()
        else:
            boundary_line_ids = find_boundary_lines(self.iidm_network)
        network_types = network_action_types(network_actions, boundary_line_ids, self._weak_substation_actions(),
                                             costs.activation_costs, up_and_down_ids=self._up_and_down_ids)
        boundary_actions = sorted(i for i, t in network_types.items() if t == "topologyBoundaryLine")
        if boundary_actions:
            logger.info(f"{len(boundary_actions)} topology actions on boundary lines: {', '.join(boundary_actions)}")

        defaulted = {}
        defaulted.update(costs.apply(network_actions, action_type="network action", types=network_types))
        defaulted.update(costs.apply(injection_actions, action_type="injection range action",
                                     types=injection_range_action_types(injection_actions)))
        logger.info(f"Remedial action costs assigned to {len(network_actions)} network actions and "
                    f"{len(injection_actions)} injection range actions")
        return defaulted

    def _weak_substation_actions(self) -> set[str]:
        """Topology actions leaving a substation on <= 1 line (rao.crac.substation_security), when enabled."""
        if self.weak_substation_min_kv is None:
            return set()
        if self.iidm_network is None:
            logger.warning("No pypowsybl network, topology actions leaving a substation weakly connected are not detected")
            return set()
        if self._substation_lines is None:
            # Once per network, the CRAC is built once per contingency
            self._substation_lines = SubstationLines.from_network(self.iidm_network, min_kv=self.weak_substation_min_kv)
        return set(weak_substation_actions(self._crac, self._substation_lines))

    @performance_counter(units='seconds')
    def build_crac(self, contingency_ids: list | None = None):
        """CRAC of the topology stage: network actions of the remedial action lists (see build_stage_cracs)."""

        # Initialize CRAC object
        self._crac = models.Crac()  # TODO can be replaced with separate function also need to include some general parameters

        # Apply workaround-specific flags to CRAC building process
        self.apply_workarounds()

        # Process contingencies, CNECs and remedial actions
        self.process_contingencies(specific_contingencies=contingency_ids)
        if self.workaround:
            logger.info("[WORKAROUND] Applying 3w transformer replacement workaround to contingencies")
            self.contingencies_3w_workaround()
        self.process_cnecs()
        self.process_voltage_cnecs_from_network()
        # Angle CNECs are opt-in. Keep process_angle_cnecs_from_data() dormant until
        # the ER-profile angle-monitoring workflow is enabled.

        if self.workaround:
            logger.info("[WORKAROUND] Applying 3w transformer replacement workaround to FlowCNECs")
            self.flowcnecs_3w_workaround()

        self.process_remedial_actions()
        if self.workaround:
            logger.info("[WORKAROUND] Applying 3w transformer replacement workaround to Remedial actions")
            self.remedial_actions_3w_workaround()

        # Reserve actions: keep the 'upAndDown' action changing the equipment status
        self.remove_ineffective_up_and_down_actions()

        # Equipment out by open bay switches: close them with its terminals 'close' actions
        self.attach_bay_switch_actions()

        # Assign remedial action costs, once all remedial actions are built
        self.apply_costs()

        # Update the CRAC flowCNEC limits from network
        self.update_limits_from_network()

        return self.crac

    def build_stage_cracs(self, stages: list[str], contingency_ids: list | None = None,
                          violated_element_ids: list[str] | None = None, instant: str = "curative") -> dict[str, dict]:
        """
        One CRAC per optimization stage (rao.stages), on the same contingencies and CNECs:
            - 'topology': the network actions (build_crac), without the boundary line actions when the 'unlimited'
              stage is run
            - 'countertrade', 'redispatch': only their injection range actions, scoped to the violated elements (ids
              ordered by loading), left out without actions
            - 'unlimited': all network actions, the redispatch actions and the countertrade actions sharing no unit
              with them, left out when it adds no remedial action to the topology stage
        """
        self.build_crac(contingency_ids=contingency_ids)
        base = self._crac
        boundary_actions = set()
        if "unlimited" in stages and self.iidm_network is not None:
            boundary_actions = boundary_line_actions(base.networkActions, find_boundary_lines(self.iidm_network))
            if boundary_actions:
                logger.info(f"Boundary line actions only in the unlimited stage: {', '.join(sorted(boundary_actions))}")
        network_actions = {"topology": [action for action in base.networkActions if action.id not in boundary_actions],
                           "unlimited": base.networkActions}

        cracs = {}
        for stage in stages:
            self._crac = base.model_copy(update={"networkActions": network_actions.get(stage, []),
                                                 "injectionRangeActions": None}, deep=True)
            if stage in ("redispatch", "unlimited"):
                self.process_redispatch_actions(instant=instant, violated_element_ids=violated_element_ids)
            if stage in ("countertrade", "unlimited"):
                self.process_countertrade_actions(instant=instant, violated_element_ids=violated_element_ids)
            if stage == "unlimited":
                self._crac.injectionRangeActions = _without_shared_units(self._crac.injectionRangeActions)
                if "topology" in stages and not boundary_actions and not self._crac.injectionRangeActions:
                    logger.warning("No remedial actions beyond the topology stage, unlimited stage left out")
                    continue
            elif stage != "topology" and not self._crac.injectionRangeActions:
                logger.warning(f"No {stage} actions for the violated elements, {stage} stage left out")
                continue
            self.apply_costs()
            cracs[stage] = self.crac
        self._crac = base

        return cracs


def _without_shared_units(actions: list[models.InjectionRangeAction] | None) -> list[models.InjectionRangeAction] | None:
    """
    Injection range actions without those sharing a unit with an earlier one: both would set the unit output and
    only one can apply. Redispatch is built before countertrade, so it is kept.
    """
    kept, units = [], set()
    for action in actions or []:
        if shared := units & set(action.networkElementIdsAndKeys):
            logger.info(f"Range action {action.id} left out, its units {sorted(shared)} are in another range action")
            continue
        kept.append(action)
        units |= set(action.networkElementIdsAndKeys)
    return kept or None


if __name__ == '__main__':
    # Test files
    contingencies = r"../test-data/TC1_contingencies.xml"
    assessed_elements = r"../test-data/TC1_assessed_elements.xml"
    remedial_actions = r"../test-data/TC1_remedial_actions.xml"

    # Load data into triplets
    data = pd.read_RDF([contingencies, assessed_elements, remedial_actions])

    # Create instance
    service = CracBuilder(data=data)
    crac = service.build_crac()
