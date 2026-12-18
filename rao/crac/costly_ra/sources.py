"""
Redispatching remedial-action rows read from the NC RemedialAction profile (RA list from
object storage), loaded into triplets the same way as for the topology action CRAC building.

NcRemedialActionRowSource converts the profile into a list of :class:`RedispatchRow` records,
mapped to range actions in :mod:`rao.crac.costly_ra.redispatch` and countertrade.
Ranges and availability are taken from the remedial action list only, never from the
network model.
"""
from dataclasses import dataclass
import pandas as pd
from loguru import logger

DIRECTION_UP = "up"
DIRECTION_DOWN = "down"
DIRECTION_NONE = "none"


class RowParseError(ValueError):
    """Raised when an input row cannot be converted to a RedispatchRow."""


@dataclass(frozen=True)
class RedispatchRow:
    """One remedial-action row of the RA list (one direction of one unit)."""
    kind: str
    ra_name: str
    available: bool
    area: str
    party: str
    alteration_type: str
    alteration_name: str
    property: str
    grid_element_id: str
    normal_value: float | None  # None: the remedial action list holds no range value
    direction: str
    value_kind: str


def _enum_value(value) -> str:
    """'https://cim4.eu/ns/nc#RelativeDirectionKind.up' or 'RelativeDirectionKind.up' -> 'up'"""
    return str(value).split("#")[-1].split(".")[-1] if _present(value) else ""


def _last_segment(value) -> str:
    """'https://energy.referencedata.eu/PropertyReference/RotatingMachine.p' -> 'RotatingMachine.p'"""
    return str(value).split("/")[-1] if _present(value) else ""


def _direction_from_name(name: str) -> str:
    """'RA_RD_ME_G1_UP' -> 'up', 'RA_RD_ME_G1_DOWN' -> 'down'"""
    upper = name.upper()
    if upper.endswith("_UP"):
        return DIRECTION_UP
    if upper.endswith("_DOWN"):
        return DIRECTION_DOWN
    return ""


def _present(value) -> bool:
    return value is not None and not (isinstance(value, float) and pd.isna(value)) and value is not pd.NA


def _text(value) -> str:
    return str(value).strip() if _present(value) else ""


class NcRemedialActionRowSource:
    """
    Reads redispatching rows from the NC RemedialAction profile loaded into triplets
    (pd.read_RDF), as retrieved for the regular CRAC building.

    One row is produced per RotatingMachineAction and StaticPropertyRange:
        GridStateAlterationRemedialAction  -> ra_name, kind, party, available (normalAvailable)
        RotatingMachineAction              -> alteration_name, grid_element_id (RotatingMachine),
                                              available (normalEnabled)
        StaticPropertyRange                -> property, normal_value, direction, value_kind
    An alteration without StaticPropertyRange (or without normalValue) gives a row with
    normal_value None; its direction is then taken from the _UP/_DOWN suffix of the RA name.
    """

    def __init__(self, data: pd.DataFrame):
        self.data = data

    def _table(self, object_type: str) -> pd.DataFrame:
        try:
            table = self.data.type_tableview(object_type, string_to_number=False)
        except Exception:
            table = None
        if table is None or table.empty:
            return pd.DataFrame()
        return table

    def read(self) -> list[RedispatchRow]:
        remedial_actions = self._table("GridStateAlterationRemedialAction")
        alterations = self._table("RotatingMachineAction")
        ranges = self._table("StaticPropertyRange")
        if alterations.empty:
            logger.info("No RotatingMachineAction found in remedial action data")
            return []

        ranges_by_alteration = {}
        if "RangeConstraint.GridStateAlteration" in ranges.columns:
            for record in ranges.to_dict("records"):
                ranges_by_alteration.setdefault(record["RangeConstraint.GridStateAlteration"], []).append(record)
        remedial_actions = remedial_actions.to_dict("index")

        rows = []
        for alteration_id, alteration in alterations.to_dict("index").items():
            name = _text(alteration.get("IdentifiedObject.name")) or alteration_id
            remedial_action = remedial_actions.get(alteration.get("GridStateAlteration.GridStateAlterationRemedialAction"))
            if remedial_action is None:
                logger.warning(f"RotatingMachineAction {name} has no GridStateAlterationRemedialAction, ignored")
                continue
            if not _text(alteration.get("RotatingMachineAction.RotatingMachine")):
                logger.warning(f"RotatingMachineAction {name} has no RotatingMachine, ignored")
                continue
            ra_name = _text(remedial_action.get("IdentifiedObject.name"))
            # Without a StaticPropertyRange the action still counts for its direction (from the
            # RA name suffix) with no range value, the mapping decides how to handle that
            alteration_ranges = ranges_by_alteration.get(alteration_id) or [{}]

            # Missing flags are treated as true, as in the profile defaults
            available = (_text(remedial_action.get("RemedialAction.normalAvailable")).lower() != "false"
                         and _text(alteration.get("GridStateAlteration.normalEnabled")).lower() != "false")

            for property_range in alteration_ranges:
                normal_value = property_range.get("RangeConstraint.normalValue")
                if not _text(normal_value):
                    normal_value = None
                else:
                    try:
                        normal_value = float(normal_value)
                    except (TypeError, ValueError):
                        raise RowParseError(f"RotatingMachineAction {name}: invalid StaticPropertyRange normalValue "
                                            f"'{normal_value}'") from None
                direction = (_enum_value(property_range.get("RangeConstraint.direction")).lower()
                             or _direction_from_name(ra_name))
                rows.append(RedispatchRow(
                    kind=_enum_value(remedial_action.get("RemedialAction.kind")),
                    ra_name=ra_name,
                    available=available,
                    area=_last_segment(remedial_action.get("RemedialAction.AppointedToRegion")),
                    party=_text(remedial_action.get("RemedialAction.RemedialActionSystemOperator")),
                    alteration_type="RotatingMachineAction",
                    alteration_name=name,
                    property=_last_segment(property_range.get("StaticPropertyRange.PropertyReference")
                                                 or alteration.get("GridStateAlteration.PropertyReference")),
                    grid_element_id=_text(alteration.get("RotatingMachineAction.RotatingMachine")),
                    normal_value=normal_value,
                    direction=direction,
                    value_kind=_enum_value(property_range.get("RangeConstraint.valueKind")).lower(),
                ))

        logger.info(f"Read {len(rows)} RotatingMachineAction range rows from remedial action data")
        return rows
