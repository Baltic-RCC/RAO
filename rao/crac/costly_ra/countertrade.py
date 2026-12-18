"""
Countertrading: per country injection range actions, balanced against each other by the
OpenRAO injection balance (a decrease in one country is matched by an increase elsewhere).

OpenRAO sets every element of an injection range action to set-point x key, and rejects the
CRAC when the current injections are not distributed according to the keys ("Cannot evaluate
reference setpoint of InjectionRangeAction, as the injections are not distributed according to
their key"). One action can therefore not move two countries in opposite directions, so:
    - one action CT_<country> per country: the RA list units (RotatingMachineAction rows, Pmin,
      Pmax and availability as for redispatch) with key = share of the pool output, so the
      set-point is the pool output in MW
    - pooled units: both directions available, output above MIN_UNIT_P and strictly within
      (Pmin, Pmax); units at 0 MW cannot get a key
    - the range keeps every unit within its own [Pmin, Pmax], so the unit closest to a limit
      bounds the whole pool (logged as limiting unit)
    - one action CT_HVDC_<link> per HVDC boundary injection (boundary_injection_lookup, needs
      'iidm.import.cgmes.convert-boundary'), key 1.0, range from the generator limits, a link
      without meaningful limits is left out
Unlike redispatch, the current outputs are read from the network the RAO runs on, the keys must
match it. A unit can only be in one range action per CRAC, so countertrade and redispatch are
not built into the same CRAC.
"""
import re
from collections import Counter
from collections.abc import Iterable
import numpy as np
import pandas as pd
from loguru import logger
from rao.crac import models
from rao.crac.costly_ra.boundary_injection_lookup import BOUNDARY_VOLTAGE_LEVEL_NAME
from rao.crac.costly_ra.crac import DEFAULT_INSTANT, usage_rules
from rao.crac.costly_ra.redispatch import RedispatchBuildResult, RedispatchUnit, SkippedUnit, read_units
from rao.crac.costly_ra.sources import RedispatchRow
from rao.crac.costs import COUNTERTRADE_PREFIX

MIN_UNIT_P = 5.0  # MW, units at or below are not pooled
MAX_HVDC_MW = 2000.0  # boundary generator limits beyond this are not meaningful, the link is left out


def network_generators(network) -> pd.DataFrame:
    """Generators of the pypowsybl network with target_p and country."""
    generators = network.get_generators(attributes=["target_p", "voltage_level_id"])
    substations = network.get_voltage_levels(attributes=["substation_id"])["substation_id"]
    countries = network.get_substations(attributes=["country"])["country"]
    return generators.assign(country=generators["voltage_level_id"].map(substations).map(countries))


def element_countries(network) -> dict[str, set[str]]:
    """Countries at the ends of every branch and boundary (dangling) line, keyed by id without '_' and '-LegN'."""
    substations = network.get_voltage_levels(attributes=["substation_id"])["substation_id"]
    countries = substations.map(network.get_substations(attributes=["country"])["country"])
    result = {}
    ends = [network.get_branches(attributes=["voltage_level1_id", "voltage_level2_id"]),
            network.get_boundary_lines(attributes=["voltage_level_id"])]
    for frame in ends:
        for element_id, voltage_levels in frame.iterrows():
            key = re.sub(r"-Leg\d+$", "", str(element_id)).lstrip("_")
            result.setdefault(key, set()).update(c for c in countries.reindex(voltage_levels.values).dropna() if c)
    return result


def neighbour_countries(network) -> dict[str, set[str]]:
    """
    Countries connected by a cross-border element of the network:
        - branches with ends in two countries, tie lines included (paired boundary lines)
        - with 'iidm.import.cgmes.convert-boundary' there are no boundary or tie lines: the lines of the two
          countries end in the same boundary voltage level (BOUNDARY_VOLTAGE_LEVEL_NAME, substation without country)
    Unpaired boundary lines (HVDC and links leaving the model) have no country on the other side.
    """
    borders = [countries for countries in element_countries(network).values() if len(countries) > 1]

    voltage_levels = network.get_voltage_levels(attributes=["name", "substation_id"])
    countries = voltage_levels["substation_id"].map(network.get_substations(attributes=["country"])["country"])
    boundary_voltage_levels = voltage_levels.index[voltage_levels["name"] == BOUNDARY_VOLTAGE_LEVEL_NAME]
    lines = network.get_lines(attributes=["voltage_level1_id", "voltage_level2_id"])
    ends = pd.concat([pd.DataFrame({"boundary": lines[side], "country": lines[other].map(countries)})
                      for side, other in (("voltage_level1_id", "voltage_level2_id"),
                                          ("voltage_level2_id", "voltage_level1_id"))])
    ends = ends[ends["boundary"].isin(boundary_voltage_levels) & ends["country"].fillna("").ne("")]
    borders += [border for border in ends.groupby("boundary")["country"].agg(set) if len(border) > 1]

    neighbours: dict[str, set[str]] = {}
    for border in borders:
        for country in border:
            neighbours.setdefault(country, set()).update(border - {country})
    return neighbours


def scope_countries(violation_countries: Iterable[str], allowed: Iterable[str],
                    neighbours: dict[str, set[str]]) -> set[str]:
    """Countries of the violation and their neighbours (see neighbour_countries), within the allowed countries."""
    return {c for country in violation_countries for c in (country, *neighbours.get(country, ()))} & set(allowed)


def build_countertrade_actions(rows: Iterable[RedispatchRow],
                               generators: pd.DataFrame,
                               countries: Iterable[str],
                               boundary_generators: pd.DataFrame | None = None,
                               instant: str = DEFAULT_INSTANT,
                               contingency_ids: list[str] | None = None) -> RedispatchBuildResult:
    """
    Map the RA list units and the HVDC boundary injections of the given countries to countertrade actions.

    Args:
        rows: typed rows from NcRemedialActionRowSource (the redispatch RotatingMachineAction rows)
        generators: network_generators() of the network the RAO runs on
        countries: countries to build actions for (see scope_countries)
        boundary_generators: boundary_injection_lookup.find_boundary_generators() output
    """
    countries = set(countries)
    result = RedispatchBuildResult()
    generator_ids = {generator_id.lstrip("_"): generator_id for generator_id in generators.index}

    pools: dict[str, list[tuple[RedispatchUnit, str, float]]] = {}
    for unit in read_units(rows, instant, result):
        generator_id = generator_ids.get(unit.element_id.lstrip("_"))
        if generator_id is None:
            _skip(result, unit.unit_id, unit.element_id, "generator not found in the network model")
            continue
        country = generators.at[generator_id, "country"]
        if country not in countries:
            continue
        p0 = float(generators.at[generator_id, "target_p"])
        if not (unit.up_available and unit.down_available):
            _skip(result, unit.unit_id, unit.element_id, "countertrade needs both directions available")
        elif p0 <= MIN_UNIT_P:
            _skip(result, unit.unit_id, unit.element_id, f"output {p0:g} MW is not above {MIN_UNIT_P:g} MW")
        elif not unit.p_min < p0 < unit.p_max:
            _skip(result, unit.unit_id, unit.element_id, f"output {p0:g} MW is not within ({unit.p_min:g}, {unit.p_max:g})")
        else:
            pools.setdefault(country, []).append((unit, generator_id, p0))

    for country in sorted(pools):
        result.actions.append(_country_action(country, pools[country], instant, contingency_ids))

    operators = {action.id.removeprefix(COUNTERTRADE_PREFIX): action.operator for action in result.actions}
    if boundary_generators is not None:
        for generator_id, link in boundary_generators.sort_index().iterrows():
            if link.get("country") in countries:
                action = _hvdc_action(generator_id, link, operators, instant, contingency_ids, result)
                if action is not None:
                    result.actions.append(action)

    logger.info(f"Built {len(result.actions)} countertrade actions for {sorted(countries)}")
    return result


def _skip(result: RedispatchBuildResult, unit_id: str, element_id: str, reason: str) -> None:
    # Idle units are normal for countertrade, details at debug level and in the summary
    logger.debug(f"Countertrade unit {unit_id} ({element_id}) not pooled: {reason}")
    result.skipped.append(SkippedUnit(unit_id=unit_id, grid_element_id=element_id, reason=reason))


def _country_action(country: str, pool: list[tuple[RedispatchUnit, str, float]], instant: str,
                    contingency_ids: list[str] | None) -> models.InjectionRangeAction:
    """Set-point = pool output; unit i follows set-point x P0_i / sum(P0), within its [Pmin, Pmax]."""
    total = sum(p0 for _, _, p0 in pool)
    down_ratio, down_unit = max((unit.p_min / p0, unit.unit_id) for unit, _, p0 in pool)
    up_ratio, up_unit = min((unit.p_max / p0, unit.unit_id) for unit, _, p0 in pool)
    action_id = f"{COUNTERTRADE_PREFIX}{country}"
    logger.info(f"{action_id}: {len(pool)} units, {total:g} MW, down {total * (1 - down_ratio):g} MW "
                f"(limited by {down_unit}), up {total * (up_ratio - 1):g} MW (limited by {up_unit})")
    return models.InjectionRangeAction(
        id=action_id,
        name=action_id,
        operator=Counter(unit.party for unit, _, _ in pool).most_common(1)[0][0],
        networkElementIdsAndKeys={generator_id: p0 / total for _, generator_id, p0 in pool},
        ranges=[models.InjectionRange(rangeType="absolute", min=total * down_ratio, max=total * up_ratio)],
        **usage_rules(instant, contingency_ids),
    )


def _meaningful_limits(link: pd.Series) -> bool:
    limits = (link.get("min_p"), link.get("max_p"))
    return (all(value is not None and np.isfinite(value) and abs(value) <= MAX_HVDC_MW for value in limits)
            and limits[0] < limits[1])


def _hvdc_action(generator_id: str, link: pd.Series, operators: dict[str, str], instant: str,
                 contingency_ids: list[str] | None, result: RedispatchBuildResult) -> models.InjectionRangeAction | None:
    """Boundary injection set-point in MW (positive = import into the country), key 1.0, range = generator limits."""
    name = next((str(value) for value in (link.get("line_name"), link.get("line_id")) if pd.notna(value) and str(value)),
                generator_id)
    action_id = f"{COUNTERTRADE_PREFIX}HVDC_{re.sub(r'[^0-9A-Za-z]+', '_', name).strip('_')}"
    p0 = float(link["target_p"])
    if not _meaningful_limits(link):
        logger.warning(f"{action_id}: no meaningful generator limits ({link.get('min_p')}, {link.get('max_p')}) "
                       f"for '{name}', link left out")
        result.skipped.append(SkippedUnit(action_id, generator_id, "no HVDC range"))
        return None
    p_min, p_max = float(link["min_p"]), float(link["max_p"])
    if not p_min <= p0 <= p_max:
        logger.warning(f"{action_id}: current injection {p0:g} MW outside the generator limits "
                       f"[{p_min:g}, {p_max:g}], link left out")
        result.skipped.append(SkippedUnit(action_id, generator_id, "injection outside the generator limits"))
        return None
    logger.info(f"{action_id}: {generator_id} at {p0:g} MW, range [{p_min:g}, {p_max:g}] from generator limits")
    return models.InjectionRangeAction(
        id=action_id,
        name=name,
        operator=operators.get(link["country"], link["country"]),
        networkElementIdsAndKeys={generator_id: 1.0},
        ranges=[models.InjectionRange(rangeType="absolute", min=p_min, max=p_max)],
        **usage_rules(instant, contingency_ids),
    )
