# RAO testing implementation process flowchart

```mermaid
flowchart TD
    TSOs["TSOs"] --> Rabbit1(("Rabbit (from TSOs)"))
    Rabbit1 --> ELKMinio["ELK/Minio"]
    ELKMinio --> CGMBA["CGM_BA"] & COAE["Input data (CO/AE/RA lists in CSA)"]
    COAE --> Conv["Input data conversion (NC profile → internal JSON format)"]
    SAR["SAR (security assessment result) profile"] --> Conv
    Conv -- CRAC, GLSK, CNEC input --> RAO["RAO (Deployed in Kubernetes, runs in parallel with CSA)"]
    RAOParams["RAO Parameters (separate config)"] --> RAO
    RAO --> JSON2NC["Output data conversion (Internal JSON → NC profiles)"]
    RAO -- RAO process logs --> ELK["ELK"]
    JSON2NC -- RAO Output (SAR) --> ELK
    CGMBA --> RAO
    ELK --> ResultsDash["RAO results dashboard"] & LogsDash["RAO logs dashboard"]
    Operator(["Operator"]) -. Assess and validate optimized results,<br>perform RA proposal and coordination .-> ResultsDash
    Operator -. Monitor status, observe errors in logs,<br>report on failure .-> RAO & LogsDash
    CSA["CSA (D-1/ID)"] --> RabbitCSA(("Rabbit"))
    RabbitCSA -- Output (SAR) --> BMS["BMS"] & SAR
    ELKMinio@{ shape: cyl}
    CGMBA@{ shape: lean-r}
    COAE@{ shape: lean-r}
    SAR@{ shape: lean-r}
    ELK@{ shape: cyl}
    BMS@{ shape: cyl}
     ELKMinio:::db
     ELK:::db
     BMS:::db
    classDef db fill:#f9f,stroke:#333,stroke-width:1px
    style ELKMinio fill:transparent,stroke:#000000
    style ELK fill:#FFFFFF
    style Operator color:#000000
    style BMS fill:#FFFFFF
```

# Remedial action costs

The virtual operator writes costs on every remedial action of the CRAC (`CracBuilder.apply_costs()`,
`rao/crac/costs.py`), and the optimizer runs with the `RAO_OBJECTIVE` objective function (MIN_COST by
default, `OBJECTIVE_OVERRIDES` in `rao/parameters/profiles.py`). Only MIN_COST uses the costs.

Activation costs follow the remedial action type, cheapest first (`ACTIVATION_COST_BY_TYPE`):

| type | detection | built-in activationCost |
|---|---|---|
| `enableTopologyUpAndDown` | reserve action: action of a network action pair `<id>` + `<id>-opposite-direction` (`upAndDown` range) closing its equipment | 1 |
| `disableTopologyUpAndDown` | reserve action opening its equipment | 5 |
| `networkAction` | other network actions | 10 |
| `topologyWeakSubstation` | opens lines so that a substation ends on <= 1 line >= `CRAC_WEAK_SUBSTATION_MIN_KV` (`rao/crac/substation_security.py`) | 50 |
| `countertrade` | injection range action with id prefix `CT_` | 100 |
| `topologyBoundaryLine` | opens or closes a boundary line, tie line or convert-boundary line (`find_boundary_lines`) | 500 |
| `redispatch` | other injection range actions | 1000 |

When an action is both `topologyWeakSubstation` and `topologyBoundaryLine`, the more expensive type wins.
Of each reserve action pair only the action changing the current status of its equipment is kept
(`CracBuilder.remove_ineffective_up_and_down_actions()`): `close` when it is out of service, `open` when it is in
service. The status comes from the pypowsybl network: equipment behind an open breaker or disconnector, or
disconnected at one end, is out of service.

# Optimization stages: topology, countertrade, redispatch, unlimited

MIN_COST optimizes range actions before network actions, so countertrade and redispatch are not mixed with the
topology actions in one CRAC. Each contingency is optimized in stages (`RAO_STAGES`, default `["topology"]`):
the virtual operator builds one CRAC per stage (`CracBuilder.build_stage_cracs()`) and publishes one task with all
of them, the optimizer runs the stages in order and stops at the first one that leaves no overload (`rao/stages.py`):
- `topology`: the network actions of the RA list, without the actions opening or closing a boundary line
  (`find_boundary_lines`) when the `unlimited` stage is run.
- `countertrade`: only one action `CT_<country>` per country with the RA list units (keys = share of their current
  output) and one `CT_HVDC_<link>` per HVDC boundary injection, for the countries of the most loaded violation and
  their neighbours (`rao/crac/costly_ra/countertrade.py`). The neighbours come from the network: cross-border
  branches and tie lines, or the lines of two countries meeting in a boundary voltage level when the boundary is
  converted (no tie lines then). The network is then imported with
  `iidm.import.cgmes.convert-boundary`, the HVDC ranges come from the boundary generator limits (a link without
  meaningful limits is left out).
- `redispatch`: only one action per unit, Pmin/Pmax from the DOWN/UP ranges of the RA list, the units of the TSO with
  the most loaded violation (`rao/crac/costly_ra/redispatch.py`).
- `unlimited`, the last resort: all network actions (boundary lines included), the redispatch actions and the
  countertrade actions sharing no unit with them (`CT_HVDC_<link>`, the neighbours' `CT_<country>`). A unit can only
  be in one range action: the violation country's `CT_<country>` is left out when its units are in redispatch. The
  stage is left out when it adds no remedial action to the topology stage.

Countertrade and redispatch are injection range actions built from the RotatingMachineAction remedial actions of the
RA list (`rao/crac/costly_ra`), a stage without actions for the violation is left out. A stage leaves an overload when
a flow CNEC has a negative margin after optimization, or the computation failed.

Every stage run is sent to Elastic, its documents tagged with `stage.number`, `stage.name`, `stage.solved`,
`stage.overload` (sum of the negative margins in A, MW in DC) and `stage.final`. The final stage is the one with the least
overload left (the earlier stage on a tie): filter `stage.final: true` for one result per contingency, it is the one
SAR generation reports. The optimizer writes the activated range actions with their set-points to the results
(`rangeActionId`, `activatedStates.setpoint`), SAR generation reports network actions only. `rao/costly_ra.py` runs
a MIN_COST RAO and reads or applies the redispatch set-points outside the workers.

Settings (`rao/settings.py`, see `config/.example.env`):
- `CRAC_COSTS_PATH`: JSON cost config (YAML only with PyYAML installed), format in `rao/crac/costs.py`. It
  overrides the type costs (`activationCosts`) and sets costs per remedial action id or name
  (`remedialActions`). Unset, the built-in type costs and variation costs (1 EUR/MW) are written.
- `CRAC_WEAK_SUBSTATION_CHECK`, `CRAC_WEAK_SUBSTATION_MIN_KV`: weakly connected substation check, 330 kV.
- `RAO_STAGES`: see above, e.g. `RAO_STAGES=["topology", "countertrade", "redispatch", "unlimited"]`.
- `RAO_OBJECTIVE`: `MIN_COST` or `MAX_MIN_MARGIN`.

Tests: `uv run pytest tests/test_crac_costs.py tests/test_substation_security.py tests/test_costly_ra_*.py tests/test_handler_results.py tests/test_stages.py`.




# Remedial action costs

The virtual operator writes costs on every remedial action of the CRAC (`CracBuilder.apply_costs()`,
`rao/crac/costs.py`), and the optimizer runs with the `RAO_OBJECTIVE` objective function (MIN_COST by
default, `OBJECTIVE_OVERRIDES` in `rao/parameters/profiles.py`). Only MIN_COST uses the costs.

Activation costs follow the remedial action type, cheapest first (`ACTIVATION_COST_BY_TYPE`):

| type | detection | built-in activationCost |
|---|---|---|
| `enableTopologyUpAndDown` | reserve action: action of a network action pair `<id>` + `<id>-opposite-direction` (`upAndDown` range) closing its equipment | 1 |
| `disableTopologyUpAndDown` | reserve action opening its equipment | 5 |
| `networkAction` | other network actions | 10 |
| `topologyWeakSubstation` | opens lines so that a substation ends on <= 1 line >= `CRAC_WEAK_SUBSTATION_MIN_KV` (`rao/crac/substation_security.py`) | 50 |
| `countertrade` | injection range action with id prefix `CT_` | 100 |
| `topologyBoundaryLine` | opens or closes a boundary line, tie line or convert-boundary line (`find_boundary_lines`) | 500 |
| `redispatch` | other injection range actions | 1000 |

When an action is both `topologyWeakSubstation` and `topologyBoundaryLine`, the more expensive type wins.
Of each reserve action pair only the action changing the current status of its equipment is kept
(`CracBuilder.remove_ineffective_up_and_down_actions()`): `close` when it is out of service, `open` when it is in
service. The status comes from the pypowsybl network: equipment behind an open breaker or disconnector, or
disconnected at one end, is out of service.
Redispatch and countertrade injection range actions are not built yet, their types are ready for them.

Settings (`rao/settings.py`, see `config/.example.env`):
- `CRAC_COSTS_PATH`: JSON cost config (YAML only with PyYAML installed), format in `rao/crac/costs.py`. It
  overrides the type costs (`activationCosts`) and sets costs per remedial action id or name
  (`remedialActions`). Unset, the built-in type costs and variation costs (1 EUR/MW) are written.
- `CRAC_WEAK_SUBSTATION_CHECK`, `CRAC_WEAK_SUBSTATION_MIN_KV`: weakly connected substation check, 330 kV.
- `RAO_OBJECTIVE`: `MIN_COST` or `MAX_MIN_MARGIN`.

Tests: `uv run pytest tests/test_crac_costs.py tests/test_substation_security.py`.

# Manual remedial action validation

Checks whether one proposed curative remedial action, or a few, fix the violation of one contingency of a past CSA
run. A parametrized job runs `scripts/manual_rao.py`, which runs the virtual operator (`HandlerVirtualOperator`) itself:
it downloads the archived SAR of the run, keeps the results of the contingency, prepares the network as usual and
publishes one optimization task to the optimizer workers (`rao.violations-optimization`). The task has the topology
stage only, with only the selected network actions (TopologyAction, ShuntCompensatorModification), as curative actions
whatever their kind or `normalAvailable` (`SelectedActionsCracBuilder` in the script, set as the operator's
`crac_builder`). Its `rao-parameters` header lets the search tree combine all of them and skip none for being far from
the most limiting element. RAO is not forced to apply them: when it applies none, they do not help. Under the MIN_COST
objective their cost (`CRAC_COSTS_PATH`) counts too. The results carry the `run-id` of the CSA run, `trigger=MANUAL`
and `source-module=rao-manual-validation`. SAR generation (`rao/sar.py`) leaves out the results of the source modules in
`SAR_EXCLUDED_SOURCE_MODULES` (default `["rao-manual-validation"]`).

Job parameters: `SAR_REFERENCE` (archived SAR as exported by CSA, `CSA/{ID|1D}/yyyymmdd/SAR_...xml`,
read from bucket `opde-confidential-analyses`, `SAR_BUCKET` in the script), `CONTENT_REFERENCE` (CGM), `SCENARIO_TIME`
(ISO, UTC), `TIME_HORIZON` (choice `ID`, `1D`), `RUN_ID`, `CONTINGENCY_ID`
(contingency mRID), `RA_MRIDS` (comma separated GridStateAlterationRemedialAction mRIDs) and optional
`LOADFLOW_SETTINGS`. The user (`username` header) is `--username`, e.g. the user who started the job, else the system
user running the script.

The script needs the RAO dependencies and settings (`config/.example.env`): MinIO, RabbitMQ and Elastic (network model,
input data and loadflow settings), and the memory of an operator to load the network model. Run it in the RAO image,
with the `scripts` folder of the repository mounted:

```sh
docker run --rm --env-file rao.env -v "$PWD/scripts:/app/scripts:ro" balticrcc/rao:<tag> scripts/manual_rao.py \
  --sar-reference "$SAR_REFERENCE" --content-reference "$CONTENT_REFERENCE" --scenario-time "$SCENARIO_TIME" \
  --time-horizon "$TIME_HORIZON" --run-id "$RUN_ID" --contingency-id "$CONTINGENCY_ID" --ra-mrids "$RA_MRIDS" \
  --loadflow-settings "$LOADFLOW_SETTINGS"
```

The job log shows the operator log. The script prints the message id and the Kibana filter of the results,
`rmq.message-id : "<id>"` in `rao-results*` (every manual run: `rmq.source-module : "rao-manual-validation"`). A
selected action that RAO applied shows as `networkActionId` on the curative CNECs, `stage.solved` tells whether an
overload is left.
The script fails, nothing optimized, when the SAR is not found, has no results of the contingency, the contingency has
no violation that RAO optimizes (`isViolation`, `VIOLATION_THRESHOLD_PERCENT`, current only) or an mRID is not in the
CRAC: unknown or not in the remedial action lists of the scenario time, costly or unsupported alteration type,
equipment not in the network model, or all its actions dropped.
