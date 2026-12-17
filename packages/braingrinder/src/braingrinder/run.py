"""
Running a grinder locally, without records: one task after the other.

brainspresso adds what a dataset needs (records, signatures, plans,
schedulers, locks); this is what a task is, and enough to run a grinder
on a dataset or on a few files.

For each unit: select its inputs and derive its outputs (blocked if they
do not fit), skip it if every output exists (unless `redo`), then run
it in a kitchen: stock, process (prep and cook), pickup, serve, clean.
"""

from __future__ import annotations

import copy
import dataclasses
import os
import traceback
from collections.abc import Sequence
from pathlib import Path, PurePosixPath
from typing import Any

from brainfilter import BidsFilter, BidsPath

from braingrinder.kitchen import Kitchen, write_json
from braingrinder.stage import Blocked, Grinder, Stage, _slots
from braingrinder.tools import BREW, Installation, install
from braingrinder.units import Unit, find_units

__all__ = ["Report", "TaskResult", "grind", "run_task"]

#: BIDS version written in the description of a derivative dataset
BIDS_VERSION = "1.10.0"


@dataclasses.dataclass
class TaskResult:
    """
    What happened to one unit.

    Attributes
    ----------
    unit : str
        Its label
    status : {"done", "present", "blocked", "failed"}
        Run; skipped because its outputs exist; not run because its
        inputs do not fit; failed
    reason : str | None
        Why it is blocked or failed
    outputs : list[str]
        The files it served (or found present)
    kitchen : str | None
        Its kitchen, when kept after a failure
    """

    unit: str
    status: str
    reason: str | None = None
    outputs: list[str] = dataclasses.field(default_factory=list)
    kitchen: str | None = None


@dataclasses.dataclass
class Report:
    """What a run did, unit by unit."""

    grinder: str
    results: list[TaskResult] = dataclasses.field(default_factory=list)

    def count(self, status: str) -> int:
        """Return how many units have a status."""
        return sum(r.status == status for r in self.results)

    @property
    def ok(self) -> bool:
        """Tell whether no unit failed."""
        return self.count("failed") == 0

    def __str__(self) -> str:
        """Summarise the run, and list what did not run."""
        counts = ", ".join(
            f"{self.count(s)} {s}"
            for s in ("done", "present", "blocked", "failed")
            if self.count(s)
        )
        lines = [f"{self.grinder}: {counts or 'nothing to do'}"]
        lines += [
            f"  {r.status} {r.unit}: {r.reason}"
            for r in self.results
            if r.status in ("blocked", "failed")
        ]
        return "\n".join(lines)


def grind(
    grinder: Grinder,
    dataset: str | os.PathLike | Any,
    *,  # noqa: ANN401
    derivative: str | os.PathLike | None = None,
    sub: str | Sequence[str] | None = None,
    ses: str | Sequence[str] | None = None,
    stage: str = "shared",
    scratch: str | os.PathLike | None = None,
    keep_failed: bool = False,
    redo: bool = False,
    brew: Sequence[str] = BREW,
    runtime: str | None = None,
    installation: Installation | None = None,
) -> Report:
    """
    Run a grinder on a dataset, one unit after the other.

    Parameters
    ----------
    grinder : Grinder
        The grinder, with its options
    dataset : path
        The raw BIDS dataset
    derivative : path | None
        Its derivative dataset (default:
        `<dataset>/derivatives/<grinder.folder()>`)
    sub, ses : str | sequence of str | None
        Subjects and sessions to run (labels, without `sub-`)
    stage : {"shared", "local"}
        Link the inputs into the kitchen, or copy them
    scratch : path | None
        Where kitchens are made (default: the temporary folder)
    keep_failed : bool
        Keep the kitchen of a unit that failed
    redo : bool
        Run units whose outputs all exist
    brew, runtime, installation
        How the tool runs (see `braingrinder.tools.install`)

    Returns
    -------
    Report
        What happened to each unit
    """
    if not grinder.name or not grinder.version:
        raise TypeError(f"{type(grinder).__name__} has no name or version")
    if stage not in ("shared", "local"):
        raise ValueError(f"--stage is shared or local, not {stage!r}")
    raw = dataset if isinstance(dataset, BidsPath) else BidsPath(dataset)
    out = BidsPath(derivative) if derivative is not None else \
        raw / "derivatives" / grinder.folder()
    selection = {k: [v] if isinstance(v, str) else list(v)
                 for k, v in (("sub", sub), ("ses", ses)) if v is not None}
    path = raw.with_filter(BidsFilter(**selection)) if selection else raw
    scoped = path if grinder.scope is None else \
        path.with_filter(grinder.scope)
    # the scope decides which units there are, not what they hold
    units = [
        dataclasses.replace(unit, raw=path.with_filter(unit.filter))
        for unit in find_units(scoped, grinder.level, dataset=str(raw))
    ]
    found = None
    if grinder.tool is not None:
        found = install(
            grinder.tool, brew, runtime=runtime, given=installation
        )
    _describe(grinder, raw, out)
    report = Report(grinder.name)
    for unit in units:
        report.results.append(
            _one(
                grinder,
                unit,
                raw,
                out,
                found,
                local=stage == "local",
                scratch=scratch,
                keep_failed=keep_failed,
                redo=redo,
            )
        )
    return report


def _one(
    grinder: Grinder,
    unit: Unit,
    raw: Any,
    out: Any,  # noqa: ANN401
    installation: Installation | None,
    **options: Any,  # noqa: ANN401
) -> TaskResult:
    """Plan and run one unit."""
    try:
        inputs = grinder.inputs(unit)
        outputs = grinder.outputs(out, inputs, unit)
        _check_under(outputs, out)
    except Blocked as e:
        return TaskResult(unit.label, "blocked", str(e))
    wanted = [v for v in _values(outputs) if v is not None]
    if (
        not options.pop("redo")
        and wanted
        and all(Path(os.fspath(v)).exists() for v in wanted)
    ):
        return TaskResult(
            unit.label, "present", outputs=[os.fspath(v) for v in wanted]
        )
    return run_task(
        grinder,
        unit,
        inputs,
        outputs,
        raw=raw,
        derivative=out,
        installation=installation,
        **options,
    )


def run_task(
    stage: Stage,
    unit: Unit,
    inputs: Any,
    outputs: Any,
    *,  # noqa: ANN401
    raw: Any,
    derivative: Any,  # noqa: ANN401
    installation: Installation | None,
    local: bool = False,
    scratch: str | os.PathLike | None = None,
    keep_failed: bool = False,
) -> TaskResult:
    """
    Run one task in a kitchen: stock, process, pickup, serve, clean.

    Returns
    -------
    TaskResult
        "done", or "failed" with the error (the kitchen kept if
        `keep_failed`)
    """
    kitchen = Kitchen.open(scratch, local=local)
    try:
        tool = stage.tool
        k_inputs = _stock_inputs(kitchen, stage, inputs, raw, tool)
        k_outputs = _place_outputs(kitchen, stage, outputs, derivative, tool)
        _write_task(kitchen, stage, unit, inputs, outputs, installation)
        cook = copy.copy(stage)
        if tool is not None and installation is not None:
            cook.tool = tool.bind(kitchen, installation)
            kitchen.environment = installation.environment
        cook.process(kitchen, k_inputs, k_outputs)
        made = cook.pickup(k_inputs, k_outputs)
        served = _serve(kitchen, stage, made, inputs, outputs, raw, derivative)
    except Exception as e:  # noqa: BLE001 (a failed task is reported)
        (kitchen.logs / "error.txt").write_text(traceback.format_exc())
        kept = None
        if keep_failed:
            kept = os.fspath(kitchen.root)
        else:
            kitchen.clean()
        return TaskResult(
            unit.label, "failed", f"{type(e).__name__}: {e}", kitchen=kept
        )
    kitchen.clean()
    return TaskResult(unit.label, "done", outputs=served)


# --- stock ------------------------------------------------------------


def _relative(path: Any, root: Any) -> PurePosixPath:  # noqa: ANN401
    """Return the path of a file in its dataset."""
    return PurePosixPath(
        Path(os.fspath(path)).relative_to(Path(os.fspath(root))).as_posix()
    )


def _stock_inputs(
    kitchen: Kitchen,
    stage: Stage,
    inputs: Any,
    raw: Any,
    tool: Any,  # noqa: ANN401
) -> Any:  # noqa: ANN401
    """Stage the inputs at their paths in the dataset, under `in/`."""
    reads = tool.reads if tool is not None else None
    root = Path(os.fspath(raw))
    values = {}
    for name, slot in _slots(stage.Inputs).items():
        value = getattr(inputs, name)
        files = (
            value
            if isinstance(value, list)
            else []
            if value is None
            else [value]
        )
        staged = [
            kitchen.stock(
                f,
                _relative(f, raw),
                reads=reads,
                copy=slot.decl.copy,
                root=root,
            )
            for f in files
        ]
        values[name] = (
            staged
            if isinstance(value, list)
            else (staged[0] if staged else None)
        )
    return type(inputs)(**values)


def _place_outputs(
    kitchen: Kitchen,
    stage: Stage,
    outputs: Any,
    derivative: Any,  # noqa: ANN401
    tool: Any,  # noqa: ANN401
) -> Any:  # noqa: ANN401
    """Point the outputs at their paths in the derivative, under `out/`."""
    writes = tool.writes if tool is not None else None
    values = {}
    for name, slot in _slots(stage.Outputs).items():
        dest = getattr(outputs, name)
        values[name] = (
            None
            if dest is None
            else kitchen.place(
                _relative(dest, derivative), writes=writes, claim=slot.claim
            )
        )
    return type(outputs)(**values)


# --- serve ------------------------------------------------------------


def _serve(
    kitchen: Kitchen,
    stage: Stage,
    made: Any,
    inputs: Any,
    outputs: Any,  # noqa: ANN401
    raw: Any,
    derivative: Any,  # noqa: ANN401
) -> list[str]:
    """Commit each output, with a sidecar naming its source."""
    served = []
    for name, slot in _slots(stage.Outputs).items():
        dest = getattr(outputs, name)
        if dest is None:
            continue
        path = made.get(name)
        if path is None or not Path(path).exists():
            if slot.optional:
                continue
            raise FileNotFoundError(
                f"output {name} was not written "
                f"(expected at {path or 'no path'})"
            )
        committed = kitchen.serve(Path(path), dest)
        served.append(os.fspath(committed))
        like = slot.decl.like
        if like and not slot.claim and committed.suffix != ".json":
            source = getattr(inputs, like)
            sidecar = Path(os.fspath(dest.with_extension(".json")))
            if not sidecar.exists():
                write_json(
                    sidecar,
                    {
                        "Sources": [f"bids:raw:{_relative(source, raw)}"],
                    },
                )
    return served


# --- provenance -------------------------------------------------------


def _describe(grinder: Grinder, raw: Any, derivative: Any) -> None:  # noqa: ANN401
    """Write the description of the derivative dataset, if it has none."""
    path = Path(os.fspath(derivative)) / "dataset_description.json"
    if path.exists():
        return
    path.parent.mkdir(parents=True, exist_ok=True)
    generated = {"Name": grinder.name, "Version": grinder.version}
    if grinder.description:
        generated["Description"] = grinder.description
    if grinder.code_url:
        generated["CodeURL"] = grinder.code_url
    link = os.path.relpath(os.fspath(raw), os.fspath(derivative))
    write_json(
        path,
        {
            "Name": grinder.name,
            "BIDSVersion": BIDS_VERSION,
            "DatasetType": "derivative",
            "GeneratedBy": [generated],
            "DatasetLinks": {"raw": Path(link).as_posix()},
        },
    )


def _write_task(
    kitchen: Kitchen,
    stage: Stage,
    unit: Unit,
    inputs: Any,
    outputs: Any,  # noqa: ANN401
    installation: Installation | None,
) -> None:
    """Write `task.json`: what the task is, to read or run again."""
    cls = type(stage)
    config = stage.config.to_dict() if stage.config is not None else None
    write_json(
        kitchen.root / "task.json",
        {
            "grinder": f"{cls.__module__}:{cls.__qualname__}",
            "version": getattr(stage, "version", None),
            "config": config,
            "unit": {
                "level": list(unit.level),
                "labels": list(unit.labels),
                "dataset": unit.dataset,
            },
            "inputs": {k: _jsonable(v) for k, v in _items(inputs)},
            "outputs": {k: _jsonable(v) for k, v in _items(outputs)},
            "installation": None
            if installation is None
            else {
                "method": installation.method,
                "environment": repr(installation.environment),
            },
        },
    )


def _items(values: Any) -> list[tuple[str, Any]]:  # noqa: ANN401
    return [
        (f.name, getattr(values, f.name)) for f in dataclasses.fields(values)
    ]


def _values(values: Any) -> list[Any]:  # noqa: ANN401
    return [v for _, v in _items(values)]


def _jsonable(value: Any) -> Any:  # noqa: ANN401
    if isinstance(value, list):
        return [os.fspath(v) for v in value]
    return None if value is None else os.fspath(value)


def _check_under(outputs: Any, derivative: Any) -> None:  # noqa: ANN401
    """Refuse an output outside the derivative dataset."""
    root = Path(os.path.normpath(os.fspath(derivative)))
    for name, value in _items(outputs):
        if value is None:
            continue
        try:
            Path(os.path.normpath(os.fspath(value))).relative_to(root)
        except ValueError:
            raise ValueError(
                f"output {name} ({os.fspath(value)}) is not in the "
                f"derivative dataset {root}"
            ) from None
