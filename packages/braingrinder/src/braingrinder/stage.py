"""
Stages and grinders.

A `Stage` is one kind of task: a level, a tool, declared `Inputs` and
`Outputs`, and `process`, which runs the tool. A `Grinder` is what runs
on a dataset: a stage (or, later, several) with a name, a version and a
`Config`.

`inputs`, `outputs` and `pickup` have defaults that follow the
declarations; a stage overrides them only for what declarations cannot
say.
"""

from __future__ import annotations

import dataclasses
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any, ClassVar

from braingrinder.config import Config
from braingrinder.declare import Input, Output, Slot, declared
from braingrinder.tools import Tool
from braingrinder.units import SESSION, Unit

__all__ = ["Blocked", "Grinder", "Resources", "Stage"]


class Blocked(Exception):  # noqa: N818 (a state of a unit, not an error)
    """A unit cannot run: its inputs do not fit the declarations."""


@dataclasses.dataclass(frozen=True)
class Resources:
    """
    What a task needs (for schedulers; not used to run locally yet).

    Attributes
    ----------
    cpus, mem, time, gpus, scratch
        CPUs, memory (`"6G"`), wall time (`"1:00:00"`), GPUs, local disk
    """

    cpus: int = 1
    mem: str | None = None
    time: str | None = None
    gpus: int = 0
    scratch: str | None = None


class Stage:
    """
    One kind of task.

    Attributes
    ----------
    level : tuple[str, ...]
        The entities that group the data into units (default: SESSION)
    scope : Mapping | BidsFilter | None
        The files that make units (default: every data file selected): a
        stage of T1w images can have one unit per T1w, without a unit
        for each other image
    tool : Tool | None
        The program it runs; bound to the kitchen during a task
    resources : Resources | None
        What a task needs
    Inputs, Outputs : type
        Nested classes of declared fields (made frozen dataclasses)
    config : Config | None
        The options it runs with (those of its grinder)
    """

    level: ClassVar[tuple[str, ...]] = SESSION
    scope: ClassVar[Any] = None
    tool: Tool | None = None
    resources: ClassVar[Resources | None] = None
    config: Config | None = None

    class Inputs:
        """No input."""

    class Outputs:
        """No output."""

    def __init_subclass__(cls, **kwargs: Any) -> None:  # noqa: ANN401
        super().__init_subclass__(**kwargs)
        cls.Inputs = declared(cls.Inputs, Input, cls)
        cls.Outputs = declared(cls.Outputs, Output, cls)
        for slot in cls.Outputs.__slots_decl__.values():
            like = slot.decl.like
            if like and like not in cls.Inputs.__slots_decl__:
                raise TypeError(
                    f"{cls.__name__}: output {slot.name} is derived from "
                    f"`{like}`, which is not an input"
                )

    # --- plan time --------------------------------------------------

    def inputs(self, unit: Unit) -> Any:  # noqa: ANN401
        """
        Select the inputs of a unit.

        Default: each field's declaration, inside the unit.

        Raises
        ------
        Blocked
            If a field gets too few or too many files
        """
        values = {}
        for name, slot in _slots(self.Inputs).items():
            decl: Input = slot.decl  # type: ignore[assignment]
            found = unit.files(decl.filter, **decl.conditions)
            values[name] = _fit(slot, found, unit)
        return self.Inputs(**values)

    def outputs(self, derivative: Any, inputs: Any, unit: Unit) -> Any:  # noqa: ANN401
        """
        Return where the outputs of a unit go.

        Default: each field's destination: the path of its `like` input
        derived into `derivative` (brainfilter's `derive`), or its
        `path` with the unit's entities (`{sub}`, `{ses}`) and
        `{prefix}` (`sub-01_ses-1`, `sub-01` without session). None for
        an output whose `when` is false.
        """
        values = {}
        for name, slot in _slots(self.Outputs).items():
            decl: Output = slot.decl  # type: ignore[assignment]
            if decl.when and not getattr(self.config, decl.when, False):
                values[name] = None
                continue
            if decl.like:
                src = getattr(inputs, decl.like)
                if isinstance(src, list):
                    raise TypeError(
                        f"output {name} is derived from {decl.like}, "
                        "which is a list"
                    )
                values[name] = (
                    None
                    if src is None
                    else src.derive(derivative, **decl.derive)
                )
            else:
                values[name] = derivative / decl.path.format(
                    **unit.entities, prefix=unit.prefix
                ).rstrip("/")
        return self.Outputs(**values)

    # --- run time ---------------------------------------------------

    def process(self, kitchen: Any, inputs: Any, outputs: Any) -> None:  # noqa: ANN401
        """Run the tool (`inputs` and `outputs`: paths in the kitchen)."""
        raise NotImplementedError(
            f"{type(self).__name__} defines no `process`"
        )

    def pickup(self, inputs: Any, outputs: Any) -> Mapping[str, Path]:  # noqa: ANN401
        """
        Return where the tool put each output.

        Default: where `outputs` says (the kitchen's `out/`). A stage
        whose tool names its outputs itself overrides it.
        """
        return {
            name: value
            for name in _slots(self.Outputs)
            if (value := getattr(outputs, name)) is not None
        }


class Grinder(Stage):
    """
    What runs on a dataset: `Segment(biasreg=1e-3).grind("/data/ds")`.

    Attributes
    ----------
    name : str
        Its name: the derivative folder, the command line
    version : str
        Its version (of the selection, names and processing)
    Config : type[Config] | None
        Its options
    description : str
        One line (default: the first of the docstring)
    code_url : str | None
        Where its code is
    """

    name: ClassVar[str] = ""
    version: ClassVar[str] = ""
    Config: ClassVar[type[Config] | None] = None
    description: ClassVar[str] = ""
    code_url: ClassVar[str | None] = None

    def __init_subclass__(cls, **kwargs: Any) -> None:  # noqa: ANN401
        super().__init_subclass__(**kwargs)
        if not cls.__dict__.get("description") and cls.__doc__:
            cls.description = cls.__doc__.strip().splitlines()[0]

    def __init__(
        self,
        config: Config | None = None,
        **options: Any,  # noqa: ANN401
    ) -> None:
        if self.Config is None:
            if config is not None or options:
                raise TypeError(f"{type(self).__name__} takes no option")
            self.config = None
            return
        config = config if config is not None else self.Config()
        self.config = config.replace(**options) if options else config

    def __repr__(self) -> str:
        """Show the grinder and its options."""
        return (
            f"<{type(self).__name__} {self.name} {self.version}: "
            f"{self.config!r}>"
        )

    def folder(self) -> str:
        """
        Return the name of the derivative dataset (default: `name`).

        A grinder whose options change what its outputs are made with
        (a tool version) names its folder after them, so that outputs of
        two of them never mix.
        """
        return self.name

    def grind(self, dataset: str | os.PathLike | Any, **options: Any) -> Any:  # noqa: ANN401
        """Run on a dataset (see `braingrinder.run.grind`)."""
        from braingrinder.run import grind  # noqa: PLC0415 (cycle)

        return grind(self, dataset, **options)


def _slots(cls: type) -> dict[str, Slot]:
    return cls.__slots_decl__  # type: ignore[attr-defined]


def _fit(slot: Slot, found: list, unit: Unit) -> Any:  # noqa: ANN401
    """Check the files of an input field against its type."""
    where = f"{slot.name} in {unit.label}"
    if slot.many:
        if not found and not slot.optional:
            raise Blocked(f"no file for {where}")
        return found
    if len(found) > 1:
        names = ", ".join(p.name for p in found)
        raise Blocked(f"{len(found)} files for {where} ({names})")
    if not found:
        if slot.optional:
            return None
        raise Blocked(f"no file for {where}")
    return found[0]
