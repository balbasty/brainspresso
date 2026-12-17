"""
Levels and units.

A **level** is the tuple of entities that groups a dataset into units:
`SESSION`, `SUBJECT`, `DATASET`, or any tuple (`("sub", "ses", "task")`).
A **unit** is one group: the filter "these entities have these labels",
with an identity (its label), the files it holds and containment.
"""

from __future__ import annotations

import dataclasses
from typing import Any

from brainfilter import BidsFilter, Missing

__all__ = ["DATASET", "SESSION", "SUBJECT", "Unit", "find_units"]

#: One unit per session (one per subject in a dataset without sessions)
SESSION: tuple[str, ...] = ("sub", "ses")
#: One unit per subject
SUBJECT: tuple[str, ...] = ("sub",)
#: One unit per dataset
DATASET: tuple[str, ...] = ()


@dataclasses.dataclass(frozen=True)
class Unit:
    """
    What one task of a stage works on.

    Attributes
    ----------
    level : tuple[str, ...]
        The entities of its level
    labels : tuple[str | None, ...]
        Its label of each of them (None: absent, as `ses` in a dataset
        without sessions)
    dataset : str | None
        Its dataset (a reference or a path)
    raw : BidsPath | None
        The dataset, filtered to the unit (and to the selection of the
        run); not part of its identity
    """

    level: tuple[str, ...]
    labels: tuple[str | None, ...]
    dataset: str | None = None
    raw: Any = dataclasses.field(default=None, compare=False, repr=False)

    def __post_init__(self) -> None:
        """Check that there is one label per entity."""
        if len(self.level) != len(self.labels):
            raise ValueError(
                f"a unit of level {self.level} needs {len(self.level)} "
                f"labels, not {self.labels}"
            )

    def __getattr__(self, name: str) -> str | None:
        """Return the label of an entity of the level (`unit.sub`)."""
        level = self.__dict__.get("level", ())
        if name in level:
            return self.__dict__["labels"][level.index(name)]
        raise AttributeError(name)

    @property
    def entities(self) -> dict[str, str]:
        """Return the labels of the unit, without the absent ones."""
        return {k: v for k, v in zip(self.level, self.labels) if v is not None}

    @property
    def label(self) -> str:
        """Return the label of the unit: `sub-01/ses-1`, or `dataset`."""
        parts = [f"{k}-{v}" for k, v in self.entities.items()]
        return "/".join(parts) or "dataset"

    @property
    def prefix(self) -> str:
        """Return the unit as a name prefix: `sub-01_ses-1`, or `dataset`."""
        parts = [f"{k}-{v}" for k, v in self.entities.items()]
        return "_".join(parts) or "dataset"

    @property
    def filter(self) -> BidsFilter:
        """Return the unit as a brainfilter filter."""
        return BidsFilter(
            **{
                k: Missing if v is None else v
                for k, v in zip(self.level, self.labels)
            }
        )

    def __and__(self, other: object) -> BidsFilter:
        """Combine the unit's filter with another one."""
        return self.filter & other

    def __rand__(self, other: object) -> BidsFilter:
        """Combine another filter with the unit's."""
        return other & self.filter  # type: ignore[operator]

    def contains(self, other: Unit) -> bool:
        """
        Tell whether another unit is inside this one (or is this one).

        A subject contains its sessions: every entity of this unit's
        level has the same label in the other.
        """
        if self.dataset != other.dataset:
            return False
        if not set(self.level) <= set(other.level):
            return False
        return all(
            getattr(other, k) == v for k, v in zip(self.level, self.labels)
        )

    def files(
        self,
        filter: BidsFilter | None = None,
        **conditions: Any,  # noqa: A002, ANN401
    ) -> list:
        """
        Return the data files of the unit that match conditions.

        Parameters
        ----------
        filter : BidsFilter | None
            A filter, combined with `conditions`
        **conditions
            Conditions of a `BidsFilter` (`suffix="T1w"`)

        Returns
        -------
        list[BidsPath]
            Sorted by path
        """
        if self.raw is None:
            raise ValueError(f"unit {self.label} has no dataset to list")
        wanted = BidsFilter(kind="data", **conditions)
        if filter is not None:
            wanted = wanted & filter
        found = self.raw.rglob("*", type="file", filter=wanted)
        return sorted(found, key=lambda p: p.as_posix())


def find_units(
    path: Any,
    level: tuple[str, ...],
    dataset: str | None = None,  # noqa: ANN401
) -> list[Unit]:
    """
    Return the units of a level in a (filtered) dataset.

    Parameters
    ----------
    path : BidsPath
        The dataset, filtered to what the run selects
    level : tuple[str, ...]
        The entities that group it
    dataset : str | None
        The dataset's reference, for `Unit.dataset`

    Returns
    -------
    list[Unit]
        One per group of data files (`BidsPath.groupby`), sorted
    """
    level = tuple(level)
    return [
        Unit(level, labels, dataset, raw=group)
        for labels, group in path.groupby(*level)
    ]
