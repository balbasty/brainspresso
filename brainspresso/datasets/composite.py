"""
Composite datasets: one multi-site dataset made of other datasets.

A `CompositeDataset` (`bx prime`) organises datasets of the catalog (its
*members*, `bx prime-<site>`) as the sites of one dataset: its sites are
its members, `--site` takes their names (and aliases), and every command
delegates to the member of each selected site, with the options of the
command (handed over as the member's own: `member_args`).

Layouts (`--layout`):

* **sites** (the default, `default_layout`): `<DS>/<site>/` is the
  dataset of the member, exactly as the member makes it alone (`bx
  prime-<site>` writes `PRIME-DE/<site>/`): one tree, whichever command
  made it. Harvest, roast, compost and `info --site` of a site run the
  member's command on `<DS>/<site>/`. The parent holds a README, a merged
  `participants.tsv` (with `site`) and its state folder; it is not a
  BIDS dataset (no `dataset_description.json`: it would make the parent
  look like a study or flat dataset).
* **study**, **flat** (merged): one BIDS dataset with every member.
  Each member is a dataset of its own (flat) in `<DS>/sourcedata/<site>/`
  (its source data and its BIDS tree, made by its own commands), and
  the roast of the composite puts the members' trees into the merged
  raw dataset (`roast_merged`; images and other large files as hard
  links of the members' files where the filesystem allows, so that they
  are stored once: `actions.LinkOrCopy`): subject labels are prefixed
  with a site code (`sub-<code><label>`) only for the members whose
  labels collide with another's (`site_codes`: decided once, recorded in
  `<state>/sites.json`, never changed); the participants and phenotype
  tables are concatenated (with a `site` column); top-level sidecars of
  a member are moved to the subject level; README and description are
  those of the composite (`License`: the SPDX expression of the members,
  `licence_expression`).

Run locks (`Dataset.run`, `Dataset.lock_states`, `actions.runlock`): the
composite runs under the lock of its folder, taken in the mode of the
command; in the sites layout also on every existing site. Harvests and
roasts of a site run through the member's own `Dataset.run`, which
takes the parent lock shared (held by this process already: a nested
reader) and its own lock (a site created by the harvest takes it when
it is created). A compost holds the parent and every existing site
exclusively, and calls the members' compost bodies (a nested writer
would fail). So a member run alone (`bx prime-<site>`, shared on the
parent) and the composite exclude each other exactly as a site command
and its parent do. In a merged layout the members' datasets are lock
targets of the composite too (`lock_states`).

Failures of a member are reported and the other members run; the
command then fails (one error naming each member that failed). A
harvest or roast skips a member that holds none of the `--sub`
subjects (a selection that no member holds is an error); compost
filters say what is kept, in every member (as `run_compost` does with
the sites of a sites layout).
"""

import dataclasses
import json
import logging
import os
import re
import sys
import traceback
from pathlib import Path, PurePosixPath
from typing import ClassVar, Iterable, Mapping

from brainspresso.actions import LinkOrCopy, WriteJSON, WriteText
from brainspresso.actions.locks import LOCKS_DIR, FileLock, is_state_folder
from brainspresso.actions.state import read_task_states
from brainspresso.bids.harvest import record_run, update_files
from brainspresso.bids.hosted import relabel_intended, relabel_scans
from brainspresso.bids.keys import KeyAliases
from brainspresso.bids.layout import (
    ALL_LAYOUTS,
    BIDS_VERSION,
    DESCRIPTION,
    SOURCE_DIR,
    STATE_DIR,
    Layout,
    SitesLayout,
    resolve_layout,
)
from brainspresso.bids.select import TOP_LEVEL_FILES
from brainspresso.bids.tables import read_tsv, write_tsv
from brainspresso.datasets import base
from brainspresso.datasets import options as opt
from brainspresso.datasets.base import Args, Dataset, KeySpec
from brainspresso.datasets.catalog import load
from brainspresso.datasets.compost import run_compost
from brainspresso.errors import (
    DatasetNotFound,
    SubjectsNotFound,
    UsageError,
)
from brainspresso.roast import make_context
from brainspresso.roast.run import with_study_readme
from brainspresso.roast.tables import table_action
from brainspresso.sources.base import LabelMap, prefix_labels
from brainspresso.sources.index import MATCH, host_metadata

lg = logging.getLogger(__name__)

__all__ = [
    "CODES",
    "CompositeDataset",
    "CompositeError",
    "licence_expression",
    "relabel_path",
    "roast_merged",
]

#: Site codes of a merged layout (in its state folder)
CODES = "sites.json"
#: Columns of the merged tables that the composite writes first
SITE_COLUMN = "site"
#: A subject entity in a path or a file name (`indi.engine.relabel`)
_SUB = re.compile(r"(?<![A-Za-z0-9])sub-([A-Za-z0-9]+)")


class CompositeError(UsageError):
    """Some members of a composite command failed (each one named)."""


def licence_expression(licences: Iterable[str]) -> str:
    """
    SPDX expression of several licences (`A AND B`).

    Parameters
    ----------
    licences : list[str]
        SPDX identifiers or expressions (repeats are dropped; an `OR`
        expression is parenthesised)

    Returns
    -------
    str
        "" if there is none
    """
    out = []
    for licence in licences:
        licence = str(licence or "").strip()
        if not licence or licence in out:
            continue
        out.append(licence)
    return " AND ".join(
        f"({x})" if " OR " in x and len(out) > 1 else x for x in out
    )


def relabel_path(path: str, labels: LabelMap) -> str:
    """
    Relabel the subjects of a path (folders and file names).

    Parameters
    ----------
    path : str
        A path relative to a BIDS dataset (POSIX)
    labels : LabelMap
        Member label -> merged label (`to_bids`)

    Returns
    -------
    str
    """
    return _SUB.sub(lambda m: f"sub-{labels.to_bids(m.group(1))}", path)


def _strip(value: str) -> str:
    """A `--sub` value without `sub-`."""
    value = str(getattr(value, "value", value)).strip()
    return value[4:] if value.startswith("sub-") else value


def _atomic_write(path: Path, data: bytes) -> None:
    """Write a file of the parent (exclusive lock, temporary file)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with FileLock(path, exclusive=True):
        tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
        tmp.write_bytes(data)
        os.replace(tmp, path)


class CompositeDataset(Dataset):
    """
    A dataset whose sites are other datasets of the catalog.

    A subclass declares its members (`member_names`) and may describe
    them (`site_aliases`, `in_all_sites`, `member_columns`, `readme`,
    `info_row`); see the module docstring.

    Attributes
    ----------
    member_layout : {"flat", "study"}
        Layout of the member datasets of a merged layout
        (`<DS>/sourcedata/<site>/`)
    """

    layouts: ClassVar[tuple] = ALL_LAYOUTS
    default_layout: ClassVar[str | None] = "sites"
    member_layout: ClassVar[str] = "flat"

    def __init__(self, **arguments):
        super().__init__(**arguments)
        self._members: dict[str, Dataset] = {}

    # ------------------------------------------------------------------
    #   Members (what a subclass declares)
    # ------------------------------------------------------------------
    def member_names(self) -> Mapping[str, str]:
        """
        The members.

        Returns
        -------
        dict[str, str]
            Site -> catalog name of its dataset (`datasets.catalog`)
        """
        return {}

    def site_aliases(self) -> dict[str, str]:
        """
        Other names of the sites, for `--site` (case-insensitive).

        Returns
        -------
        dict[str, str]
            Alias -> site (default: the catalog name of each member)
        """
        return {name: site for site, name in self.member_names().items()}

    def in_all_sites(self, site: str) -> bool:
        """
        Whether a harvest without `--site` harvests a site.

        Parameters
        ----------
        site : str

        Returns
        -------
        bool
            True (a subclass leaves out, e.g., encrypted collections)
        """
        return True

    def member_columns(self, site: str, description: dict) -> dict:
        """
        Columns of the merged tables for the subjects of a member.

        Parameters
        ----------
        site : str
        description : dict
            The member's raw `dataset_description.json` ({} if none)

        Returns
        -------
        dict[str, str]
            Column -> value (a value of the member's own table wins);
            default: its `license`
        """
        return {"license": description.get("License") or "n/a"}

    def column_help(self) -> dict:
        """Data dictionary of the columns that the composite adds."""
        return {
            SITE_COLUMN: {
                "Description": (
                    f"Site of the participant: the dataset it comes from "
                    f"(`bx {self.name} <command> --site <site>`)"
                )
            },
            "license": {
                "Description": (
                    "License of the data of the participant (SPDX "
                    "identifier of its site's dataset)"
                )
            },
        }

    def member(self, site: str) -> Dataset:
        """
        Dataset of a member (loaded once).

        Parameters
        ----------
        site : str

        Returns
        -------
        Dataset
        """
        if site not in self._members:
            names = self.member_names()
            if site not in names:
                raise UsageError(f"{self.name}: unknown site {site!r}")
            self._members[site] = load(names[site])
        return self._members[site]

    def members(self) -> list[Dataset]:
        """Datasets of every member, in the order of the sites."""
        return [self.member(s) for s in self.site_names]

    # ------------------------------------------------------------------
    #   Declarations computed from the members
    # ------------------------------------------------------------------
    @property
    def site_names(self) -> tuple:
        """The members (`--site` choices)."""
        return tuple(self.member_names())

    @property
    def has_sessions(self) -> bool:
        """Whether a member takes `--ses`."""
        return any(m.has_sessions for m in self.members())

    def select_sites(self, values: Iterable[str]) -> tuple:
        """
        Check `--site` values (site names and aliases).

        Parameters
        ----------
        values : list[str]

        Returns
        -------
        tuple[str]
            Site names, in the order given, each once

        Raises
        ------
        UsageError
            If a value is not a site nor an alias
        """
        known = {s.lower(): s for s in self.site_names}
        aliases = {k.lower(): v for k, v in self.site_aliases().items()}
        out, unknown = [], []
        for value in values or ():
            value = str(getattr(value, "value", value))
            site = known.get(value.lower()) or aliases.get(value.lower())
            if site is None:
                unknown.append(value)
            elif site not in out:
                out.append(site)
        if unknown:
            raise UsageError(
                f"Unknown sites {unknown}. Available: "
                f"{', '.join(self.site_names)}"
            )
        return tuple(out)

    def keys_for(self, command: str) -> KeySpec | None:
        """
        Keys of a command: those of every member.

        Choices and defaults are the union of the members' (any text if
        a member takes any); the hierarchy is the union of the members'
        `KeyAliases` when each is a flat one (else none).
        """
        specs = [
            s
            for s in (m.keys_for(command) for m in self.members())
            if s is not None
        ]
        if not specs:
            return None
        choices = [s.all_choices() for s in specs]
        choices = (
            None
            if any(c is None for c in choices)
            else tuple(dict.fromkeys(k for c in choices for k in c))
        )
        default = (
            ()
            if any(not s.default for s in specs)
            else tuple(dict.fromkeys(k for s in specs for k in s.default))
        )
        # (a key off by default in a member is off in the composite: its
        # default still covers every choice)
        off = tuple(dict.fromkeys(k for s in specs for k in s.off))
        return KeySpec(_merge_aliases(specs), choices, default, off=off)

    def groups(self, command: str) -> tuple:
        """Standard groups of a command: those of its members, `--site`."""
        if command == "info":
            return ("sites", "log")
        out = _union_order(m.groups(command) for m in self.members())
        if "sites" not in out:
            # (where `Dataset.groups` puts it: after the subjects)
            before = [
                i
                for i, g in enumerate(out)
                if g in ("keys", "subjects", "sessions")
            ]
            out.insert(before[-1] + 1 if before else 0, "sites")
        for name in ("layout", "log"):
            if name not in out:
                out.append(name)
        if self.keys_for(command) is None and "keys" in out:
            out.remove("keys")
        if not self.source_names() and "source" in out:
            out.remove("source")
        return tuple(out)

    def source_names(self) -> list[str]:
        """Sources of the members (`--source`: those of each member)."""
        return list(
            dict.fromkeys(n for m in self.members() for n in m.source_names())
        )

    def harvest_takes_subjects(self) -> bool:
        """Whether a member's harvest takes `--sub`."""
        return any(m.harvest_takes_subjects() for m in self.members())

    # ------------------------------------------------------------------
    #   Layouts
    # ------------------------------------------------------------------
    def layout(self, root, layout: str | None = None):
        """
        Layout of the composite (`Dataset.layout`).

        A sites layout also lists the sites on disk that its manifest
        does not (a member harvested alone).
        """
        found = super().layout(root, layout)
        if isinstance(found, SitesLayout):
            for site in self.site_names:
                if (
                    site not in found.children
                    and Layout.detect(Path(found.root) / site) is not None
                ):
                    found.child(site)
        return found

    def lock_states(self, layout) -> tuple[list, list]:
        """
        State folders of the run lock (`Dataset.lock_states`).

        A merged layout also locks the datasets of its members
        (`<DS>/sourcedata/<site>/`, those that exist, in the order of the
        sites) in the mode of the command: a member run there alone
        excludes a compost of the composite, and the merge reads the
        members' trees under their locks.
        """
        parents, targets = Dataset.lock_states(layout)
        if not isinstance(layout, SitesLayout):
            targets += [
                self.member_root(layout, s) / STATE_DIR
                for s in self.site_names
                if is_state_folder(self.member_root(layout, s))
            ]
        return parents, targets

    def member_root(self, layout, site: str) -> Path:
        """
        Folder of a member's dataset.

        `<DS>/<site>/` (sites layout), `<DS>/sourcedata/<site>/` (merged).
        """
        if isinstance(layout, SitesLayout):
            return Path(layout.root) / site
        return Path(layout.source) / site

    def member_layout_of(self, layout, site: str) -> Layout:
        """Layout of a member's dataset (created if new)."""
        if isinstance(layout, SitesLayout):
            return layout.child(site)
        return resolve_layout(
            self.member_root(layout, site), default=self.member_layout
        )

    def present_sites(self, layout) -> list[str]:
        """Sites whose dataset exists, in the order of the sites."""
        return [
            s
            for s in self.site_names
            if Layout.detect(self.member_root(layout, s)) is not None
        ]

    # ------------------------------------------------------------------
    #   Options of the members
    # ------------------------------------------------------------------
    def _handoff(self, member: Dataset, command: str, name: str, value):
        """A standard group of the composite, as the member's own group."""
        group = opt.STANDARD[name]
        mine = group.for_dataset(self, command)()
        changed = {
            f.name: getattr(value, f.name)
            for f in dataclasses.fields(value)
            if getattr(value, f.name) != getattr(mine, f.name)
        }
        return group.for_dataset(member, command)(**changed)

    def member_keys(self, member: Dataset, command: str, args: Args):
        """
        `--keys` of a member: those it has (None: none of the given ones).

        The default `--keys` of the composite is the member's default.
        """
        spec, mine = member.keys_for(command), self.keys_for(command)
        group = opt.KeyOptions.for_dataset(member, command)
        if spec is None or mine is None:
            return group()
        keys, exclude = (
            tuple(map(str, args.keys.keys)),
            tuple(map(str, args.keys.exclude_keys)),
        )
        choices = spec.all_choices()

        def own(values):
            return (
                values
                if choices is None
                else tuple(k for k in values if k in choices)
            )

        fields = {"exclude_keys": own(exclude)}
        if keys and set(keys) != set(mine.default):
            fields["keys"] = own(keys)
            if not fields["keys"]:
                return None
        return group(**fields)

    def member_args(
        self,
        member: Dataset,
        command: str,
        args: Args,
        *,
        sub=None,
        exclude_sub=None,
    ) -> Args | None:
        """
        Options of a member's command, from those of the composite.

        Each group of the composite becomes the member's own group, with
        the values given on the command line (the others: the member's
        defaults). `--keys` and `--source` keep the values the member
        has; `--site` and `--layout` are the composite's.

        Parameters
        ----------
        member : Dataset
        command : str
        args : Args
            Options of the composite
        sub, exclude_sub : list[str], optional
            `--sub`, `--exclude-sub` of the member (default: those of
            the composite)

        Returns
        -------
        Args | None
            None if the member has none of the keys or sources given
        """
        groups = {}
        for name in opt.STANDARD:
            if name in ("sites", "layout", "keys"):
                continue
            groups[name] = self._handoff(
                member, command, name, getattr(args, name)
            )
        keys = self.member_keys(member, command, args)
        if keys is None:
            return None
        groups["keys"] = keys
        if args.source.source:
            mine = set(member.source_names())
            own = tuple(s for s in args.source.source if s in mine)
            if not own:
                return None
            groups["source"] = dataclasses.replace(
                groups["source"], source=own
            )
        subjects = {}
        if sub is not None:
            subjects["sub"] = tuple(sub)
        if exclude_sub is not None:
            subjects["exclude_sub"] = tuple(exclude_sub)
        if subjects:
            groups["subjects"] = dataclasses.replace(
                groups["subjects"], **subjects
            )
        return Args.of(member, command, **groups)

    # ------------------------------------------------------------------
    #   Subjects
    # ------------------------------------------------------------------
    @staticmethod
    def member_subjects(layout) -> set[str]:
        """
        Subjects that a member's dataset is known to hold.

        Those on disk, and those that the shards of its roasts saw (task
        states: `scope(sub=SEEN)`).
        """
        found = set()
        raw = Path(layout.raw)
        if raw.is_dir():
            found = {p.name[4:] for p in raw.glob("sub-*") if p.is_dir()}
        if Path(layout.state).is_dir():
            for record in read_task_states(layout.state).values():
                found |= set((record.get("seen") or {}).get("sub") or ())
        return found

    @staticmethod
    def complete_subjects(member: Dataset, layout) -> set[str] | None:
        """
        Every subject of a member, if trusted archive indexes say.

        Its bundled archive indexes, if they know subjects and every
        archive of its sources is indexed by one that matches it: its
        local copy (`match` by size and modification time, the host's
        Last-Modified that a harvest gives the file:
        `ArchiveIndex.verify_file`; a size alone, `assumed`, is not
        enough to exclude a subject: a re-packed archive may have the
        same size), else the host copy as its source lists it (`match`:
        a size and a validator, as `sources.index.trusted`). None
        otherwise: then no subject is excluded (`route`). A table of
        the member (its participants) is no complete listing: it may
        be older than the archives (`listed_subjects`, positive
        evidence only).
        """
        indexes = member.archive_indexes()
        if not indexes or not indexes.knows_subjects:
            return None
        entries = [
            e for src in member.sources().values() for e in src.archives()
        ]
        if not entries:
            return None
        found = set()
        for entry in entries:
            index = indexes.get(entry.name)
            if index is None:
                return None
            local = [
                Path(layout.source) / x for x in (entry.path, entry.name) if x
            ]
            local = [x for x in local if x.is_file()]
            if local:
                if index.verify_file(local[0]) != MATCH:
                    return None
            elif index.match(**host_metadata(entry)) != MATCH:
                return None
            found |= indexes.labels_of(index)
        return found

    @staticmethod
    def listed_subjects(layout) -> set[str]:
        """
        Subjects that the pristine participants table of a member lists.

        Written by a roast of its tables (every subject they list): a
        subject listed there is one the member holds (positive
        evidence), but the table may be older than the archives, so a
        subject it does not list may be held too.
        """
        table = Path(layout.original(Path(layout.raw) / "participants.tsv"))
        if not table.is_file():
            return set()
        try:
            _, rows = read_tsv(table.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            return set()
        return {_strip(r.get("participant_id") or "") for r in rows} - {""}

    @staticmethod
    def labels_of(member: Dataset, values) -> set[str]:
        """A member's labels of `--sub` values (none if it refuses them)."""
        try:
            return member.labels(values)
        except UsageError:
            return set()

    def route(
        self, member: Dataset, layout, values, labels: LabelMap
    ) -> tuple | None:
        """
        `--sub` values of a member.

        A value is the member's label, with or without the site code of
        the member (merged layouts).

        Parameters
        ----------
        member : Dataset
        layout : Layout
            Its dataset
        values : list[str]
            `--sub` of the composite
        labels : LabelMap
            Member label -> label of the composite (site code)

        Returns
        -------
        tuple[str] | None
            Empty: every subject; None: the member holds none of them
            (its subjects on disk, seen by its shards, listed in its
            tables and listed completely by trusted archive indexes,
            `complete_subjects`); else its labels of the values (all of
            them, unless trusted indexes tell which it holds: the member
            decides). Only trusted indexes exclude a subject: what is on
            disk, seen or in a table is positive evidence only.
        """
        if not values:
            return ()
        own = []
        for value in values:
            value = _strip(value)
            host = labels.to_host(value)
            own.append(value if host is None else host)
        complete = self.complete_subjects(member, layout)
        if complete is None:
            return tuple(dict.fromkeys(own))
        known = (
            complete
            | self.member_subjects(layout)
            | self.listed_subjects(layout)
        )
        held = sorted(self.labels_of(member, own) & known)
        return tuple(held) or None

    # ------------------------------------------------------------------
    #   Site codes (merged layouts)
    # ------------------------------------------------------------------
    def site_code(self, site: str) -> str:
        """
        Code of a site: its name without non-alphanumerics.

        Unique among the sites: a code that an earlier site (in the order
        of the sites) has is followed by a number (`ab`, `ab2`).
        """
        codes, taken = {}, set()
        for name in self.site_names:
            base = re.sub(r"[^A-Za-z0-9]", "", name) or "site"
            code, n = base, 1
            while code.lower() in taken:
                n += 1
                code = f"{base}{n}"
            taken.add(code.lower())
            codes[name] = code
        return codes[site]

    def read_codes(self, layout) -> dict:
        """
        The record of a merged layout (`<state>/sites.json`).

        Returns
        -------
        dict
            `{"codes": {site: code}, "merged": [site, ...]}`
        """
        path = Path(layout.state) / CODES
        try:
            out = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            out = {}
        if not isinstance(out, dict):
            out = {}
        codes = out.get("codes") if isinstance(out.get("codes"), dict) else {}
        merged = (
            out.get("merged") if isinstance(out.get("merged"), list) else []
        )
        return {
            "codes": {str(k): str(v) for k, v in codes.items()},
            "merged": [str(s) for s in merged],
        }

    def codes_of(self, layout) -> dict[str, LabelMap]:
        """Label maps of the recorded codes (identity if none)."""
        codes = (
            self.read_codes(layout)["codes"]
            if not isinstance(layout, SitesLayout)
            else {}
        )
        return {s: prefix_labels(codes.get(s, "")) for s in self.site_names}

    def plan_codes(
        self,
        layout,
        subjects: Mapping[str, set],
        record: dict | None = None,
        *,
        done: str = "Nothing was roasted or merged.",
    ) -> dict[str, str]:
        """
        Site codes of a merged layout: decided once, then kept.

        A site gets its code only if a label of its subjects is a label
        of another site: of a site whose code is recorded (that one keeps
        its labels), or of another new site (then both get theirs). The
        codes are recorded the first time a site has subjects
        (`site_codes`), and never change (a merged subject keeps its
        label when sites are added).

        Parameters
        ----------
        layout : Layout
            The merged layout
        subjects : dict[str, set[str]]
            Subjects of every site whose dataset exists (as complete as
            they are known: `known_subjects`)
        record : dict, optional
            The record (default: `read_codes`)
        done : str
            What was done before (in the error message)

        Returns
        -------
        dict[str, str]
            Site -> code ("" for none), for the sites with subjects

        Raises
        ------
        UsageError
            If two sites would still give one label (sites recorded
            without a code that now share a label): before anything is
            roasted or merged, with what to do
        """
        record = record if record is not None else self.read_codes(layout)
        recorded = record["codes"]
        subjects = {s: set(v) for s, v in subjects.items() if v}
        codes = {s: recorded[s] for s in subjects if s in recorded}
        taken = {c + label for s, c in codes.items() for label in subjects[s]}
        new = [
            s for s in self.site_names if s in subjects and s not in recorded
        ]
        for site in new:
            clash = bool(subjects[site] & taken) or any(
                subjects[site] & subjects[other]
                for other in new
                if other != site
            )
            codes[site] = self.site_code(site) if clash else ""
        owner, clashes = {}, {}
        for site in self.site_names:
            for label in sorted(subjects.get(site, ())):
                full = codes[site] + label
                first = owner.setdefault(full, site)
                if first != site:
                    clashes.setdefault((first, site), []).append(full)
        if clashes:
            raise UsageError(
                self.clash_message(layout, clashes, codes, record, subjects)
                + done
            )
        return codes

    def clash_message(
        self, layout, clashes: dict, codes: dict, record: dict, subjects: dict
    ) -> str:
        """What to do when sites recorded without a code share labels."""
        path = Path(layout.state) / CODES
        raw = Path(layout.raw)
        order = {s: i for i, s in enumerate(record["merged"])}
        lines = [f"Subjects of two sites would have one label in {raw}:"]
        for (first, second), labels in sorted(clashes.items()):
            # (the site merged last is given its code)
            later = max(
                (first, second), key=lambda x: order.get(x, len(order))
            )
            other = first if later == second else second
            code = self.site_code(later)
            here = [
                label
                for label in sorted(subjects[later])
                if label not in subjects[other]
                and (raw / f"sub-{codes[later]}{label}").is_dir()
            ]
            lines.append(
                f"  {', '.join(f'sub-{x}' for x in labels)} ({first}, "
                f"{second}). {later} needs its code {code!r}: "
                + (
                    f"its subjects already merged would be relabelled "
                    f"({', '.join(f'sub-{x} -> sub-{code}{x}' for x in here)})"
                    if here
                    else "none of its subjects is merged yet"
                )
                + ". To merge it: "
                + (f"delete these subject folders of {raw}, " if here else "")
                + f'set "{later}": "{code}" in the "codes" of '
                f"{path}, then roast again (the tables follow)."
            )
        return "\n".join(lines) + "\n"

    def site_codes(
        self, layout, subjects: Mapping[str, set], merged: Iterable[str] = ()
    ) -> dict[str, str]:
        """
        Decide the site codes (`plan_codes`) and record them.

        Parameters
        ----------
        layout : Layout
            The merged layout
        subjects : dict[str, set[str]]
            Subjects of every site whose dataset exists
        merged : list[str]
            Sites merged by this roast (recorded)

        Returns
        -------
        dict[str, str]
            Site -> code ("" for none), for the sites with subjects
        """
        path = Path(layout.state) / CODES
        layout.ensure_state()
        with FileLock(path, exclusive=True):
            record = self.read_codes(layout)
            codes = self.plan_codes(
                layout,
                subjects,
                record,
                done="The sites were roasted, nothing was merged.",
            )
            out = {
                "codes": {**record["codes"], **codes},
                "merged": list(dict.fromkeys([*record["merged"], *merged])),
            }
            if out != record:
                tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
                # (bytes: the same file on every platform)
                tmp.write_bytes(
                    (json.dumps(out, indent=2, sort_keys=True) + "\n").encode(
                        "utf-8"
                    )
                )
                os.replace(tmp, path)
        return codes

    def present_subjects(self, layout) -> dict[str, set[str]]:
        """Known subjects of each site whose dataset exists."""
        return {
            s: self.known_subjects(
                self.member(s), self.member_layout_of(layout, s)
            )
            for s in self.present_sites(layout)
        }

    def known_subjects(self, member: Dataset, layout) -> set[str]:
        """
        Subjects of a member: on disk, seen, listed in its tables, and
        listed completely by its archive indexes.
        """
        return (
            self.member_subjects(layout)
            | self.listed_subjects(layout)
            | (self.complete_subjects(member, layout) or set())
        )

    def merged_labels(
        self, layout, values, codes: Mapping[str, str] | None = None
    ) -> list[str]:
        """
        Labels of the merged dataset of `--sub` values.

        A value is the merged label, or the label of its site without
        its code (then the subjects of every site with this label);
        numbers are formatted as the site's labels are.

        Parameters
        ----------
        layout : Layout
        values : list[str]
        codes : dict[str, str], optional
            Site codes (default: those recorded)
        """
        out = set()
        if codes is None:
            codes = self.read_codes(layout)["codes"]
        for value in values or ():
            value = _strip(value)
            out.add(value)
            for site in self.present_sites(layout):
                labels = prefix_labels(codes.get(site, ""))
                hosts = {value, labels.to_host(value)} - {None}
                for label in self.labels_of(self.member(site), hosts):
                    out.add(labels.to_bids(label))
        return sorted(out)

    # ------------------------------------------------------------------
    #   Running the members
    # ------------------------------------------------------------------
    def command_sites(self, layout, args: Args, command: str) -> list[str]:
        """
        Sites of a command.

        `--site` (minus `--exclude-site`), else: every site that a
        harvest without `--site` harvests (`in_all_sites`), or the sites
        whose dataset exists (other commands).

        Raises
        ------
        UsageError
            If there is none
        """
        explicit = self.select_sites(args.sites.site)
        excluded = set(self.select_sites(args.sites.exclude_site))
        if explicit:
            sites = [s for s in explicit if s not in excluded]
        elif command == "harvest":
            sites = [
                s
                for s in self.site_names
                if self.in_all_sites(s) and s not in excluded
            ]
        else:
            sites = [
                s for s in self.present_sites(layout) if s not in excluded
            ]
        if not sites and (explicit or excluded or command == "harvest"):
            raise UsageError(f"{self.name}: no site selected")
        if not sites:
            raise UsageError(
                f"{self.name}: no site found in {layout.root} "
                f"(harvest one first: bx {self.name} harvest "
                f"--site SITE)"
            )
        return sites

    def delegate(
        self, command: str, layout, args: Args, sites: Iterable[str]
    ) -> tuple[dict, list]:
        """
        Run a command of the member of each site.

        Parameters
        ----------
        command : {"harvest", "roast", "compost", "info"}
        layout : Layout
            The composite (members in `member_layout_of`)
        args : Args
            Options of the composite
        sites : list[str]

        Returns
        -------
        results : dict[str, Any]
            What each member's command returned
        failures : list[tuple[str, BaseException]]
            The members that failed (the others ran)
        """
        from brainspresso.datasets.register import (  # noqa: PLC0415
            USER_ERRORS,  # (register imports base: a cycle at import)
        )

        maps = self.codes_of(layout) if layout is not None else {}
        results, failures, absent = {}, [], []
        wanted = list(args.subjects.sub)
        for site in sites:
            member = self.member(site)
            child = (
                self.member_layout_of(layout, site)
                if layout is not None
                else None
            )
            labels = maps.get(site) or prefix_labels("")
            if command == "compost":
                # (filters say what is kept, in every site: as the
                # compost of a sites layout, `run_compost`)
                sub = tuple(wanted)
            else:
                sub = (
                    self.route(member, child, wanted, labels)
                    if child is not None
                    else ()
                )
            if sub is None:
                print(f"--- {site}: none of the selected subjects")
                absent.append(site)
                continue
            exclude = [
                h
                for h in (
                    labels.to_host(_strip(v))
                    for v in args.subjects.exclude_sub
                )
                if h is not None
            ]
            margs = self.member_args(
                member, command, args, sub=sub, exclude_sub=exclude
            )
            if margs is None:
                print(f"--- {site}: none of the selected keys or sources")
                continue
            print(f"--- {site}")
            try:
                if command == "info":
                    results[site] = member.run("info", None, margs)
                elif command == "compost":
                    # (under the composite's exclusive lock: the body)
                    if not Path(child.root).is_dir():
                        raise DatasetNotFound(
                            f"Dataset folder not found: {child.root}"
                        )
                    member.check(command, margs)
                    results[site] = member.compost(child, margs)
                else:
                    results[site] = member.run(command, child, margs)
            except SubjectsNotFound as e:
                # (the member's check of `--sub`: it holds none of them)
                if not wanted or command == "compost":
                    failures.append((site, e))
                    print(f"Error ({site}): {e}", file=sys.stderr)
                    continue
                print(f"    none of the selected subjects ({e})")
                absent.append(site)
            except USER_ERRORS as e:
                failures.append((site, e))
                print(f"Error ({site}): {e}", file=sys.stderr)
            except Exception as e:  # (the other sites still run)
                failures.append((site, e))
                lg.error(f"{site}: {e}\n{traceback.format_exc()}")
        if wanted and absent and not results and not failures:
            raise SubjectsNotFound(
                f"No selected subject is in the sites of "
                f"{self.name} ({', '.join(absent)}): "
                f"{', '.join(map(str, wanted))}"
            )
        return results, failures

    def raise_failures(self, command: str, failures: list) -> None:
        """
        Fail if members failed: one error that names each of them.

        Unexpected errors (not user errors: their tracebacks are in the
        log) are named with their type, and the first one is the cause.
        """
        if not failures:
            return
        unexpected = [e for _, e in failures if not _user_error(e)]
        lines = "\n".join(
            f"  {site}: {error}"
            if _user_error(error)
            else f"  {site}: {type(error).__name__}: {error} (traceback in "
            f"the log)"
            for site, error in failures
        )
        error = CompositeError(
            f"{command} failed for {len(failures)} "
            f"site{'s' if len(failures) > 1 else ''} of {self.name}:\n"
            f"{lines}"
        )
        raise error from (unexpected[0] if unexpected else None)

    # ------------------------------------------------------------------
    #   Command bodies
    # ------------------------------------------------------------------
    def harvest(self, layout, args: Args):
        """
        Harvest the member of each site (`--site`, else all).

        Returns
        -------
        dict[str, Any]
            What each member's harvest returned
        """
        sites = self.command_sites(layout, args, "harvest")
        if not args.dry_run:
            # (the manifest of a sites layout, before any member takes
            # the parent lock: `Dataset.lock_states`)
            record_run(
                layout, "harvest", {"dataset": self.name, "sites": sites}
            )
            if not isinstance(layout, SitesLayout):
                Path(layout.source).mkdir(parents=True, exist_ok=True)
        results, failures = self.delegate("harvest", layout, args, sites)
        if not args.dry_run:
            self.update_parent(layout)
        self.raise_failures("harvest", failures)
        return results

    def roast(self, layout, args: Args):
        """
        Roast the member of each site; merge them (merged layouts).

        Returns
        -------
        dict[str, Any]
            What each member's roast returned (and `"*"`: the merge)
        """
        sites = self.command_sites(layout, args, "roast")
        if not args.dry_run and isinstance(layout, SitesLayout):
            record_run(layout, "roast", {"dataset": self.name, "sites": sites})
        if not isinstance(layout, SitesLayout):
            # (labels that the merge cannot give: before any member works)
            self.plan_codes(layout, self.present_subjects(layout))
        results, failures = self.delegate("roast", layout, args, sites)
        if not isinstance(layout, SitesLayout):
            merged = [s for s in sites if s in self.present_sites(layout)]
            if merged:
                results["*"] = self.roast_merged(layout, args, merged)
        else:
            self.update_parent(layout)
        self.raise_failures("roast", failures)
        return results

    def compost(self, layout, args: Args):
        """
        Compost the member of each site (sites), or the merged dataset.

        Returns
        -------
        dict[str, CompostPlan] | CompostPlan
        """
        if not isinstance(layout, SitesLayout):
            return self.compost_merged(layout, args)
        sites = self.command_sites(layout, args, "compost")
        results, failures = self.delegate("compost", layout, args, sites)
        if not args.dry_run:
            self.update_parent(layout)
        self.raise_failures("compost", failures)
        return results

    def compost_merged(self, layout, args: Args):
        """Compost of a merged layout (`run_compost`, merged labels)."""
        c, f = args.compost, args.filters
        if args.sites.site or args.sites.exclude_site:
            raise UsageError(
                f"--site/--exclude-site of compost only apply to the "
                f"sites layout; {layout.root} has layout {layout.kind!r}"
            )
        # (the lock files of the members, which this command holds,
        # stay: an open file cannot be deleted on Windows)
        keep = (*c.keep, f"{SOURCE_DIR}/*/{STATE_DIR}/{LOCKS_DIR}/*")
        return run_compost(
            layout,
            sourcedata=c.sourcedata,
            nested=c.nested,
            keep=keep,
            sub=self.merged_labels(layout, args.subjects.sub),
            exclude_sub=self.merged_labels(layout, args.subjects.exclude_sub),
            ses=args.sessions.ses,
            where=f.where,
            derivatives=c.derivatives,
            trim=c.trim,
            force=c.force,
            yes=c.yes,
            dry_run=c.dry_run,
            list=c.list,
            datatype=f.datatype,
            suffix=f.suffix,
            task=f.task,
            include=f.include,
            exclude=f.exclude,
        )

    def info(self, layout=None, args: Args | None = None):
        """
        Print the sites (`info_row`); with `--site`, the info of each.
        """
        if args is not None and (args.sites.site or args.sites.exclude_site):
            sites = [
                s
                for s in self.select_sites(args.sites.site) or self.site_names
                if s not in set(self.select_sites(args.sites.exclude_site))
            ]
            results, failures = self.delegate("info", None, args, sites)
            self.raise_failures("info", failures)
            return results
        print(self.title or self.summary)
        print(
            f"  layouts: {', '.join(self.layouts)} (default: "
            f"{self.default_layout})"
        )
        rows = [self.info_header()] + [
            self.info_row(s) for s in self.site_names
        ]
        print(f"  sites ({len(rows) - 1}):")
        widths = (
            [max(len(str(r[i])) for r in rows) for i in range(len(rows[0]))]
            if rows
            else []
        )
        for row in rows:
            print(
                "    "
                + "  ".join(
                    f"{str(c):<{w}}" for c, w in zip(row, widths)
                ).rstrip()
            )
        aliases = {
            k: v
            for k, v in self.site_aliases().items()
            if k.lower() != self.member_names()[v].lower()
        }
        if aliases:
            print(
                "  aliases: "
                + ", ".join(f"{k} ({v})" for k, v in sorted(aliases.items()))
            )
        print(f"  `bx {self.name} info --site SITE`: what a site provides")

    def info_header(self) -> tuple:
        """Header of the rows of `info` (`info_row`)."""
        return ("site", "command", "summary")

    def info_row(self, site: str) -> tuple:
        """
        A row of `info`.

        Returns
        -------
        tuple[str]
            Default: site, command, summary
        """
        member = self.member(site)
        return (site, member.name, member.summary)

    # ------------------------------------------------------------------
    #   Files of the parent (sites layout)
    # ------------------------------------------------------------------
    def update_parent(self, layout) -> None:
        """
        Refresh the parent of a sites layout after a command.

        Its manifest (the sites on disk), README and merged
        `participants.tsv`/`.json` (the subjects on disk of every site,
        with `site` and `member_columns`); nothing in a merged layout.
        """
        if not isinstance(layout, SitesLayout):
            return
        for site, child in list(layout.children.items()):
            if not Path(child.root).is_dir():
                del layout.children[site]
        update_files(layout, {})
        sites = [s for s in self.site_names if s in layout.children]
        members = {s: layout.children[s] for s in sites}
        _atomic_write(
            Path(layout.root) / "README",
            self.readme(layout, members).encode("utf-8"),
        )
        table = self.merged_table(members, "participants.tsv", pristine=False)
        if table is not None:
            header, rows, sidecar = table
            path = Path(layout.root) / "participants.tsv"
            path.parent.mkdir(parents=True, exist_ok=True)
            with FileLock(path, exclusive=True):
                tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
                write_tsv(tmp, header, rows)
                os.replace(tmp, path)
            _atomic_write(
                Path(layout.root) / "participants.json",
                (json.dumps(sidecar, indent=2) + "\n").encode("utf-8"),
            )

    def readme(
        self,
        layout,
        members: Mapping[str, Layout],
        codes: Mapping[str, str] | None = None,
    ) -> str:
        """
        README of the composite (the parent, or the merged raw dataset).

        Parameters
        ----------
        layout : Layout
            The composite
        members : dict[str, Layout]
            Datasets of the sites it holds
        codes : dict[str, str], optional
            Site codes (merged layouts)

        Returns
        -------
        str
        """
        lines = [
            f"# {self.title or self.name}",
            "",
            self.summary,
            "",
            "| Site | Dataset | Subjects | License |",
            "|------|---------|----------|---------|",
        ]
        licences = []
        for site, child in members.items():
            desc = member_description(child)
            licences.append(desc.get("License", ""))
            n = len(_on_disk(child))
            lines.append(
                f"| {site} | `bx {self.member(site).name}` | "
                f"{n or '-'} | {desc.get('License', '-')} |"
            )
        lines += ["", f"License: {licence_expression(licences) or '-'}"]
        lines += self.layout_notes(layout, codes)
        return "\n".join(lines) + "\n"

    def layout_notes(self, layout, codes=None) -> list[str]:
        """Lines of the README about the layout and the site codes."""
        if isinstance(layout, SitesLayout):
            return [
                "",
                f"Each site is a BIDS dataset of its own, in "
                f"`<site>/`, made by `bx {self.name} <command> "
                f"--site <site>` or by its own command. This "
                f"folder is not a BIDS dataset: `participants.tsv` "
                f"lists the subjects of every site (column "
                f"`site`).",
            ]
        coded = {s: c for s, c in (codes or {}).items() if c}
        lines = [
            "",
            "One BIDS dataset with every site: the dataset of "
            "each site is in `sourcedata/<site>/`, and its "
            "subjects are copied here (images as hard links of "
            "the files of `sourcedata/<site>/` where the "
            "filesystem allows: edit them by writing a new "
            "file, not in place).",
        ]
        if coded:
            lines += [
                "",
                "Subject labels are those of each site, except "
                "for the sites whose labels collide with "
                "another's, which are prefixed with a site "
                "code (`sub-<code><label>`): "
                + ", ".join(f"{s} (`{c}`)" for s, c in coded.items())
                + ".",
            ]
        return lines

    def merged_table(
        self,
        members: Mapping[str, Layout],
        name: str,
        *,
        pristine: bool = True,
        codes: Mapping[str, str] | None = None,
    ) -> tuple[list, list, dict] | None:
        """
        A table of every member, with `site` and `member_columns`.

        Parameters
        ----------
        members : dict[str, Layout]
            Datasets of the sites
        name : str
            The table, relative to their raw datasets
            (`participants.tsv`, `phenotype/<x>.tsv`)
        pristine : bool
            Read the pristine copies (`<state>/orig/`: every subject of
            the member's tables), else the tables on disk
        codes : dict[str, str], optional
            Site codes of the `participant_id`s

        Returns
        -------
        header : list[str]
        rows : list[dict]
        sidecar : dict
            Data dictionary (the members', the composite's columns)
        None if no member has the table
        """
        header, rows, sidecar, owners = (
            ["participant_id", SITE_COLUMN],
            [],
            {},
            {},
        )
        extra = []
        found = False
        for site, child in members.items():
            path = Path(child.raw) / name
            source = Path(child.original(path)) if pristine else path
            if not source.is_file():
                source = path
            if not source.is_file():
                continue
            found = True
            own_header, own_rows = read_tsv(source.read_text(encoding="utf-8"))
            columns = self.member_columns(site, member_description(child))
            for column in columns:
                if column not in extra:
                    extra.append(column)
            for column in own_header:
                if column not in header and column not in extra:
                    header.append(column)
            labels = prefix_labels((codes or {}).get(site, ""))
            held = self.member_subjects(child)
            for row in own_rows:
                pid = _strip(row.get("participant_id", ""))
                if not pid:
                    continue
                full = f"sub-{labels.to_bids(pid)}"
                out = {
                    **columns,
                    **{
                        k: v
                        for k, v in row.items()
                        if v not in (None, "", "n/a")
                    },
                    "participant_id": full,
                    SITE_COLUMN: site,
                }
                if full in owners:
                    # (a label of two sites, one of them only in its
                    # table: the site that holds the subject wins)
                    index, holds = owners[full]
                    if pid in held and not holds:
                        rows[index] = out
                        owners[full] = (index, True)
                    continue
                owners[full] = (len(rows), pid in held)
                rows.append(out)
            js = path.with_suffix(".json")
            if js.is_file():
                try:
                    own = json.loads(js.read_text(encoding="utf-8"))
                except ValueError:
                    own = {}
                for column, value in (own or {}).items():
                    if column not in sidecar:
                        sidecar[column] = value
                    elif (
                        isinstance(value, dict)
                        and isinstance(sidecar[column], dict)
                        and isinstance(value.get("Levels"), dict)
                    ):
                        levels = dict(sidecar[column].get("Levels") or {})
                        levels.update(
                            {
                                k: v
                                for k, v in value["Levels"].items()
                                if k not in levels
                            }
                        )
                        sidecar[column] = {**sidecar[column], "Levels": levels}
        if not found:
            return None
        order = {site: i for i, site in enumerate(members)}
        rows.sort(key=lambda r: (order[r[SITE_COLUMN]], r["participant_id"]))
        header = [
            header[0],
            header[1],
            *[c for c in extra if c not in header],
            *header[2:],
        ]
        for row in rows:
            for column in header:
                row.setdefault(column, "n/a")
        helps = self.column_help()
        sidecar = {
            **{c: helps[c] for c in header if c in helps and c not in sidecar},
            **sidecar,
        }
        sidecar = {c: sidecar[c] for c in header if c in sidecar} | {
            c: v for c, v in sidecar.items() if c not in header
        }
        return header, rows, sidecar

    # ------------------------------------------------------------------
    #   Merged layouts
    # ------------------------------------------------------------------
    def description(self, members: Mapping[str, Layout]) -> dict:
        """
        Raw `dataset_description.json` of a merged layout.

        The members' descriptions merged: `License` the SPDX expression
        of theirs (`licence_expression`), lists joined.
        """
        descs = {s: member_description(c) for s, c in members.items()}
        out = {
            "Name": self.title or self.name,
            "BIDSVersion": BIDS_VERSION,
            "DatasetType": "raw",
            "License": licence_expression(
                d.get("License", "") for d in descs.values()
            ),
        }
        for key in (
            "Authors",
            "Funding",
            "EthicsApprovals",
            "ReferencesAndLinks",
        ):
            values = list(
                dict.fromkeys(
                    v
                    for d in descs.values()
                    for v in (d.get(key) or ())
                    if isinstance(v, str)
                )
            )
            if values:
                out[key] = values
        for key in ("Acknowledgements", "HowToAcknowledge"):
            values = [
                f"{self.member(s).name}: {d[key]}"
                for s, d in descs.items()
                if d.get(key)
            ]
            if values:
                out[key] = " ".join(values)
        out["GeneratedBy"] = [
            {
                "Name": "brainspresso",
                "Description": (
                    f"Merged by `bx {self.name} roast` from the datasets of "
                    f"its sites ({', '.join(members)}), in sourcedata/"
                ),
                "CodeURL": "https://github.com/brainspresso/brainspresso",
            }
        ]
        return {k: v for k, v in out.items() if v}

    def merged_aliases(self, command: str = "roast") -> KeyAliases | None:
        """Keys of the merged roast (`keys_for("roast")`)."""
        spec = self.keys_for(command)
        tree = spec.resolve() if spec is not None else None
        return tree if isinstance(tree, KeyAliases) else None

    def roast_merged(self, layout, args: Args, sites: list[str]):
        """
        Merge the members' datasets into the merged raw dataset.

        Parameters
        ----------
        layout : Layout
            The merged layout (study or flat)
        args : Args
        sites : list[str]
            Sites to merge (their datasets exist)

        Returns
        -------
        RoastReport
        """
        present = self.present_sites(layout)
        children = {s: self.member_layout_of(layout, s) for s in present}
        codes = self.site_codes(
            layout, self.present_subjects(layout), merged=sites
        )
        recorded = self.read_codes(layout)["merged"]
        members = {
            s: children[s]
            for s in self.site_names
            if s in children and (s in recorded or s in sites)
        }
        spec = self.keys_for("roast") or KeySpec()
        keys, exclude = spec.effective(args.keys.keys, args.keys.exclude_keys)
        aliases = self.merged_aliases()
        plan = {
            "sites": [
                {
                    "site": s,
                    "raw": str(children[s].raw),
                    "code": codes.get(s, ""),
                }
                for s in sites
            ],
            "readme": self.readme(layout, members, codes),
            "description": self.description(members),
            "tables": {},
        }
        names = {"participants.tsv"}
        for child in members.values():
            folder = Path(child.raw) / "phenotype"
            if folder.is_dir():
                names |= {f"phenotype/{p.name}" for p in folder.glob("*.tsv")}
        for name in sorted(names):
            table = self.merged_table(members, name, codes=codes)
            if table is not None:
                header, rows, sidecar = table
                plan["tables"][name] = {
                    "rows": [header]
                    + [[r.get(c, "n/a") for c in header] for r in rows],
                    "sidecar": sidecar,
                    "sources": [
                        str(Path(c.raw) / name)
                        for c in members.values()
                        if (Path(c.raw) / name).is_file()
                    ],
                }
        print("--- (merged)")
        for site in sites:
            raw = Path(children[site].raw)
            folders = unmerged(raw, source=raw == Path(children[site].root))
            if folders:
                print(
                    f"  * {site}: not merged: {', '.join(folders)} (see {raw})"
                )
        ctx = make_context(
            layout,
            aliases,
            select_keys=keys if aliases else (),
            exclude_keys=exclude if aliases else (),
            json=args.roast.sidecar_policy,
            ifexists=args.roast.if_exists,
            options={"composite": plan},
            sub=self.merged_labels(layout, args.subjects.sub, codes),
            exclude_sub=self.merged_labels(
                layout, args.subjects.exclude_sub, codes
            ),
            ses=sorted(
                s[4:] if s.startswith("ses-") else s for s in args.sessions.ses
            ),
            **args.roast_filters.filters(),
        )
        # (`base.run_roast`: the one that the roasts of the members run)
        return base.run_roast(
            with_study_readme(roast_merged), ctx, jobs=args.roast.jobs
        )


# ----------------------------------------------------------------------
#   Helpers
# ----------------------------------------------------------------------


def _user_error(error: BaseException) -> bool:
    """Whether an error is printed without a traceback (`register`)."""
    from brainspresso.datasets.register import (  # noqa: PLC0415
        USER_ERRORS,  # (register imports base: a cycle at import)
    )

    return isinstance(error, USER_ERRORS)


def _on_disk(layout) -> set[str]:
    """Subjects on disk of a dataset."""
    raw = Path(layout.raw)
    return (
        {p.name[4:] for p in raw.glob("sub-*") if p.is_dir()}
        if raw.is_dir()
        else set()
    )


def member_description(layout) -> dict:
    """A member's raw `dataset_description.json` ({} if none)."""
    try:
        out = json.loads(
            (Path(layout.raw) / DESCRIPTION).read_text(encoding="utf-8")
        )
    except (OSError, ValueError):
        return {}
    return out if isinstance(out, dict) else {}


def _merge_aliases(specs: list[KeySpec]) -> KeyAliases | None:
    """Union of flat `KeyAliases` (None if one is not)."""
    leaves, bids = set(), {}
    for spec in specs:
        tree = spec.tree
        if not isinstance(tree, KeyAliases) or tree.groups or tree.folders:
            return None
        leaves |= tree.leaves
        for key, predicate in tree.bids.items():
            if bids.setdefault(key, predicate) != predicate:
                return None
    return KeyAliases(leaves, bids=bids)


#: Top-level metadata of a raw dataset that BIDS inheritance applies to
#: the files below it (`task-rest_bold.json`, `dwi.bval`, `events.tsv`)
_INHERITED = (".json", ".bval", ".bvec", ".tsv")


def _is_sidecar(name: str) -> bool:
    """A top-level sidecar of a raw dataset (inherited by its files)."""
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    return (
        name.endswith(_INHERITED)
        and name not in TOP_LEVEL_FILES
        and not name.startswith(".")
        and bool(PureBidsPath(name).suffix)
    )


def unmerged(raw: Path, source: bool = False) -> list[str]:
    """
    Top-level folders of a member that a merge leaves out.

    Its `derivatives/`, `code/`, `stimuli/`... (not `sub-*`,
    `phenotype/`, nor, for a flat member, `sourcedata/` and its state).
    """
    if not Path(raw).is_dir():
        return []
    skip = {"phenotype", SOURCE_DIR, STATE_DIR} if source else {"phenotype"}
    return sorted(
        p.name + "/"
        for p in Path(raw).iterdir()
        if p.is_dir() and not p.name.startswith("sub-") and p.name not in skip
    )


def _member_files(raw: Path) -> tuple[list, list]:
    """Files under the subject folders, and top-level sidecars."""
    files = []
    for folder in sorted(raw.glob("sub-*")):
        if folder.is_dir():
            files += sorted(p for p in folder.rglob("*") if p.is_file())
    top = (
        sorted(p for p in raw.iterdir() if p.is_file() and _is_sidecar(p.name))
        if raw.is_dir()
        else []
    )
    return files, top


def roast_merged(ctx):
    """
    Roaster of a merged layout: the members' trees, relabelled.

    `ctx.options["composite"]` (`CompositeDataset.roast_merged`): the
    sites to merge (`raw`: their raw dataset, `code`), README,
    description and merged tables. Files under the subject folders are
    hard links of the members' files (`LinkOrCopy`: images stored once;
    a copy where links are not possible, and always for small text
    files), paths relabelled (`IntendedFor` and the `filename` of scans
    tables too, rewritten); top-level sidecars of a site go to the
    subject level of each of its subjects (BIDS inheritance would apply
    them to every site); tables are written as pristine copies (trimmed
    after the roast); members' `.bidsignore` lines are merged.
    """
    plan = ctx.options["composite"]
    raw = Path(ctx.layout.raw)
    meta = (
        ctx.aliases is None
        or "meta" not in ctx.aliases.leaves
        or ctx.wants("meta")
    )
    if meta:
        yield WriteText(plan["readme"], raw / "README", tag="meta")
        yield WriteJSON(plan["description"], raw / DESCRIPTION, tag="meta")
        for name, table in plan["tables"].items():
            yield WriteJSON(
                table["sidecar"], (raw / name).with_suffix(".json"), tag="meta"
            )
            yield table_action(
                ctx,
                raw / name,
                table["rows"],
                table["sources"],
                sidecar=table["sidecar"],
            )
    ignore = []
    for item in plan["sites"]:
        source, labels = Path(item["raw"]), prefix_labels(item["code"])
        tag = item["site"]
        files, top = _member_files(source)
        mapping = {}
        for path in files:
            rel = path.relative_to(source).as_posix()
            mapping[rel] = relabel_path(rel, labels)
        for path in files:
            rel = path.relative_to(source).as_posix()
            dst = raw / mapping[rel]
            subject = rel.split("/", 1)[0]
            local = mapping[rel].split("/", 1)[0]
            if not item["code"]:
                yield LinkOrCopy(path, dst, tag=tag)
            elif path.name.endswith("_scans.tsv"):
                text = path.read_text(encoding="utf-8")
                here = PurePosixPath(rel).parent.as_posix()
                there = PurePosixPath(mapping[rel]).parent.as_posix()
                yield WriteText(
                    relabel_scans(text, mapping, here, there), dst, tag=tag
                )
            elif path.suffix == ".json":
                try:
                    content = json.loads(path.read_text(encoding="utf-8"))
                except ValueError:
                    content = None
                fixed = (
                    relabel_intended(content, mapping, subject, local)
                    if isinstance(content, dict)
                    else content
                )
                if fixed is content:
                    yield LinkOrCopy(path, dst, tag=tag)
                else:
                    yield WriteJSON(fixed, dst, tag=tag)
            else:
                yield LinkOrCopy(path, dst, tag=tag)
        subjects = sorted({rel.split("/", 1)[0] for rel in mapping})
        for path in top:
            for subject in subjects:
                local = relabel_path(subject, labels)
                yield LinkOrCopy(
                    path, raw / local / f"{local}_{path.name}", tag=tag
                )
        bidsignore = source / ".bidsignore"
        if bidsignore.is_file():
            ignore += [
                line
                for line in bidsignore.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
    if meta and ignore:
        yield WriteText(
            "\n".join(dict.fromkeys(ignore)) + "\n",
            raw / ".bidsignore",
            tag="meta",
        )


def _union_order(sequences: Iterable[Iterable[str]]) -> list[str]:
    """
    Union of sequences, each item after those that precede it somewhere.

    The standard groups of the members (`Dataset.groups`), in one order
    that keeps the order of each.
    """
    out: list[str] = []
    for sequence in sequences:
        previous = None
        for item in sequence:
            if item not in out:
                out.insert(
                    out.index(previous) + 1 if previous in out else 0, item
                )
            previous = item
    return out
