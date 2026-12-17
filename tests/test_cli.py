"""
The command line built from `Dataset` classes (step 4).

* Every flag of the step-3 command line still exists, with the same
  names, default and choices (or more choices), except the documented
  changes (`EXCEPTIONS`, `docs/design/architecture.md` §6).
* The root help lists the catalog without importing datasets; a dataset
  help is the full help; `python -m brainspresso[.cli]` works.
"""

import importlib
import io
import json
import os
import re
import subprocess
import sys
from pathlib import Path
from typing import Annotated

import pytest
from cli_utils import bx
from cyclopts import CycloptsError, Parameter
from rich.box import ROUNDED
from rich.console import Console
from rich.panel import Panel

from brainspresso import cli
from brainspresso.bids.harvest import record_run
from brainspresso.bids.layout import (
    Layout,
    LayoutError,
    make_layout,
    parse_layout,
    resolve_layout,
)
from brainspresso.cli import app, main
from brainspresso.datasets import catalog
from brainspresso.datasets import options as opt
from brainspresso.datasets.base import Args, Dataset, KeySpec
from brainspresso.datasets.bullitt.dataset import Bullitt
from brainspresso.datasets.catalog import CATALOG, load
from brainspresso.datasets.indi.abide.i.dataset import ABIDE1
from brainspresso.datasets.indi.abide.ii.dataset import ABIDE2
from brainspresso.datasets.indi.adhd200.dataset import ADHD200
from brainspresso.datasets.indi.cobre.dataset import COBRE
from brainspresso.datasets.ixi.dataset import IXI, KEYS
from brainspresso.datasets.oasis.iii.dataset import OASIS3
from brainspresso.datasets.openneuro.dataset import OpenNeuroDataset
from brainspresso.datasets.options import (
    HarvestOptions,
    OptionGroup,
    option_group,
)
from brainspresso.datasets.register import command_names, register
from brainspresso.datasets.unc_wisconsin.dataset import UNCWisconsin
from brainspresso.errors import UsageError
from brainspresso.sources.base import LocalSource, StaticURLs
from brainspresso.utils.deps import UNAVAILABLE

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
from cli_snapshot import flags, snapshot  # noqa: E402
from make_catalog import groups, render_groups  # noqa: E402
from make_catalog import main as make_catalog  # noqa: E402

SNAPSHOT = Path(__file__).parent / "data" / "cli_flags_step3.json"
INDI = (
    "acpi",
    "fcon1000",
    "hbn",
    "mpi-lemon",
    "natview",
    "nki-rs",
    "sald",
    "simon",
    "slim",
)

# (dataset or "*", command or "*", flag) -> why it changes
EXCEPTIONS = {
    # free text checked by `Dataset.select_sites` (was a choice list);
    # default () = all sites (was the list of sites)
    ("abide1", "harvest", "--site"): "choices, default",
    ("abide2", "harvest", "--site"): "choices, default",
    ("corr", "harvest", "--site"): "choices, default",
    # default () = all discs (was the list of discs), so that a roast
    # tells named discs (a missing one is an error) from the default
    ("oasis1", "*", "--discs"): "default",
    ("oasis2", "*", "--parts"): "default",
    # ABIDE-I download-nitrc/xnat: removed (`harvest --source`)
    ("abide1", "download-nitrc", "*"): "removed",
    ("abide1", "download-xnat", "*"): "removed",
    # deprecated alias, hidden from the help (`--layout sites:<kind>`)
    ("*", "harvest", "--site-layout"): "hidden",
    # renamed `--bids/--no-bids` (hidden deprecated alias)
    ("adhd200", "harvest", "--bidsify"): "hidden",
    # `--sidecars yes|no|only`; `--json VALUE` (always a value) and
    # `--no-json`: hidden deprecated aliases
    ("*", "roast", "--json"): "hidden",
}


def _exception(ds, cmd, flag):
    for key in (
        (ds, cmd, flag),
        (ds, cmd, "*"),
        ("*", cmd, flag),
        (ds, "*", flag),
    ):
        if key in EXCEPTIONS:
            return EXCEPTIONS[key]
    return None


def _norm(value):
    """Defaults: None and [] are unset; a scalar is a list of one."""
    if value is None:
        return []
    if not isinstance(value, list):
        value = [value]
    return sorted(str(v) for v in value)


@pytest.fixture(scope="module")
def current():
    return snapshot(app)


def test_flags_superset(current):
    before = json.loads(SNAPSHOT.read_text())
    problems = []
    for ds, commands in before.items():
        for cmd, old_flags in commands.items():
            for flag, old in old_flags.items():
                if _exception(ds, cmd, flag):
                    continue
                new = current.get(ds, {}).get(cmd, {}).get(flag)
                if new is None:
                    problems.append(f"{ds} {cmd} {flag}: missing")
                    continue
                if not set(old["names"]) <= set(new["names"]):
                    problems.append(
                        f"{ds} {cmd} {flag}: names "
                        f"{old['names']} -> {new['names']}"
                    )
                if old["choices"] is not None and (
                    new["choices"] is None
                    or not set(old["choices"]) <= set(new["choices"])
                ):
                    problems.append(
                        f"{ds} {cmd} {flag}: choices "
                        f"{old['choices']} -> {new['choices']}"
                    )
                if _norm(old["default"]) != _norm(new["default"]):
                    problems.append(
                        f"{ds} {cmd} {flag}: default "
                        f"{old['default']} -> {new['default']}"
                    )
    assert not problems, "\n".join(problems)


# ----------------------------------------------------------------------
#   Root help, catalog, `python -m`
# ----------------------------------------------------------------------


def run_python(*args, **kwargs):
    return subprocess.run(
        [sys.executable, *args],
        capture_output=True,
        text=True,
        cwd=Path(__file__).parents[1],
        **kwargs,
    )


@pytest.mark.parametrize("module", ["brainspresso.cli", "brainspresso"])
def test_python_m_lists_datasets(module):
    out = run_python("-m", module, "--help")
    assert out.returncode == 0, out.stderr
    for name in CATALOG:
        assert name in out.stdout


#: Imported where a selection or a listing runs, never at startup
#: (`import brainfilter` alone takes about 110 ms, fsspec about 75 ms)
LAZY = ("brainfilter", "fsspec", "openneurofs")


def _help_imports(argv: list[str]) -> str:
    code = (
        "import sys\n"
        "from brainspresso.cli import main\n"
        f"try:\n    main({argv!r})\n"
        "except SystemExit:\n    pass\n"
        "mods = [m for m in sys.modules if m.startswith("
        "'brainspresso.datasets.') and m != 'brainspresso.datasets.catalog']\n"
        "print('MODULES', mods)\n"
        f"print('LAZY', [m for m in {LAZY!r} if m in sys.modules])\n"
    )
    out = run_python("-c", code)
    assert out.returncode == 0, out.stderr
    return out.stdout


def test_root_help_imports_no_dataset():
    out = _help_imports(["--help"])
    assert "MODULES []" in out
    # brainfilter, fsspec and openneurofs are imported where a selection
    # or a listing runs, not at startup
    assert "LAZY []" in out


def test_openneuro_help_imports_no_listing():
    out = _help_imports(["openneuro", "--help"])
    assert "LAZY []" in out, out


def test_dataset_help_is_the_long_help(capsys):
    try:
        main(["ixi", "--help"])
    except SystemExit:  # (cyclopts >= 4 exits after the help)
        pass
    out = capsys.readouterr().out
    assert "Information eXtraction from Images" in out
    assert "harvest" in out and "roast" in out


def test_catalog_up_to_date():
    assert make_catalog(check=True) == 0


def test_catalog_script_leaves_the_catalog_of_the_process(monkeypatch):
    """`make_catalog.py` makes the entries it writes loadable while it
    computes the other tables (the umbrella `prime` loads its members by
    name: an entry not yet on disk, an entry whose path changed), then
    restores the catalog of the process"""
    monkeypatch.delitem(CATALOG, "prime-ohsu")
    path, summary = CATALOG["prime-lyon"]
    monkeypatch.setitem(CATALOG, "prime-lyon", ("no.such:module", summary))
    before = dict(CATALOG)
    assert make_catalog(check=True) == 0
    assert CATALOG == before


def test_catalog_summaries():
    for name, (_, summary) in CATALOG.items():
        assert load(name).summary == summary


@pytest.mark.parametrize("name", sorted(CATALOG))
def test_catalog_name_resolves_and_has_help(name, capsys):
    """Every catalog import path resolves; `bx <name> --help` works."""
    module, _, attr = CATALOG[name][0].partition(":")
    assert module.startswith("brainspresso.datasets.")
    assert module == module.lower()  # PEP 8 package names
    assert hasattr(importlib.import_module(module), attr)
    dataset = load(name)
    assert dataset.name == name
    try:
        main([name, "--help"])
    except SystemExit as e:  # (cyclopts >= 4 exits after the help)
        assert not e.code, e.code
    out = capsys.readouterr()
    assert "unavailable" not in out.err, out.err
    for command in command_names(dataset):
        assert command in out.out


# INDI sharing category (`fcon_1000.projects.nitrc.org/indi/<category>/`)
INDI_CATEGORIES = {
    "abide1": "retro",
    "abide2": "retro",
    "adhd200": "retro",
    "cobre": "retro",
    "corr": "retro",
    "mpi-lemon": "retro",
    "natview": "retro",
    "sald": "retro",
    "simon": "retro",
    "slim": "retro",
    "hbn": "pro",
    "nki-rs": "enhanced",
    "fcon1000": "fcp",
}


def test_indi_category(capsys):
    for name in CATALOG:
        assert load(name).indi_category == INDI_CATEGORIES.get(name), name
    try:
        main(["abide1", "info"])
    except SystemExit as e:
        assert not e.code, e.code
    assert "  INDI category: retro\n" in capsys.readouterr().out


def test_broken_dataset(monkeypatch, capsys):
    monkeypatch.setitem(
        catalog.CATALOG,
        "broken",
        ("brainspresso.datasets.nowhere:X", "Broken"),
    )
    with pytest.raises(SystemExit) as e:
        cli.main(["broken", "harvest", "--sub", "1"])
    assert e.value.code == 1
    assert "dataset broken is unavailable" in capsys.readouterr().err


# ----------------------------------------------------------------------
#   A toy dataset
# ----------------------------------------------------------------------


def _toy():

    @option_group("Toy", 50)
    class ToyOptions(OptionGroup):
        """`--colour`."""

        colour: Annotated[str, Parameter(help="A colour")] = "red"

        def source_options(self, dataset):
            return {"colour": self.colour}

    class Toy(Dataset):
        name = "toy"
        folder = "Toy"
        help = "Toy dataset\n\nFor tests."
        keys = KeySpec(None, ("raw", "meta"), ("raw", "meta"))
        subject_width = 3
        credentials = "token"
        requires = {"roast": ("no_such_module_xyz",)}
        extra = "toy"
        option_defaults = {"harvest": {"jobs": 3}}
        roaster = staticmethod(lambda ctx: iter(()))

        def sources(self, args=None):
            return {
                "urls": StaticURLs({"raw": []}, name="urls"),
                "local": LocalSource(provides={"meta"}, name="local"),
            }

        def options(self, command):
            return {"toy": ToyOptions} if command == "harvest" else {}

        def cli(self, app):
            @app.command(name="hello")
            def hello():
                """Say hello."""
                print("hello")

    return Toy


def test_toy_commands():
    app = register(_toy())
    assert {"harvest", "roast", "compost", "info", "hello"} <= set(
        app._commands
    )
    assert any(u.command == "toy roast" for u in UNAVAILABLE)
    harvest = snapshot_of(app, "harvest")
    assert harvest["--keys"]["choices"] == ["meta", "raw"]
    assert harvest["--source"]["choices"] == ["local", "urls"]
    assert harvest["--jobs"]["default"] == 3
    assert harvest["--colour"]["default"] == "red"
    assert "--token" in harvest and "--user" not in harvest
    assert "--site" not in harvest


def snapshot_of(app, command):
    return flags(app[command])


def test_toy_args_and_labels():
    toy = _toy()()
    args = Args.of(toy, "harvest")
    assert args.harvest.jobs == 3 and args.extras["toy"].colour == "red"
    assert toy.source_options(args)["colour"] == "red"
    assert toy.labels(["2", "sub-012", "0:3"]) == {"000", "001", "002", "012"}
    # no width: verbatim (zero-padded labels kept)
    assert OpenNeuroDataset().labels(["0005", "sub-07", "1:3"]) == {
        "0005",
        "07",
        "1:3",
    }


def test_toy_dry_run_creates_nothing(tmp_path):
    toy = _toy()()
    toy.execute("harvest", path=tmp_path, harvest=HarvestOptions(dry_run=True))
    assert not any(tmp_path.iterdir())


def test_toy_stub(capsys):
    app = register(_toy())
    with pytest.raises(SystemExit) as e:
        app(["roast", "--keys", "raw"])
    assert e.value.code == 1
    assert "pip install 'brainspresso[toy]'" in capsys.readouterr().err


def test_user_errors(tmp_path, capsys):
    app = register(_toy())
    log = tmp_path / "log.txt"
    with pytest.raises(SystemExit):
        app(["compost", str(tmp_path), "--log", str(log), "--yes"])
    err = capsys.readouterr().err
    assert "Dataset folder not found" in err and "Traceback" not in err
    assert "Traceback" in log.read_text()


def test_layout_values():
    assert parse_layout(None) == (None, None)
    assert parse_layout("study") == ("study", None)
    assert parse_layout("sites") == ("sites", None)
    assert parse_layout("sites:flat") == ("sites", "flat")
    for bad in ("sites:sites", "flat:study", "tree"):
        with pytest.raises(LayoutError):
            parse_layout(bad)


def test_sites_layout_only_for_multisite(tmp_path, capsys):
    with pytest.raises(SystemExit) as e:
        main(["ixi", "compost", str(tmp_path), "--layout", "sites"])
    assert e.value.code


# ----------------------------------------------------------------------
#   Every dataset option reaches a source
# ----------------------------------------------------------------------


def test_source_options_are_accepted():
    problems = []
    for name in CATALOG:
        ds = load(name)
        if type(ds).harvest is not type(ds).__mro__[-2].harvest:
            continue  # own harvest (INDI, OpenNeuro)
        args = Args.of(ds, "harvest")
        groups = ds.groups("harvest")
        options = {}
        for group in ("sites", "login", "token"):
            if group in groups:
                options.update(getattr(args, group).source_options(ds))
        for group in args.extras.values():
            options.update(group.source_options(ds))
        sources = ds.sources(args).values()
        for key in options:
            if not any(s._is_option(key) for s in sources):
                problems.append(f"{name}: {key}")
    assert not problems, problems


def test_compost_zero_padded_labels(tmp_path):
    root = tmp_path / "ds"
    for sub in ("sub-0005", "sub-5"):
        (root / sub / "anat").mkdir(parents=True)
        (root / sub / "anat" / f"{sub}_T1w.nii.gz").write_bytes(b"x")
    (root / "dataset_description.json").write_text(
        '{"Name": "x", "BIDSVersion": "1.10.0"}'
    )
    bx(
        "openneuro",
        "compost",
        "ds000001",
        "--out",
        root,
        "--exclude-sub",
        "0005",
        "--yes",
    )
    assert not (root / "sub-0005").exists()
    assert (root / "sub-5").exists()


def test_bad_option_creates_nothing(tmp_path, capsys):
    with pytest.raises(SystemExit) as e:
        main(["oasis3", "roast", str(tmp_path), "--keys", "nosuchkey"])
    assert e.value.code == 1
    assert "Unknown key 'nosuchkey'" in capsys.readouterr().err
    assert not any(tmp_path.iterdir())


# ----------------------------------------------------------------------
#   Review of PR #19
# ----------------------------------------------------------------------


def _bids(root, subs=("sub-0005", "sub-5")):
    for sub in subs:
        (root / sub / "anat").mkdir(parents=True)
        (root / sub / "anat" / f"{sub}_T1w.nii.gz").write_bytes(b"x")
    (root / "dataset_description.json").write_text(
        '{"Name": "x", "BIDSVersion": "1.10.0"}'
    )
    return root


def test_commands_return_nothing(tmp_path, capsys):
    # cyclopts >= 4 prints what a command returns; the console script of
    # cyclopts 3 (`sys.exit(main())`) would print it and exit 1
    root = _bids(tmp_path / "ds")
    out = run_python(
        "-c",
        (
            "import sys\nfrom brainspresso.cli import main\n"
            f"sys.exit(main(['openneuro', 'compost', 'ds1', '--out', "
            f"{str(root)!r}, '--exclude-sub', '0005', '--dry-run']))\n"
        ),
    )
    assert out.returncode == 0, out.stderr
    assert "CompostPlan(" not in out.stdout + out.stderr
    try:
        assert (
            main(
                [
                    "openneuro",
                    "compost",
                    "ds1",
                    "--out",
                    str(root),
                    "--exclude-sub",
                    "0005",
                    "--dry-run",
                ]
            )
            is None
        )
    except SystemExit as e:  # (cyclopts >= 4 exits after a command)
        assert not e.code
    assert "CompostPlan(" not in capsys.readouterr().out


def test_ignore_runs_is_not_force(tmp_path, capsys):
    root = _bids(tmp_path / "ds")
    runs = root / ".brainspresso" / "runs"
    runs.mkdir(parents=True)
    (runs / "elsewhere-12.json").write_text(
        json.dumps({"command": "harvest", "host": "elsewhere", "pid": 12})
    )
    args = [
        "openneuro",
        "compost",
        "ds1",
        "--out",
        str(root),
        "--exclude-sub",
        "0005",
        "--yes",
    ]
    with pytest.raises(SystemExit):
        main([*args, "--force"])
    assert "--ignore-runs" in capsys.readouterr().err
    assert (root / "sub-0005").exists()
    bx(*args, "--ignore-runs")
    assert not (root / "sub-0005").exists()


def test_roast_bad_options_create_nothing(tmp_path, capsys):
    # an invalid subject range (no dataset takes subject numbers any
    # more: `legacy_subjects` went with the ABIDE-II port)
    (tmp_path / "ABIDE-2").mkdir()
    with pytest.raises(SystemExit):
        main(["abide2", "roast", str(tmp_path), "--sub", "a:b"])
    assert "not numbers" in capsys.readouterr().err
    assert not any((tmp_path / "ABIDE-2").iterdir())
    # a missing dataset
    with pytest.raises(SystemExit):
        main(["oasis2", "roast", str(tmp_path)])
    assert "harvest it first" in capsys.readouterr().err
    assert not (tmp_path / "OASIS-2").exists()


def test_key_trees(capsys):
    spec = Bullitt().keys_for("harvest")
    assert "phantoms" in spec.all_choices() and "all" in spec.all_choices()
    with pytest.raises(UsageError, match="Unknown keys"):
        spec.check(["nosuchkey"])
    with pytest.raises(SystemExit) as e:
        main(["bullitt", "harvest", "--keys", "nosuchkey"])
    assert e.value.code
    try:
        main(["bullitt", "harvest", "--help"])
    except SystemExit:
        pass
    out = capsys.readouterr().out
    assert "Keys (a group selects" in out and "phantoms" in out


def test_key_spec_effective():
    roast = IXI().keys_for("roast")
    assert roast.effective(KEYS) == ((), ("trace",))
    assert roast.effective((), ["T2w"]) == ((), ("T2w", "trace"))
    assert roast.effective(KEYS, ["T2w"]) == ((), ("T2w", "trace"))
    assert roast.effective(["T1w", "trace"]) == (("T1w", "trace"), ())
    assert roast.effective([*KEYS, "trace"]) == ((), ())
    assert IXI().keys_for("harvest").effective(KEYS, ["dwi"]) == ((), ("dwi",))
    unc = UNCWisconsin().keys_for("harvest")
    assert unc.effective(("raw", "meta")) == (("raw", "meta"), ())
    assert unc.effective(("raw", "meta"), ["dwi"]) == (
        ("raw", "meta"),
        ("dwi",),
    )


@pytest.mark.parametrize(
    "flags,value",
    [
        ([], True),
        (["--no-bids"], False),
        (["--no-bidsify"], False),
        (["--bidsify"], True),
    ],
)
def test_adhd200_bids_flag(tmp_path, monkeypatch, caplog, flags, value):
    seen = {}

    def harvest(self, layout, args):
        seen.update(self.source_options(args))

    monkeypatch.setattr(ADHD200, "harvest", harvest)
    app = register(ADHD200())
    try:
        app(["harvest", str(tmp_path), "--dry-run", *flags])
    except SystemExit as e:
        assert not e.code
    assert seen["bidsify"] is value
    if "bidsify" in "".join(flags):
        assert "--bidsify/--no-bidsify is deprecated" in caplog.text


# ----------------------------------------------------------------------
#   Review of the fix commit (round 3)
# ----------------------------------------------------------------------


def test_group_defaults_cover_all():
    # ("all",) and groups that cover every key count as "no --keys"
    abide = ABIDE1().keys_for("harvest")
    # (excluding `fs` excludes its add-on `fs-all`; the QA, off, is
    # excluded unless named)
    assert abide.effective(("all",), ["fs"]) == (
        (),
        ("fs", "qa-man", "qa-pcp", "fs-all"),
    )
    adhd = ADHD200().keys_for("harvest")
    assert adhd.effective(("all",), ["mriqc"]) == ((), ("mriqc",))
    # Bullitt's default leaves `phantoms` out: it stays a selection
    bullitt = Bullitt().keys_for("harvest")
    assert bullitt.effective(bullitt.default) == (bullitt.default, ())
    assert bullitt.leaves(["raw"]) == {
        "flash",
        "mprage",
        "T2w",
        "angio",
        "dwi",
    }


def test_abide1_fs_keys_are_siblings():
    # `fs` converts the files that BIDS describes, `fs-all` every file:
    # siblings in the roast keys (`KeyAliases` expands a group to its
    # leaves, so `fs` could not be told from `fs-all` as their group)
    keys = ABIDE1().keys_for("roast").resolve()
    fs = keys.selection(["fs"])
    assert fs.wants("fs") and not fs.wants("fs-all")
    assert keys.selection(["fs-all"]).wants("fs-all")
    meta = keys.selection(["meta", "anat"])
    assert {meta.wants(k) for k in ("meta", "pheno", "T1w")} == {True}
    assert not meta.wants("rest") and not meta.wants("fs")
    assert not keys.selection(["pheno"]).wants("meta")
    derivatives = keys.selection(exclude_keys=["fs-all"])
    assert derivatives.wants("fs") and not derivatives.wants("fs-all")


def test_unnamed_key_group():
    spec = OASIS3().keys_for("harvest")
    assert "" not in spec.all_choices()
    assert "fmap" in spec.all_choices() and "dwi" in spec.all_choices()
    assert "* \n" not in OASIS3().key_help("harvest") + "\n"
    assert "  * fmap" in OASIS3().key_help("harvest")


def test_bad_subject_range(tmp_path, capsys):
    with pytest.raises(UsageError, match="not numbers"):
        IXI().labels(["a:b"])
    with pytest.raises(SystemExit) as e:
        main(["ixi", "roast", str(tmp_path), "--sub", "a:b"])
    assert e.value.code == 1
    assert "not numbers" in capsys.readouterr().err


def test_abide_two_exclude_keys(tmp_path):
    # (engine) two excluded keys select the rest
    for dataset, excluded, kept in (
        (ABIDE1, ["T1w", "rest"], "meta"),
        (ABIDE2, ["dti", "rest"], "T1w"),
    ):
        selection = (
            dataset()
            .keys_for("roast")
            .resolve()
            .selection(exclude_keys=excluded)
        )
        assert not any(selection.wants(k) for k in excluded)
        assert selection.wants(kept) and selection.wants("pheno")


def test_abide_roast_help_notes(capsys):
    for ds, note in (
        ("abide1", "--source xnat"),
        ("abide2", "is not roasted"),
    ):
        try:
            main([ds, "roast", "--help"])
        except SystemExit:
            pass
        assert note in capsys.readouterr().out


def test_roast_help_has_the_engine_key_texts(capsys):
    # every roast is on the engine: `--keys`/`--exclude-keys` carry the
    # engine help texts (`KeyOptions.helps`)
    try:
        main(["cobre", "roast", "--help"])
    except SystemExit:
        pass
    out = capsys.readouterr().out
    assert "Only these keys" in out and "Not these keys." in out


def test_lock_states_parent_first(tmp_path):
    # the parent (one dataset per site), shared, before the site (listed
    # or not); a whole parent: itself, then its sites
    root = tmp_path / "DS"
    sites = make_layout("sites", root, child_kind="study")
    sites.child("A")
    record_run(sites.child("A"), "harvest")
    record_run(sites, "harvest")
    for name in ("A", "NEW"):
        site = make_layout("study", root / name)
        assert Dataset.lock_states(site) == (
            [root / ".brainspresso"],
            [root / name / ".brainspresso"],
        )
    found = Layout.detect(root)
    assert Dataset.lock_states(found) == (
        [],
        [root / ".brainspresso", root / "A" / ".brainspresso"],
    )
    # not a site
    assert Dataset.lock_states(make_layout("flat", tmp_path / "X")) == (
        [],
        [tmp_path / "X" / ".brainspresso"],
    )


@pytest.mark.skipif(
    sys.platform == "win32", reason=("Windows file names cannot contain ':'")
)
def test_subject_file_with_colon(tmp_path):
    subs = tmp_path / "a:b.txt"
    subs.write_text("2\n12\n")
    assert IXI().labels([str(subs)]) == {"002", "012"}


# ----------------------------------------------------------------------
#   Roast --sidecars (`--json VALUE`, `--no-json`: deprecated aliases)
# ----------------------------------------------------------------------


def _roast(tmp_path, *tokens, dataset=IXI):
    """`Args` of `bx <dataset> roast <tokens>` (parsed, nothing runs)."""
    app = register(dataset())
    _, bound, _ = app.parse_args(
        ["roast", str(tmp_path), *tokens],
        exit_on_error=False,
        print_error=False,
    )
    groups = {
        k: v
        for k, v in bound.arguments.items()
        if k not in ("path", "out") and v is not None
    }
    return Args.of(dataset(), "roast", **groups)


#: tokens -> policy of the roasters, and the old `--json` that meant it
SIDECARS = [
    ([], "yes", []),
    (["--sidecars", "yes"], "yes", ["--json", "yes"]),
    (["--sidecars", "no"], "no", ["--json", "no"]),
    (["--sidecars", "only"], "only", ["--json", "only"]),
    (["--json", "yes"], "yes", ["--json", "yes"]),
    (["--json", "no"], "no", ["--json", "no"]),
    (["--json", "only"], "only", ["--json", "only"]),
    (["--no-json"], "no", ["--no-json"]),
    (["--json", "no", "--sidecars", "no"], "no", ["--json", "no"]),
    (["--json", "only", "--sidecars", "only"], "only", ["--json", "only"]),
    (["--no-json", "--sidecars", "no"], "no", ["--no-json"]),
    (["--json", "no", "--no-json"], "no", ["--no-json"]),
]

#: the old `--json` forms -> their policy (step 3: `Literal | bool`)
OLD_JSON = {
    ("--json", "yes"): "yes",
    ("--json", "no"): "no",
    ("--json", "only"): "only",
    ("--no-json",): "no",
    (): "yes",
}


@pytest.mark.parametrize("tokens,policy,old", SIDECARS)
def test_sidecars(tmp_path, tokens, policy, old):
    args = _roast(tmp_path, *tokens)
    assert args.roast.sidecar_policy == policy
    # the policy of the old `--json` that meant the same
    assert OLD_JSON[tuple(old)] == policy


@pytest.mark.parametrize(
    "tokens",
    [
        ["--json", "yes", "--sidecars", "no"],
        ["--json", "only", "--sidecars", "no"],
        ["--json", "no", "--sidecars", "only"],
        ["--no-json", "--sidecars", "only"],
        ["--no-json", "--sidecars", "yes"],
        ["--json", "only", "--no-json"],
        ["--json", "yes", "--no-json"],
    ],
)
def test_sidecars_conflict(tmp_path, tokens):
    args = _roast(tmp_path, *tokens)
    with pytest.raises(UsageError, match="contradict"):
        args.roast.sidecar_policy
    # checked before anything is written
    with pytest.raises(UsageError):
        IXI().check("roast", args)


@pytest.mark.parametrize(
    "tokens",
    [
        ["--sidecars"],
        ["--sidecars", "maybe"],
        ["--json"],
        ["--json", "maybe"],
        ["--no-sidecars"],
        ["--sidecars-only"],
        ["--no-no-json"],
    ],
)
def test_sidecars_bad(tmp_path, tokens):
    with pytest.raises(CycloptsError):
        _roast(tmp_path, *tokens)


def test_json_aliases_are_deprecated(tmp_path, caplog):
    args = _roast(tmp_path, "--json", "only")
    assert args.roast.sidecar_policy == "only"
    assert args.roast.sidecar_policy == "only"
    assert caplog.text.count("--json is deprecated: use --sidecars") == 1
    args = _roast(tmp_path, "--no-json")
    assert args.roast.sidecar_policy == "no"
    assert caplog.text.count("--no-json is deprecated: use --sidecars no") == 1
    snapshot = snapshot_of(register(IXI()), "roast")
    assert "--json" not in snapshot and "--no-json" not in snapshot
    assert snapshot["--sidecars"]["names"] == ["--sidecars"]
    assert sorted(snapshot["--sidecars"]["choices"]) == ["no", "only", "yes"]


@pytest.mark.parametrize(
    "name,dataset",
    [
        ("cobre", COBRE),
        ("abide1", ABIDE1),
        ("abide2", ABIDE2),
        ("bullitt", Bullitt),
        ("oasis3", OASIS3),
    ],
)
def test_sidecars_of_every_roast(tmp_path, name, dataset):
    # legacy roasters (`json=args.roast.sidecar_policy`) and the engine
    for tokens, policy in (
        (["--sidecars", "only"], "only"),
        (["--no-json"], "no"),
    ):
        assert (
            _roast(tmp_path, *tokens, dataset=dataset).roast.sidecar_policy
            == policy
        )


# ----------------------------------------------------------------------
#   --lock-wait (`--wait SECONDS`: deprecated on harvest and compost)
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "command,group",
    [
        ("harvest", "harvest"),
        ("roast", "roast"),
        ("compost", "compost"),
    ],
)
def test_lock_wait(tmp_path, command, group):
    app = register(IXI())
    _, bound, _ = app.parse_args(
        [command, str(tmp_path), "--lock-wait", "2.5"],
        exit_on_error=False,
        print_error=False,
    )
    args = Args.of(IXI(), command, **{group: bound.arguments[group]})
    assert args.lock_wait == 2.5


@pytest.mark.parametrize("command", ["harvest", "compost"])
def test_wait_is_a_deprecated_alias(tmp_path, caplog, command):
    app = register(IXI())
    _, bound, _ = app.parse_args(
        [command, str(tmp_path), "--wait", "3"],
        exit_on_error=False,
        print_error=False,
    )
    args = Args.of(IXI(), command, **{command: bound.arguments[command]})
    assert args.lock_wait == 3
    assert args.lock_wait == 3
    assert caplog.text.count("--wait is deprecated: use --lock-wait") == 1
    assert "--wait" not in snapshot_of(app, command)  # hidden


def test_roast_has_no_wait(tmp_path):
    # reserved for the execution flag `--wait/--detach` (grind, §7)
    app = register(IXI())
    with pytest.raises(CycloptsError):
        app.parse_args(
            ["roast", str(tmp_path), "--wait", "3"],
            exit_on_error=False,
            print_error=False,
        )


@pytest.mark.parametrize("command", ["harvest", "compost"])
@pytest.mark.parametrize(
    "tokens,expected",
    [
        (["--wait", "3", "--lock-wait", "3"], 3),
        (["--wait", "3", "--lock-wait", "4"], None),
        (["--wait", "0", "--lock-wait", "4"], None),
    ],
)
def test_wait_and_lock_wait(tmp_path, command, tokens, expected):
    app = register(IXI())
    _, bound, _ = app.parse_args(
        [command, str(tmp_path), *tokens],
        exit_on_error=False,
        print_error=False,
    )
    args = Args.of(IXI(), command, **{command: bound.arguments[command]})
    if expected is None:
        with pytest.raises(UsageError, match="contradict"):
            IXI().check(command, args)
    else:
        assert args.lock_wait == expected


def test_roast_wait_suggests_lock_wait(tmp_path):
    with pytest.raises(CycloptsError, match="--lock-wait"):
        register(IXI()).parse_args(
            ["roast", str(tmp_path), "--wait", "3"],
            exit_on_error=False,
            print_error=False,
        )


# ----------------------------------------------------------------------
#   Selection options named after the BIDS entities
# ----------------------------------------------------------------------

#: old plural name -> BIDS entity name (no deprecated alias is kept)
RENAMED = {
    "--" + old: "--" + new
    for old, new in (
        ("subs", "sub"),
        ("exclude-subs", "exclude-sub"),
        ("sessions", "ses"),
        ("sites", "site"),
        ("exclude-sites", "exclude-site"),
        ("datatypes", "datatype"),
        ("suffixes", "suffix"),
        ("tasks", "task"),
    )
}


def test_selection_flags_renamed(current):
    """No old name anywhere; each new name has its `--empty-` negation"""
    seen = set()
    for ds, commands in current.items():
        for cmd, cmd_flags in commands.items():
            names = {n for f in cmd_flags.values() for n in f["names"]}
            for old, new in RENAMED.items():
                assert old not in names, (ds, cmd, old)
                assert "--empty-" + old[2:] not in names, (ds, cmd, old)
                if new in cmd_flags:
                    seen.add(new)
                    assert "--empty-" + new[2:] in cmd_flags[new]["names"]
    assert seen == set(RENAMED.values())


def test_old_selection_flags_refused(tmp_path):
    app = register(IXI())
    for old in ("--sub", "--exclude-sub"):
        old += "s"
        with pytest.raises(CycloptsError):
            app.parse_args(
                ["harvest", str(tmp_path), old, "2"],
                exit_on_error=False,
                print_error=False,
            )
    _, bound, _ = app.parse_args(
        ["harvest", str(tmp_path), "--sub", "2", "--exclude-sub", "3"],
        exit_on_error=False,
        print_error=False,
    )
    subjects = bound.arguments["subjects"]
    assert (subjects.sub, subjects.exclude_sub) == (("2",), ("3",))


def test_dataset_selection_bids_names():
    """`Dataset.selection` takes the names of the command line"""
    sel = IXI().selection(
        sub=["2"],
        exclude_sub=["sub-012"],
        ses=["ses-1"],
        datatype=["anat"],
        suffix=["T1w"],
        task=["rest"],
        include=["sub-*/anat/*"],
    )
    assert (sel.sub, sel.exclude_sub, sel.ses) == ({"002"}, {"012"}, {"1"})
    assert (sel.datatype, sel.suffix, sel.task) == (
        {"anat"},
        {"T1w"},
        {"rest"},
    )
    assert list(sel.include) == ["sub-*/anat/*"]
    assert IXI().selection() is None
    with pytest.raises(TypeError, match=r"'datatypes' \(use 'datatype'\)"):
        IXI().selection(datatypes=["anat"])


# ----------------------------------------------------------------------
#   Help panels (`Dataset.help_group`, `catalog.GROUPS`)
# ----------------------------------------------------------------------


class _Collection(Dataset):
    name = "prime-toy"
    folder = "PRIME-DE/toy"
    help = "A toy PRIME-DE collection"
    help_group = "PRIME-DE collections"


#: Top border of a help panel, whatever its box: rich draws "╭─ Title ─╮",
#: "┌─ Title ─┐" on legacy Windows consoles (`rich.box.substitute`), or
#: "+- Title -+" on ASCII-only ones
_PANEL_TOP = re.compile(r"^(\S)(\S) (.+?) \2+\S$")


def _panels(text: str) -> dict[str, str]:
    """`{title: body}` of the panels of a help."""
    out, title = {}, None
    for line in text.splitlines():
        top = _PANEL_TOP.match(line.rstrip())
        if top:
            title = top.group(3)
            out[title] = ""
        elif title is not None:
            out[title] += line + "\n"
    return out


class _Encoded(io.StringIO):
    """A text file of an encoding (rich draws ASCII boxes if not UTF)."""

    def __init__(self, encoding):
        super().__init__()
        self._encoding = encoding

    @property
    def encoding(self):
        return self._encoding


@pytest.mark.parametrize("legacy_windows", [False, True])
@pytest.mark.parametrize("encoding", ["utf-8", "cp1252"])
def test_panels_of_any_box(legacy_windows, encoding):
    """`_panels` reads the boxes of every platform (rich substitutes)."""
    console = Console(
        file=_Encoded(encoding),
        width=40,
        legacy_windows=legacy_windows,
        force_terminal=False,
    )
    for title, body in (("Origins", "ixi"), ("PRIME-DE collections", "x")):
        console.print(
            Panel(body, title=title, title_align="left", box=ROUNDED)
        )
    text = console.file.getvalue()
    assert set(_panels(text)) == {"Origins", "PRIME-DE collections"}, text
    assert "ixi" in _panels(text)["Origins"]


def test_help_groups_of_the_catalog():
    assert Dataset.help_group == catalog.DEFAULT_GROUP == "Origins"
    for name in CATALOG:
        group = load(name).help_group
        assert catalog.GROUPS.get(name, catalog.DEFAULT_GROUP) == group
    assert groups() == catalog.GROUPS
    text = render_groups({"prime-toy": _Collection.help_group})
    assert text == '    "prime-toy": "PRIME-DE collections",\n'


def test_root_help_panels(monkeypatch, capsys):
    monkeypatch.setitem(
        catalog.CATALOG,
        "prime-toy",
        ("brainspresso.datasets.nowhere:X", "Toy PRIME"),
    )
    monkeypatch.setitem(catalog.GROUPS, "prime-toy", _Collection.help_group)
    try:
        main(["--help"])
    except SystemExit:  # (cyclopts >= 4 exits after the help)
        pass
    panels = _panels(capsys.readouterr().out)
    assert "prime-toy" in panels["PRIME-DE collections"]
    assert "prime-toy" not in panels["Origins"]
    assert "ixi" in panels["Origins"]
    # registered (the dataset that runs): the same panel
    monkeypatch.setattr(cli, "load", lambda name: _Collection())
    app = cli.build_app("prime-toy")
    assert [getattr(g, "name", g) for g in app["prime-toy"].group] == [
        "PRIME-DE collections"
    ]
    assert [getattr(g, "name", g) for g in app["ixi"].group] == ["Origins"]


# ----------------------------------------------------------------------
#   Per-dataset default layout (`Dataset.default_layout`)
# ----------------------------------------------------------------------


@pytest.fixture
def flat_ixi(monkeypatch, tmp_path):
    """IXI with a default layout "flat"; harvest records its layout."""
    monkeypatch.setenv("BRAINSPRESSO_CONFIG_HOME", str(tmp_path / "home"))
    for var in list(os.environ):
        if var.startswith("BRAINSPRESSO_OPT_"):
            monkeypatch.delenv(var)
    monkeypatch.setattr(IXI, "default_layout", "flat")
    seen = []
    monkeypatch.setattr(
        IXI, "harvest", lambda self, layout, args: seen.append(layout.kind)
    )
    return seen


def test_default_layout_precedence(flat_ixi, tmp_path, monkeypatch):
    """CLI > env > config files > dataset default > "study"."""

    def kind(name, *tokens):
        bx("ixi", "harvest", "--out", tmp_path / name, *tokens)
        return flat_ixi[-1]

    assert kind("default") == "flat"  # dataset default
    home = tmp_path / "home"
    home.mkdir()
    (home / "config.toml").write_text("[ixi.harvest]\nlayout = 'study'\n")
    assert kind("config") == "study"  # config file
    (home / "config.toml").write_text("[harvest]\nlayout = 'flat'\n")
    monkeypatch.setenv("BRAINSPRESSO_OPT_LAYOUT", "study")
    assert kind("env") == "study"  # env > config
    monkeypatch.setenv("BRAINSPRESSO_OPT_LAYOUT", "flat")
    assert kind("cli", "--layout", "study") == "study"  # CLI > env
    # an existing dataset keeps its detected layout
    monkeypatch.delenv("BRAINSPRESSO_OPT_LAYOUT")
    (home / "config.toml").unlink()
    (tmp_path / "existing" / "rawbids").mkdir(parents=True)
    assert kind("existing") == "study"
    # without a dataset default: "study"
    monkeypatch.setattr(IXI, "default_layout", None)
    assert kind("global") == "study"


def test_default_layout_python_api(flat_ixi, tmp_path):
    IXI().execute("harvest", out=tmp_path / "a")
    assert flat_ixi == ["flat"]
    IXI().execute(
        "harvest", out=tmp_path / "b", layout=opt.LayoutOptions(layout="study")
    )
    assert flat_ixi == ["flat", "study"]
    assert IXI().layout(tmp_path / "c").kind == "flat"
    assert IXI().layout(tmp_path / "c", "study").kind == "study"


def test_default_layout_of_sites(tmp_path):
    layout = resolve_layout(tmp_path / "a", None, default="sites:flat")
    assert layout.kind == "sites" and layout.child_kind == "flat"
    layout = resolve_layout(tmp_path / "b", None, default="sites")
    assert layout.kind == "sites" and layout.child_kind == "study"
    assert (
        resolve_layout(tmp_path / "c", "flat", default="sites").kind == "flat"
    )
    (tmp_path / "d" / "sub-01").mkdir(parents=True)  # existing: flat
    assert resolve_layout(tmp_path / "d", None, default="sites").kind == "flat"


def test_default_layout_help_and_info(flat_ixi, capsys):
    app = register(IXI())
    try:
        app(["harvest", "--help"])
    except SystemExit:  # (cyclopts >= 4 exits after the help)
        pass
    out = " ".join(capsys.readouterr().out.split())
    assert 'else "flat"' in out.replace("│ ", "")
    bx("ixi", "info")
    assert "  default layout: flat\n" in capsys.readouterr().out
    for name in CATALOG:
        dataset = load(name)
        assert dataset.default_layout in (None, *dataset.layouts), name


def test_registered_dataset_uses_its_own_help_group(monkeypatch):
    """A loaded dataset's own `help_group`, even if `GROUPS` lacks it."""
    assert [getattr(g, "name", g) for g in register(_Collection()).group] == [
        "PRIME-DE collections"
    ]
    monkeypatch.setitem(
        catalog.CATALOG,
        "prime-toy",
        ("brainspresso.datasets.nowhere:X", "Toy PRIME"),
    )
    assert "prime-toy" not in catalog.GROUPS
    monkeypatch.setattr(cli, "load", lambda name: _Collection())
    app = cli.build_app("prime-toy")
    assert [getattr(g, "name", g) for g in app["prime-toy"].group] == [
        "PRIME-DE collections"
    ]
    # the unloaded placeholder: from the catalog (default panel)
    app = cli.build_app("ixi")
    assert [getattr(g, "name", g) for g in app["prime-toy"].group] == [
        "Origins"
    ]


def test_site_layout_with_a_sites_default(monkeypatch):
    """`--site-layout X` alone is `sites:X` if the default is sites."""
    nki = load("nki-rs")
    with pytest.raises(UsageError, match="requires --layout sites"):
        opt.LayoutOptions(site_layout="flat").value(nki)
    monkeypatch.setattr(type(nki), "default_layout", "sites")
    assert opt.LayoutOptions(site_layout="flat").value(nki) == "sites:flat"
    assert (
        opt.LayoutOptions(layout="sites", site_layout="flat").value(nki)
        == "sites:flat"
    )
    with pytest.raises(UsageError, match="requires --layout sites"):
        opt.LayoutOptions(layout="study", site_layout="flat").value(nki)


def test_default_layout_must_be_a_layout(monkeypatch, tmp_path):
    with pytest.raises(TypeError, match="not one of its layouts"):

        class Bad(Dataset):
            name = "bad"
            default_layout = "sites"

    # (set after the class body: checked when the layout is resolved)
    monkeypatch.setattr(IXI, "default_layout", "sites")
    with pytest.raises(TypeError, match="not one of its layouts"):
        IXI().layout(tmp_path / "IXI")


def test_default_layout_keeps_the_callers_child_kind(tmp_path):
    layout = resolve_layout(
        tmp_path / "a", None, default="sites:flat", child_kind="study"
    )
    assert layout.kind == "sites" and layout.child_kind == "study"
    layout = resolve_layout(
        tmp_path / "b", None, default="sites:flat", child_kind=None
    )
    assert layout.child_kind == "flat"
    # a default that is not sites: no child kind
    assert (
        resolve_layout(
            tmp_path / "c", None, default="flat", child_kind="study"
        ).kind
        == "flat"
    )


def test_config_show_reports_the_default_layout(flat_ixi, capsys):
    bx("config", "show", "ixi", "harvest")
    assert 'layout = "flat"  # dataset default' in capsys.readouterr().out
