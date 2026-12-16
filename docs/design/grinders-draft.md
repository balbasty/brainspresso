# Grinders: draft design and skeletons

Draft for discussion, not a decided part of the contract (§7 of
`architecture.md`). Names that don't exist yet are proposals. Image
references with `<org>` are placeholders. Points marked *(to check)*
need verifying against the tool or manager concerned.

## 0. Principles

1. **Grinders are classes.** A grinder is a subclass of `Grinder`,
   with class attributes and methods to override, like a `Dataset`. An
   instance is a grinder with its configuration: `Segment(biasreg=1e-3)`,
   as in the `wiip-grind` prototype.
2. **Configs are frozen dataclasses** whose fields are documented by
   the docstring below each field, as in the prototype. No pydantic:
   cyclopts (already a core dependency) makes the command-line options,
   their help and their coercion from these dataclasses.
3. **TOML and JSON are only representations** of a class or an
   instance, read by a `from_…` classmethod and written by a `to_…`
   method. No format has semantics of its own (section 10).
4. **The grinder selects, the tool gets paths.** A grinder's `inputs`
   method selects files with brainfilter when the run is planned. Its
   `process` method, and any program it calls, only gets exact paths.
5. **Selection and names are brainfilter's.** No query or path-template
   language of our own: `BidsFilter` conditions in, `BidsPath`
   `with_entities` / `with_suffix` / `with_extension` out.
6. **Where a program runs is separate from what it is.** A `Tool` is
   what (a program, its logical commands, its version). Its
   **recipes** say how to get it; an **installation** is where it is on
   this machine (an `Environment` and the argv of each command).
7. **The user chooses how a tool runs.** Every official tool can run
   from an image (docker, apptainer), from an environment that
   brainspresso builds without root (conda, Python, or a downloaded
   archive), or from the user's own install (given or discovered). The
   user sets a preference order; a tool written by a user may support
   only some of these.
8. **A tool's dependencies live in its environment.** Grinder packages
   depend on a small package, `braingrinder`, not on brainspresso and
   not on what their tools need.

## 1. Packages: who runs what, where

| package | runs in | contains | depends on |
|---|---|---|---|
| `braingrinder` | brainspresso's environment, or any Python ≥ 3.10 | the base classes (`Config`, `Grinder`, `Stage`, `Tool`, recipes, environments, `Task`), installing a tool (pulling, building, discovering) and running one task locally (kitchen, launching an environment) | brainfilter only (which needs bagof-paths and typing_extensions) |
| `brainspresso` | the user's environment | datasets, planning, task records and signatures, plans, `percolate`, schedulers, locks, the CLI | `braingrinder`, cyclopts, PyYAML, ... |
| a grinder package (`bx-n4`, `brainspresso-spm`) | its definitions: brainspresso's environment. Its Python processing: the tool's environment | `Grinder` subclasses; optionally functions that run in the tool's environment | `braingrinder` only |
| the runner (`runner.py`) | the tool's environment, any Python ≥ 3.8 | one file, standard library only: reads `task.json`, calls `module:function(task)` | nothing |

`braingrinder` can run a grinder on a few files by itself
(`Segment()(t1w=...)`). Datasets, records, plans and clusters are
brainspresso's.

## 2. The classes

```
Config                       frozen dataclass: options, a docstring under each field

Tool                         a program: logical commands, methods, probe, version constraint
│   image, env               recipes (class attributes; None: not supported)
│   find()                   the host method: discover an install
├── SPM12                    commands: spm;          method: batch()
├── FreeSurfer               commands: recon-all...; methods: recon_all()...
├── PythonFunction           commands: python;       runs `module:function` through the runner
└── BidsAppTool              commands: app

Recipe                       how to get a tool, for one brew method
├── ImageRecipe              image
├── CondaRecipe              env: a conda spec, built by the user's conda manager
├── PythonRecipe             env: a Python spec, built by the user's Python manager
└── ArchiveRecipe            env: a downloaded archive, checked and unpacked

Installation                 a tool on this machine: (environment, argv of each command, files)

Environment                  where programs run; launches a command, reports its identity
├── Image                    docker / apptainer image (a reference or a .sif file)
├── CondaEnv                 a conda environment (built, or the user's prefix)
├── PythonEnv                a virtual environment (built, or the user's venv)
├── Unpacked                 an unpacked archive
└── Host                     the host, with setup lines (`module load`), env and PATH

Stage                        one kind of task
│   level, tool, resources
│   Inputs, Outputs          nested classes (made frozen dataclasses): typed fields
│   inputs(unit)             plan time: select with brainfilter
│   outputs(out, inputs)     plan time: derive the names
│   process(kitchen, inputs, outputs)  run time: files in, files out
└── Grinder                  what `bx <ds> grind <name>` runs
    │   name, version, Config, description, code_url
    │   stages = ()          (empty: the grinder is its own stage)
    │   requires = ()        (grinders it reads)
    │   __init__(config=None, **options); __call__(**inputs, out=...)
    └── BidsApp              a BIDS App: its flags as class attributes

Unit, Derivative, Kitchen    what the three methods receive
Task                         one stage on one unit, resolved (JSON: task.json)
```

`Grinder.__init_subclass__` makes `Inputs` and `Outputs` frozen
dataclasses; `Config.__init_subclass__` does the same for configs. A
field whose default would be a list uses a tuple
(`tuple[int, ...] = (1, 1, 2)`).

### Inputs and outputs are typed

The type of a field says how many files it takes:

| field type | meaning | when the selection doesn't fit |
|---|---|---|
| `BidsPath` | exactly one file | none or several: the unit is **blocked**, with the reason (a dataset override can pick one) |
| `BidsPath \| None` | optional | several: blocked |
| `list[BidsPath]` | any number (at least one) | none: blocked |
| `Cross.Outputs` | the outputs of an upstream stage, same unit | upstream failed: blocked |
| `list[Cross.Outputs]` | fan-in from a finer level, on what succeeded | none succeeded: blocked |
| `All[list[Cross.Outputs]]` | fan-in, every upstream unit must succeed | any failed: blocked |

`Outputs` fields are `BidsPath` (one file), `BidsPath | None` (only
written with some options) or `Claim` (a folder whose content is only
known afterwards: FreeSurfer subjects, BIDS Apps).

### What the three methods receive

* **`Unit`** (`inputs`): the unit's entities (`unit.sub`, `unit.ses`)
  and `unit.raw`, the raw dataset as a `BidsPath` already filtered by the
  unit, the user's selection (`--sub`, `--where`...) and the dataset's
  overrides. `unit.files(**conditions)` lists its data files that match
  more conditions: `list(unit.raw.rglob("*", type="file",
  filter=BidsFilter(kind="data", **conditions)))`. `unit.upstream(Cross)`
  returns the `Outputs` of an upstream stage for this unit (a list for
  a finer level).
* **`Derivative`** (`outputs`): the output dataset, a `BidsPath`, with
  `out.unit` and two helpers. `out.derive(src, **entities)` is the path
  of `src` re-rooted in the derivative with entities changed
  (`keep_existing=True`); its suffix and extension stay unless the
  `suffix` / `extension` keywords are given. `out.claim(path)` declares
  a folder. `derive` may move to brainfilter.
* **`Kitchen`** (`process`): the task's folder (`kitchen.in_`, `kitchen.out`,
  `kitchen.tmp`, `kitchen.logs`) and the steps around a tool:

  | method | what it does |
  |---|---|
  | `kitchen.run(tool, command, *args)` | runs a logical command of a tool, in the environment of its installation, with the kitchen mounted |
  | `kitchen.stage(path)` | a path the tool can read: a link, or a copy with `--stage local` |
  | `kitchen.gunzip(path)` / `kitchen.gzip(src, dst)` | `.nii.gz` ↔ `.nii` (stdlib gzip) |
  | `kitchen.convert(src, dst)` | `.mgz` ↔ `.nii.gz` etc. (nibabel, imported only here) |
  | `kitchen.render(template, **fields)` | writes a text file (batch, script) under `kitchen.tmp` |

  The `outputs` given to `process` are paths **in the kitchen**. When
  `process` returns, they are committed into the derivative: atomic,
  under the action layer's locks, with sidecars (`Sources`,
  `GeneratedBy`).

## 3. Tools, recipes and installations

### Every tool can be brewed three ways

A tool can be run in three ways, and the **user** chooses, not the
grinder. The draft calls them **brew methods**:

| method | for a user who... | the tool comes from |
|---|---|---|
| `image` | has docker or apptainer, and wants reproducibility | an image, pulled (docker) or built into the cache (apptainer) |
| `env` | cannot use containers (no root, no runtime) | an environment built without root, by the user's manager or one brainspresso downloads: from a conda spec, a Python spec, or a downloaded archive; or the user's own environment |
| `host` | has neither, or already has the tool | the user's own install: a path they give, or one brainspresso discovers |

A tool's author writes a **recipe** for each method it supports.
Official tools have all three. A tool written by a user may have only
one: a host-only tool is fine.

```python
class FreeSurfer(Tool):
    commands = ("recon-all", "mri_convert")
    requires = "7.4.1"                         # the same version in every method
    probe = ("recon-all", "--version")

    image = ImageRecipe("freesurfer/freesurfer:7.4.1")
    env = ArchiveRecipe(
        url="https://.../freesurfer-linux-ubuntu22_amd64-7.4.1.tar.gz",  # (to check)
        sha256="...",
        home="FREESURFER_HOME",                # set to the unpacked folder
        path=("bin",),                         # added to PATH
    )

    def find(self) -> Host | None:             # the host method: discovery
        home = os.environ.get("FREESURFER_HOME")
        return Host(env={"FREESURFER_HOME": home}, path=(f"{home}/bin",)) if home else None
```

| recipe | method | builds | without root |
|---|---|---|---|
| `ImageRecipe(ref, commands=)` | image | the image (docker pull; apptainer build into the cache) | with apptainer |
| `CondaRecipe(spec, commands=)` | env | a conda environment, with the user's conda manager or brainspresso's micromamba | yes |
| `PythonRecipe(spec, commands=)` | env | a virtual environment, with the user's Python manager or brainspresso's uv | yes |
| `ArchiveRecipe(url, sha256, ...)` | env | a downloaded archive, checked and unpacked (SPM standalone and its MATLAB Runtime, FreeSurfer) | yes |
| `Tool.find()` | host | nothing: looks for an install (default: each logical command on `PATH`; tools override it: `$FREESURFER_HOME`, `$FSLDIR`, `$SPM_STANDALONE`...) | yes |

An official image is built from the same spec as the `env` recipe where
there is one (a Dockerfile on micromamba, say), so both methods install
the same packages.

### Which method is used

The user gives a preference order, once:

```toml
[grind]
brew = ["image", "env", "host"]      # default order
```

For each tool, brainspresso takes the first method in that order that
the tool has a recipe for **and** that works on this machine: a
container runtime is found, a manager is found, or `find()` returns an
install whose probe passes. A grinder with several tools may mix them
(SPM in an image, a Python function in an env).

* A profile can change the order (`[profiles.mycluster.grind] brew =
  ["env", "host"]` on a cluster without apptainer), per tool too.
* `--brew env` on the command line restricts the run to that method:
  a tool without an `env` recipe, or whose env cannot be built, is an
  error that names it. `--brew env,host` allows both, in that order.
* An **explicit installation** in a config file or profile (section 10)
  wins over everything: the user's own prefix, venv, image file or path.

The choice is made **when the run is planned**, on the machine that
plans, and recorded in the plan with each tool's installation (as the
image digests are in §7). Every task of the plan uses that
installation; on a cluster, the cache (images and envs) must be on a
filesystem that the nodes see (the profile's `cache`).

### Tools declare logical commands, not entry points

A `Tool` names the commands it needs (`commands = ("spm",)`). Its
methods call `kitchen.run(self, "spm", ...)` and never see an argv. Each
recipe, and each installation, says what argv a logical command is in
that installation; by default, the name on `PATH`:

| installation of `SPM12` | `spm` is |
|---|---|
| image (standalone) | `/opt/spm12/run_spm12.sh /opt/mcr` |
| env (archive: standalone + MATLAB Runtime) | `{prefix}/spm12/run_spm12.sh {prefix}/mcr/v97` |
| host (a cluster module) | `spm12`, after `module load spm12` |
| host (licensed MATLAB) | `matlab -batch ...` *(sketch)* |

### Installations and their identity

An **installation** is what a recipe, `find()` or the user gives: an
`Environment`, the argv of each logical command, and the tool's
`files` (licences). Environments:

| kind | made by | build identity |
|---|---|---|
| `Image` | `ImageRecipe`, or the user (`.sif` file, own image) | registry digest; SHA-256 of a `.sif` file |
| `CondaEnv` | `CondaRecipe`; or the user's own prefix | hash of the packages installed (name, version, build, channel) |
| `PythonEnv` | `PythonRecipe`; or the user's own venv | hash of the distributions installed (name, version) |
| `Unpacked` | `ArchiveRecipe` | SHA-256 of the archive |
| `Host` | `find()`, or the user (`setup` lines, `env`, `path`): anything that cannot be activated and listed | none (the probe output only) |

Every installation is **probed** when it is installed and when a run is
planned: the probe output must satisfy `requires`, else the
installation is refused. Two identities are recorded in task records
and `GeneratedBy`:

* the **tool version** (from the probe), comparable across methods;
* the **build** (the column above), comparable within one method only.

**Proposal: the tool version decides staleness, the build is
recorded.** Outputs made with FreeSurfer 7.4.1 from an image stay done
when the same version is later run from a host install; a different
version makes them stale. A user who cares about bit-for-bit
reproducibility sets `[grind] identity = "build"`, and then a different
build (another digest, another set of packages, another method) makes
outputs stale too. This relaxes §7, where a changed image digest makes
a task stale.

### The `env` method: managers, where environments live, users' own

#### Managers: the user's, else our own

A conda spec needs a conda manager, a Python spec a Python manager. The
user does not have to have one: brainspresso uses the user's manager
when there is a suitable one, and otherwise downloads its own copy into
its cache. Both are single static binaries, so no root is needed:

| spec | formats | user's managers, in default order | brainspresso's own |
|---|---|---|---|
| conda | `environment.yml` (unlocked); conda explicit spec (`@EXPLICIT`, locked, one per platform) | micromamba, mamba, conda | micromamba (the conda-forge package) |
| Python | `requirements.txt` (hashes optional); `pylock.toml` (PEP 751) | uv; `python -m venv` + pip | uv (the PyPI package); it also fetches the Python interpreter, so the system's Python does not matter |

*(To check: which manager reads which format.)* Archive recipes need no
manager: brainspresso downloads, checks and unpacks them itself.

pixi is not in the default list: it works with projects, not with
creating an environment at a given place from a spec. Authors can still
use pixi to write the spec and export both conda formats from a
`pixi.lock`. With a locked spec, every manager installs the same
packages; with an unlocked one they may not, and the recorded build
identity shows it.

The user's choices, once (a profile can change them):

```toml
[grind]
image = "apptainer"      # default: docker if found, else apptainer
conda = "micromamba"     # default: the first found of micromamba, mamba, conda
python = "uv"            # default: uv if found, else venv + pip
bootstrap = true         # may brainspresso download its own micromamba / uv? (default: ask)
env_location = "cache"   # or "manager" (below)
```

brainspresso's own managers are only downloaded by `bx grinder <name>
--install`, or by a run when `bootstrap = true`; never silently.

#### Where environments are built

* **`cache`** (default): `<cache>/envs/<hash of the recipe>/`, never in
  the user's environment folder. brainspresso owns these environments:
  it builds, rebuilds and removes them (`--uninstall`), and they cannot
  clash with the user's. Nobody installs into them by hand; if someone
  does, the identity computed when a run is planned has changed, and
  brainspresso rebuilds the environment.
* **`manager`**: the manager creates a *named* environment in its own
  folder, `<tool>-<first 8 characters of the recipe hash>`
  (`bx-n4-3f2a9c1e`), so two versions never collide. It shows in `conda
  env list`, and the user can activate and reuse it. It is still
  brainspresso's: removed by `--uninstall`, checked by its identity.

Images and unpacked archives always go in the cache.

**On a cluster**, conda environments and venvs cannot be moved: they
hold absolute paths. The cache (or the manager's folder) must therefore
be at the **same path** on the machine that installs and on the nodes;
the path map of the profile can translate data paths, not
environments. `--check` refuses an environment whose path the nodes
would not see (as far as the profile tells).

#### Users' own environments and installs

An environment the user made and looks after is an `env` installation
with an existing prefix: brainspresso activates it, lists its packages
for the build identity, and never modifies it. Anything that cannot be
activated and listed (a module, a path on `PATH`, a tool installed by
hand) is a `host` installation: only the tool version is recorded. So
the line between `env` and `host` is not who made it, but whether
brainspresso can activate it and see inside.

```toml
[profiles.laptop.tools.bx-n4]                     # env: an existing conda environment
environment = { kind = "conda", prefix = "~/miniforge3/envs/sitk" }

[profiles.laptop.tools.mriqc]                     # env: an existing venv
environment = { kind = "venv", path = "~/venvs/mriqc" }
commands.app = ["mriqc"]

[profiles.mycluster.tools.freesurfer]             # host: a module
environment = { kind = "host", setup = ["module load freesurfer/7.4.1"] }
files = { FS_LICENSE = "/shared/licences/freesurfer.txt" }

[profiles.mycluster.tools.spm12]                  # image: the user's own .sif
environment = { kind = "image", image = "/shared/images/spm12_r7771.sif" }
commands.spm = ["/opt/spm12/run_spm12.sh", "/opt/mcr"]
```

`bx grinder <name> --install --brew host` runs each tool's `find()`,
probes what it finds and writes such sections in the user's config
file, so discovery happens once and the nodes of a cluster use the same
paths.

## 4. What the author fixes, what the user can change

| what | where | fixed by the author | changed by the user |
|---|---|---|---|
| name, version | `Grinder.name`, `.version` | yes | no |
| stages, levels, requirements | `.stages`, `.level`, `.requires`, `Inputs` | yes | no |
| which files | `inputs()` | yes | narrowed only: `--sub`, `--where`..., dataset overrides ("which T1w") |
| output names | `outputs()` | yes | no (a `--variant` only renames the folder) |
| options | `Config` fields | yes | no |
| option values | `Config` defaults | defaults | dataset overrides < config file < command line |
| program and version constraint | `.tool`, `Tool.requires` | yes | no |
| how the program can be obtained | `Tool.image`, `Tool.env`, `Tool.find()` | yes | no |
| which method is used | | | `[grind] brew` < profile < `--brew` |
| the user's own install | | | an installation in a config file or profile (must satisfy `requires`) |
| host files (licences) | `Tool.files` | default paths | profile |
| resources | `.resources` | defaults | profile < dataset overrides < command line |
| container runtime, managers, own-manager download, where envs are built | | | `[grind]` (`image`, `conda`, `python`, `bootstrap`, `env_location`), profile |
| execution (backend, staging, jobs) | | | profile < command line |

**`version` is the version of the grinder**, not of the program: its
selection, names and processing. The author bumps it when any of them
change, and earlier outputs then become stale. The program's version
is the tool's constraint (`requires`) and, exactly, the installation's
tool version (section 3). Both are recorded with each task.

## 5. Example A: SPM Segment (a compiled tool, steps before and after)

`brainspresso-spm/brainspresso_spm/segment.py`. `SegmentConfig` is the
prototype's config as a dataclass; `Segment(config, **options)` is its
constructor; `Segment.__call__` is still "run on these files".

```python
import os
from importlib.resources import files
from pathlib import Path
from typing import Literal

from braingrinder import (
    ArchiveRecipe, BidsPath, Config, Derivative, Grinder, Host, ImageRecipe,
    MatlabRuntime, Resources, Tool, Unit, Kitchen,
)


class SPM12(Tool):
    """Compiled standalone SPM12 (MATLAB Runtime)."""

    name = "spm12"
    commands = ("spm",)
    probe = ("spm", "--version")          # (to check)
    requires = "r7771"                    # matched against the probe

    image = ImageRecipe(
        "ghcr.io/<org>/spm12:r7771",
        commands={"spm": ("/opt/spm12/run_spm12.sh", "/opt/mcr")},
    )
    env = ArchiveRecipe(                  # no MATLAB licence needed
        url="https://github.com/spm/spm12/releases/...",       # (to check)
        sha256="...",
        also=(MatlabRuntime("R2019b"),),  # (to check: the release's MCR)
        commands={"spm": ("{prefix}/spm12/run_spm12.sh", "{prefix}/mcr/v97")},
    )

    def find(self) -> Host | None:
        """A standalone install named by $SPM_STANDALONE and $MCR_ROOT."""
        spm, mcr = os.environ.get("SPM_STANDALONE"), os.environ.get("MCR_ROOT")
        if spm and mcr:
            return Host(commands={"spm": (f"{spm}/run_spm12.sh", mcr)})
        return None

    def batch(self, kitchen: Kitchen, script: Path) -> None:
        """Run a batch file."""
        kitchen.run(self, "spm", "batch", script)


class SegmentConfig(Config):
    """Options of SPM's unified segmentation."""

    biasreg: float = 1e-4
    """Regularisation of the bias field (0: none ... 1: extremely heavy)."""

    biasfwhm: float = 60
    """FWHM (mm) of the bias field; inf: no correction."""

    ngauss: tuple[int, ...] = (1, 1, 2, 3, 4, 2)
    """Number of Gaussians per tissue class."""

    cleanup: Literal[0, 1, 2] = 1
    """0: no cleanup, 1: light, 2: thorough."""

    warped: bool = False
    """Also write the tissue maps in template space."""


class Segment(Grinder):
    """SPM12 unified segmentation."""

    name = "spm-segment"
    version = "0.1.0"
    level = "session"
    Config = SegmentConfig
    tool = SPM12()
    resources = Resources(cpus=1, mem="6G", time="1:00:00")
    batch = files(__package__) / "segment.m.tmpl"

    class Inputs:
        t1w: BidsPath

    class Outputs:
        gm: BidsPath
        wm: BidsPath
        csf: BidsPath
        fwd: BidsPath
        warped_gm: BidsPath | None = None

    def inputs(self, unit: Unit) -> Inputs:
        return self.Inputs(t1w=unit.files(datatype="anat", suffix="T1w"))

    def outputs(self, out: Derivative, inputs: Inputs) -> Outputs:
        t1w = inputs.t1w
        native = dict(space="T1w", suffix="probseg", extension=".nii.gz")
        return self.Outputs(
            gm=out.derive(t1w, label="GM", **native),
            wm=out.derive(t1w, label="WM", **native),
            csf=out.derive(t1w, label="CSF", **native),
            fwd=out.derive(t1w, **{"from": "T1w", "to": "IXI549Space"},
                           mode="image", suffix="xfm", extension=".nii.gz"),
            warped_gm=out.derive(t1w, space="IXI549Space", label="GM",
                                 suffix="probseg", extension=".nii.gz")
            if self.config.warped else None,
        )

    def process(self, kitchen: Kitchen, inputs: Inputs, outputs: Outputs):
        t1w = kitchen.gunzip(inputs.t1w)            # before: SPM reads .nii only
        script = kitchen.render(self.batch.read_text(), t1w=t1w,
                           **self.config.to_dict())
        self.tool.batch(kitchen, script)
        # after: SPM writes c1<name>.nii... next to its input
        made = {"gm": "c1", "wm": "c2", "csf": "c3", "fwd": "y_",
                "warped_gm": "wc1"}
        for field, prefix in made.items():
            if (dst := getattr(outputs, field)) is not None:
                kitchen.gzip(t1w.with_name(prefix + t1w.name), dst)
```

Here `Config = SegmentConfig` is the class, and `self.config` is the
instance the grinder was made with.

Used three ways:

```
bx ixi grind spm-segment --biasreg 1e-3          # a dataset, planned, recorded
```

```python
Segment(biasreg=1e-3)(t1w="sub-01_T1w.nii.gz", out="derivatives/spm-segment")
# braingrinder alone: one set of files, a temporary kitchen, no records

Segment(biasreg=1e-3).grind("/data/IXI", sub=["002", "012"])
# brainspresso: what bx does, from Python
```

## 6. Example B: N4 (Python processing in its own environment)

SimpleITK must not enter brainspresso's environment. The grinder is a
class like the others; its tool is a `PythonFunction`: a function that
runs in the tool's environment, through the runner. Its three methods:
an image built from `environment.yml`, a conda environment built from
it, or the user's own Python that can import SimpleITK.

```
bx-n4/
├── pyproject.toml              dependencies = ["braingrinder"]
└── bx_n4/
    ├── __init__.py             (imports nothing)
    ├── grinder.py              the Grinder: imported by brainspresso
    ├── correct.py              the processing: runs in the tool's environment
    └── environment.yml         the tool's environment (a conda spec)
```

`pyproject.toml`:

```toml
[project]
name = "bx-n4"
dependencies = ["braingrinder"]

[project.entry-points."braingrinder.grinders"]
n4 = "bx_n4.grinder:N4"
```

`bx_n4/environment.yml`:

```yaml
channels: [conda-forge]
dependencies:
  - python >=3.8
  - simpleitk 2.4.*
```

`bx_n4/grinder.py` (needs `braingrinder` only):

```python
from importlib.resources import files

from braingrinder import (
    BidsPath, CondaRecipe, Config, Grinder, ImageRecipe, PythonFunction,
)


class N4Config(Config):
    """Options of N4."""

    shrink: int = 4
    """Shrink factor used to estimate the field."""

    iterations: tuple[int, ...] = (50, 50, 30, 20)
    """Iterations per resolution level."""


class N4(Grinder):
    """N4 bias field correction (SimpleITK)."""

    name = "n4"
    version = "0.1.0"
    level = "session"
    Config = N4Config
    tool = PythonFunction(
        "bx_n4.correct:run",
        source=files("bx_n4"),            # mounted, put on PYTHONPATH
        imports=("SimpleITK",),           # the probe: python -c "import SimpleITK"
        image=ImageRecipe("ghcr.io/<org>/bx-n4:0.1.0"),  # built from environment.yml
        env=CondaRecipe(files("bx_n4") / "environment.yml"),
        # host: find() looks for a `python` on PATH that imports SimpleITK
    )

    class Inputs:
        t1w: BidsPath

    class Outputs:
        corrected: BidsPath
        bias: BidsPath

    def inputs(self, unit):
        return self.Inputs(t1w=unit.files(datatype="anat", suffix="T1w"))

    def outputs(self, out, inputs):
        return self.Outputs(
            corrected=out.derive(inputs.t1w, desc="n4"),
            bias=out.derive(inputs.t1w, desc="n4bias"),
        )

    # process() is inherited: with a PythonFunction tool, it writes
    # task.json and runs the function in the tool's environment
```

`bx_n4/correct.py` (runs in the tool's environment; imports SimpleITK,
never braingrinder):

```python
def run(task):
    import SimpleITK as sitk

    cfg = task.config                              # a dict
    img = sitk.ReadImage(task.inputs["t1w"], sitk.sitkFloat32)
    mask = sitk.OtsuThreshold(img, 0, 1, 200)
    n4 = sitk.N4BiasFieldCorrectionImageFilter()
    n4.SetMaximumNumberOfIterations(list(cfg["iterations"]))
    s = [cfg["shrink"]] * 3
    n4.Execute(sitk.Shrink(img, s), sitk.Shrink(mask, s))
    bias = sitk.Exp(n4.GetLogBiasFieldAsImage(img))
    sitk.WriteImage(img / bias, task.outputs["corrected"])
    sitk.WriteImage(bias, task.outputs["bias"])
    return {"corrected": {"BiasCorrectionMethod": "N4"}}   # sidecar fields
```

How the call works:

1. In brainspresso's process, the task writes `/work/task.json`
   (section 10) and copies the runner to `/work/.grind/runner.py`.
2. `bx_n4/` is mounted read-only at `/work/.grind/src/bx_n4`, and
   `/work/.grind/src` is put on `PYTHONPATH`: the environment only holds
   third-party libraries, and the code that runs is always the one of
   the grinder's version.
3. In the tool's installation: `python /work/.grind/runner.py
   bx_n4.correct:run /work/task.json`. The runner gives the function a
   plain object (`task.inputs`, `task.outputs`: paths as strings;
   `task.config`, `task.unit`, `task.resources`: dicts; `task.tmp`), and
   writes what it returns to `/work/result.json`.
4. Back in brainspresso: outputs are committed, and `result.json` adds
   sidecar fields.

A grinder can also do steps around the function by overriding
`process`:

```python
    def process(self, kitchen, inputs, outputs):
        t1w = kitchen.gunzip(inputs.t1w)
        self.tool.call(kitchen, inputs={"t1w": t1w}, outputs=outputs,
                       config=self.config)
```

## 7. Example C: a BIDS App (MRIQC)

A `BidsApp` subclass with class attributes; `process` is inherited. Its
`Inputs` has one field, `files: list[BidsPath]`; `inputs` defaults to
every data file of the unit, and a subclass narrows it. The app gets a
minimal BIDS dataset in `kitchen.in_` that holds only the selected files
(links or copies), so the selection stays ours.

```python
class MRIQC(BidsApp):
    """MRIQC: image quality metrics."""

    name = "mriqc"
    version = "1"                          # of this definition
    code_url = "https://github.com/nipreps/mriqc"
    tool = BidsAppTool(
        "mriqc",
        requires="24.0.2",
        image=ImageRecipe("nipreps/mriqc:24.0.2"),   # app: the image's entry point
        env=PythonRecipe("mriqc==24.0.2", commands={"app": ("mriqc",)}),  # (to check: its non-Python dependencies)
        # host: find() looks for `mriqc` on PATH
    )
    level = "session"                      # one task per session
    group = True                           # then the group level, once

    # flags (to check against the pinned version)
    participant_flag = "--participant-label"
    session_flag = "--session-id"
    threads_flag = "--nprocs"
    mem_flag = ("--mem-gb", "GB")
    workdir_flag = "-w"
    claims = ("sub-{sub}/ses-{ses}/", "sub-{sub}_ses-{ses}_*.html")
    resources = Resources(cpus=4, mem="16G", time="2:00:00")

    def inputs(self, unit):
        return self.Inputs(files=unit.files(datatype=["anat", "func"]))
```

The same app, already installed with pip in a user's venv:

```toml
[profiles.laptop.tools.mriqc]
environment = { kind = "venv", path = "~/venvs/mriqc" }
commands.app = ["mriqc"]
```

And the same class as TOML, for a user who adds an app without writing
Python (section 10):

```toml
[grind.apps.mriqc]
version = "1"
image = "nipreps/mriqc:24.0.2"
requires = "24.0.2"
level = "session"
group = true
participant_flag = "--participant-label"
session_flag = "--session-id"
...
```

## 8. Example D: several stages (FreeSurfer longitudinal, sketch)

Stages are `Stage` subclasses; the grinder lists them. The order
follows from the `Inputs` types.

```python
class FreeSurfer(Tool):
    """FreeSurfer."""

    name = "freesurfer"
    commands = ("recon-all",)
    probe = ("recon-all", "--version")
    requires = ">=7.4,<7.5"
    files = {"FS_LICENSE": "~/.freesurfer/license.txt"}   # mounted, read-only
    image = ImageRecipe("freesurfer/freesurfer:7.4.1")
    env = ArchiveRecipe(...)                  # section 3
    # find(): section 3

    def recon_all(self, kitchen, *args):
        kitchen.run(self, "recon-all", "-sd", kitchen.out, *args)


class Cross(Stage):
    level = "session"
    tool = FreeSurfer()

    class Inputs:
        t1w: BidsPath

    class Outputs:
        subject: Claim                        # sub-01_ses-1/

    def inputs(self, unit):
        return self.Inputs(t1w=unit.files(datatype="anat", suffix="T1w"))

    def outputs(self, out, inputs):
        u = out.unit
        return self.Outputs(subject=out.claim(f"sub-{u.sub}_ses-{u.ses}/"))

    def process(self, kitchen, inputs, outputs):
        self.tool.recon_all(kitchen, "-s", outputs.subject.name,
                            "-i", kitchen.stage(inputs.t1w), "-all")


class Base(Stage):
    level = "subject"
    tool = FreeSurfer()

    class Inputs:
        cross: All[list[Cross.Outputs]]       # every session must succeed

    class Outputs:
        subject: Claim                        # sub-01_base/

    def inputs(self, unit):
        return self.Inputs(cross=unit.upstream(Cross))
    ...


class Long(Stage):
    level = "session"
    tool = FreeSurfer()

    class Inputs:
        cross: Cross.Outputs
        base: Base.Outputs                    # broadcast: the subject's base
    ...


class FreeSurferLong(Grinder):
    """FreeSurfer longitudinal stream."""

    name = "fs-long"
    version = "0.1.0"
    stages = (Cross, Base, Long)
```

## 9. One task, whatever the grinder

```
plan time (brainspresso)
1. unit        Unit: raw dataset filtered by unit + selection + overrides
2. inputs()    -> Inputs, validated by its types; blocked with a reason if they don't fit
3. outputs()   -> Outputs: paths in the derivative
4. signature   grinder name and version, config, inputs, upstream signatures
               (+ each tool's installation: its tool version decides staleness, its
               build is recorded; section 3)
               done and unchanged? skip

run time (on the node)
5. kitchen     <scratch>/<task>/{in,out,tmp,logs}; Outputs re-pointed into it
6. process()   tool commands run in their installation's environment, the kitchen mounted
7. commit      each Outputs path -> derivative (rename or copy, atomic), sidecars
8. record      task record; kitchen removed (kept on failure if asked)
```

**Kitchen location and copies: one option, `--stage local|shared`.**

* `local`: the kitchen is on node-local disk (`$SLURM_TMPDIR`,
  `$TMPDIR`, or the profile's path), and `kitchen.stage()` copies inputs
  there. A stage may declare `Resources(scratch="20G")`, which becomes
  `--tmp=20G` on SLURM.
* `shared`: the kitchen is under `<state>/kitchens/`, and `kitchen.stage()`
  links.

The default is `shared` on the local backend, and set by the profile on
a scheduler. `--scratch PATH` remains only as a profile field (and an
override) for clusters whose node disk is not in `$TMPDIR`.

## 10. TOML and JSON: representations only

| Python | TOML / JSON | used for |
|---|---|---|
| `Config` instance | TOML: `[<ds>.grind.<grinder>]` sections and config files; JSON: the effective config saved in the state, and `task.json` | options |
| `Installation` instance | TOML: `[tools.<tool>]` in a config file, `[profiles.<p>.tools.<tool>]` (`environment` is an `Environment` instance, `kind` names its class) | users' own installs, and what `--install --brew host` discovers |
| a recipe instance | JSON: in the plan, with the installation chosen | the plan |
| `BidsApp` subclass | TOML: `[grind.apps.<name>]` → `BidsApp.from_toml(name, table)` builds the subclass | BIDS Apps without Python |
| `Task` instance | JSON: `task.json` in the kitchen (grinder import path and version, config, unit, inputs, outputs, resources) | the runner; re-running a task by hand: `bx grinder n4 --run task.json` |
| `TaskResult` instance | JSON: `result.json` (sidecar fields, metrics, warnings) | what a `PythonFunction` returns |
| `Grinder` subclass | JSON: `bx grinder <name> --json` (options with their docstrings, stages, inputs, outputs, tools) | docs, tooling |
| `Plan` | YAML (as in §7) | percolate |

Configs go through cyclopts on the command line (options, help from
the field docstrings, coercion and `Literal` choices). Tested with
cyclopts 5.7.6 on a dataclass like `SegmentConfig`: `--help` shows
each field's docstring, default and choices; a value outside a
`Literal` is refused. Loading the same fields from a TOML file is not
tested yet (`config.py`, or cyclopts' TOML support). Constraints that a
type cannot say (≥ 1, rules across fields) go in `__post_init__`.

## 11. Discovery

* **Packages**: entry points `braingrinder.grinders` point at `Grinder`
  subclasses. The name is listed without importing the package; the
  class is imported on use.
* **Unpublished code**: `bx <ds> grind mypkg.module:MyGrinder`, anything
  importable.
* **BIDS Apps added by a user**: `[grind.apps.<name>]` in a config file.
* A name defined twice is an error that names both sources.
* A plan records each grinder's name, version and import path. A task
  whose grinder is no longer there, or no longer at that version,
  refuses to run (as in §7).

## 12. Commands

| command | what it does |
|---|---|
| `bx grinders` | list: name, version, source, tools installed? |
| `bx grinder <name>` | options (from the `Config` docstrings), stages, inputs, outputs; each tool, the methods it supports and the one that would be used |
| `bx grinder <name> --install [--brew M]` | installs each tool by the first method that works (or by `M`): pulls or builds an image; builds an env (downloading micromamba or uv first if needed and allowed); or discovers a host install and records it |
| `bx grinder <name> --uninstall` | removes the images, environments and archives brainspresso made for it (never the user's own) |
| `bx grinder <name> --check` | per tool and method: usable here? installed? its probe against `requires`; licence files, GPU |
| `bx <ds> grind <name> --brew M` | runs with that method only (or `M1,M2`, in that order) |
| `bx grinder <name> --run task.json` | runs one task by hand |
| `bx <ds> grind <name>` | plans and runs (§7) |
| `bx <ds> label` | what was `bx <ds> info` |

## 13. Relation to §7 (what would change)

* `Pipeline` → `Grinder`; `Stage` becomes a class to subclass, with
  `Inputs`/`Outputs`/`inputs`/`outputs`/`process`, not
  `FunctionStage`/`CommandStage` instances holding callables.
* **Config: frozen dataclasses, not pydantic** (reverses the §7
  decision); cyclopts makes the options. The `Config` protocol
  (`model_dump`, `model_validate`, `model_json_schema`) becomes
  `to_dict`, `from_dict` and a small schema generator for `--json`.
* `Query`, `Requirement` (`min`, `max`, `pick`, `need`), `Output`
  templates and `format_output` go: brainfilter conditions, typed
  `Inputs` fields and `Derivative.derive`.
* `Container` and `ContainerRuntime` → `Tool` (logical commands,
  probe, version constraint), recipes for three brew methods (`image`,
  `env`, `host`), installations and environments. `--container-runtime
  docker|apptainer|none` → `--brew` and the `[grind] image` setting.
* Staleness: the tool version decides by default, the build (image
  digest, packages) is recorded; `[grind] identity = "build"` restores
  the §7 rule that a changed digest makes a task stale.
* The model classes move from `brainspresso/grind/` to `braingrinder`;
  brainspresso keeps planning, records, plans and execution.
* `--stage none|inputs|all` → `--stage local|shared`.
* Unchanged: units and levels, task records and signatures, plans and
  percolate, locks, failures, variants, provenance.
