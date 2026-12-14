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
6. **Where a program runs is separate from what it is.** An
   `Environment` is where (an image, a conda or Python environment, the
   host). A `Tool` is what (a program, its commands, its version). A
   `Binding` puts one tool in one environment. The user can replace the
   binding of any tool.
7. **A tool's dependencies live in its environment.** Grinder packages
   depend on a small package, `braingrinder`, not on brainspresso and
   not on what their tools need.

## 1. Packages: who runs what, where

| package | runs in | contains | depends on |
|---|---|---|---|
| `braingrinder` | brainspresso's environment, or any Python ≥ 3.10 | the base classes (`Config`, `Grinder`, `Stage`, `Tool`, `Binding`, the environments, `Task`), running one task locally (workspace, launching an environment) | brainfilter only (which needs bagof-paths and typing_extensions) |
| `brainspresso` | the user's environment | datasets, planning, task records and signatures, plans, `percolate`, schedulers, locks, the CLI | `braingrinder`, cyclopts, PyYAML, ... |
| a grinder package (`bx-n4`, `brainspresso-spm`) | its definitions: brainspresso's environment. Its Python processing: the tool's environment | `Grinder` subclasses; optionally functions that run in the tool's environment | `braingrinder` only |
| the runner (`runner.py`) | the tool's environment, any Python ≥ 3.8 | one file, standard library only: reads `task.json`, calls `module:function(task)` | nothing |

`braingrinder` can run a grinder on a few files by itself
(`Segment()(t1w=...)`). Datasets, records, plans and clusters are
brainspresso's.

## 2. The classes

```
Config                       frozen dataclass: options, a docstring under each field

Environment                  where programs run; knows how to build itself,
│                            launch a command, and report its identity
├── Image                    docker / apptainer image (a reference or a .sif file)
├── CondaEnv                 built from a conda spec by the user's conda manager
├── PythonEnv                built from a Python spec by the user's Python manager
├── CondaPrefix              an existing conda environment (a path)
├── Venv                     an existing virtual environment (a path)
└── Host                     installed on the host, with setup lines (`module load`)

Tool                         a program: logical commands, methods, probe, version constraint
├── SPM12                    commands: spm;          method: batch()
├── FreeSurfer               commands: recon-all...; methods: recon_all()...
├── PythonFunction           commands: python;       runs `module:function` through the runner
└── BidsAppTool              commands: app

Binding                      one tool in one environment: (environment, commands)
                             commands: logical name -> argv in that environment

Stage                        one kind of task
│   level, tool, resources
│   Inputs, Outputs          nested classes (made frozen dataclasses): typed fields
│   inputs(unit)             plan time: select with brainfilter
│   outputs(out, inputs)     plan time: derive the names
│   process(ws, inputs, outputs)  run time: files in, files out
└── Grinder                  what `bx <ds> grind <name>` runs
    │   name, version, Config, description, code_url
    │   stages = ()          (empty: the grinder is its own stage)
    │   requires = ()        (grinders it reads)
    │   bindings = {}        (bindings it prefers to its tools' defaults)
    │   __init__(config=None, **options); __call__(**inputs, out=...)
    └── BidsApp              a BIDS App: its flags as class attributes

Unit, Derivative, Workspace  what the three methods receive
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
* **`Workspace`** (`process`): the task's folder (`ws.in_`, `ws.out`,
  `ws.tmp`, `ws.logs`) and the steps around a tool:

  | method | what it does |
  |---|---|
  | `ws.run(tool, command, *args)` | runs a logical command of a tool, in the environment of its binding, with the workspace mounted |
  | `ws.stage(path)` | a path the tool can read: a link, or a copy with `--stage local` |
  | `ws.gunzip(path)` / `ws.gzip(src, dst)` | `.nii.gz` ↔ `.nii` (stdlib gzip) |
  | `ws.convert(src, dst)` | `.mgz` ↔ `.nii.gz` etc. (nibabel, imported only here) |
  | `ws.render(template, **fields)` | writes a text file (batch, script) under `ws.tmp` |

  The `outputs` given to `process` are paths **in the workspace**. When
  `process` returns, they are committed into the derivative: atomic,
  under the action layer's locks, with sidecars (`Sources`,
  `GeneratedBy`).

## 3. Environments, tools and bindings

### Tools declare logical commands, not entry points

A `Tool` names the commands it needs (`commands = ("spm",)`); by
default each one is that name on `PATH`. The argv that really starts it
depends on the installation, so it belongs to the **binding**:

| installation | binding of `SPM12` |
|---|---|
| standalone image | `Binding(Image("ghcr.io/<org>/spm12:r7771"), commands={"spm": ("/opt/spm12/run_spm12.sh", "/opt/mcr")})` |
| cluster module | `Binding(Host(setup=("module load spm12",)), commands={"spm": ("spm12",)})` |
| licensed MATLAB | `Binding(Host(), commands={"spm": ("matlab", "-batch", "spm_jobman_run")})` *(sketch)* |

A tool's methods call `ws.run(self, "spm", ...)` and never see the
argv. The binding used is, by precedence: the tool's `default` <
the grinder's `bindings` < the profile (section 10). Every binding must
satisfy the tool's version constraint (`requires`), checked with its
`probe` when the tool is installed and recorded when a task runs.

### Environment kinds and their identity

| kind | built by | identity (recorded, compared, written in `GeneratedBy`) |
|---|---|---|
| `Image` | docker pull, or apptainer build into the cache | registry digest; SHA-256 of a `.sif` file |
| `CondaEnv(spec)` | the user's conda manager: pixi, micromamba, mamba or conda | hash of the packages installed (name, version, build, channel) |
| `PythonEnv(spec)` | the user's Python manager: uv or pip (venv) | hash of the distributions installed (name, version) |
| `CondaPrefix(path)` | the user (existing) | as `CondaEnv` |
| `Venv(path)` | the user (existing) | as `PythonEnv` |
| `Host(setup)` | the user or a sysadmin | the bound tool's probe output |

The identity is taken from what is **installed**, not from the spec,
so environments built by different managers compare. An unlocked spec
that two managers resolve differently gives two identities, and
outputs made with the other one are stale: that is correct. A locked
spec gives the same identity everywhere.

### Specs are portable; the manager is the user's choice

| spec | formats | managers *(to check: which reads which)* |
|---|---|---|
| conda | `environment.yml` (unlocked); conda explicit spec (`@EXPLICIT`, locked, one per platform) | pixi, micromamba, mamba, conda |
| Python | `requirements.txt` (hashes optional); `pylock.toml` (PEP 751) | uv, pip |

pixi can export both conda formats from a `pixi.lock`, so a grinder
author can work with pixi and ship a portable spec. The user picks the
managers once:

```toml
[grind.managers]
conda = "micromamba"     # default: the first found of pixi, micromamba, mamba, conda
python = "uv"            # default: uv if found, else pip
```

Built environments are cached by the spec's hash
(`~/.cache/brainspresso/envs/`, or the profile's cache on a cluster).

### Users' own environments

Any tool can be bound to an environment the user made, in a profile:

```toml
[profiles.laptop.tools.bx-n4]
environment = { kind = "conda-prefix", path = "~/miniforge3/envs/sitk" }

[profiles.mycluster.tools.freesurfer]
environment = { kind = "host", setup = ["module load freesurfer/7.4.1"] }
files = { FS_LICENSE = "/shared/licences/freesurfer.txt" }

[profiles.mycluster.tools.spm12]
environment = { kind = "image", image = "/shared/images/spm12_r7771.sif" }
commands.spm = ["/opt/spm12/run_spm12.sh", "/opt/mcr"]
```

Reproducibility of such an environment is the user's; what was used is
still recorded (its identity and the probe output), and `--check`
refuses one that fails the tool's version constraint.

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
| where the program runs, and its argv | `Tool.default`, `Grinder.bindings` | defaults | profile (must satisfy `requires`) |
| host files (licences) | `Tool.files` | default paths | profile |
| resources | `.resources` | defaults | profile < dataset overrides < command line |
| managers | | | `[grind.managers]`, profile |
| execution (backend, staging, jobs) | | | profile < command line |

**`version` is the version of the grinder**, not of the program: its
selection, names and processing. The author bumps it when any of them
change, and earlier outputs then become stale. The program's version
is the tool's constraint (`requires`) and, exactly, the binding's
identity. Both enter the task signature.

## 5. Example A: SPM Segment (a tool in an image, steps before and after)

`brainspresso-spm/brainspresso_spm/segment.py`. `SegmentConfig` is the
prototype's config as a dataclass; `Segment(config, **options)` is its
constructor; `Segment.__call__` is still "run on these files".

```python
from importlib.resources import files
from pathlib import Path
from typing import Literal

from braingrinder import (
    BidsPath, Binding, Config, Derivative, Grinder, Image, Resources, Tool,
    Unit, Workspace,
)


class SPM12(Tool):
    """Compiled standalone SPM12 (MATLAB Runtime)."""

    name = "spm12"
    commands = ("spm",)
    probe = ("spm", "--version")          # (to check)
    requires = "r7771"                    # matched against the probe
    default = Binding(
        Image("ghcr.io/<org>/spm12:r7771"),
        commands={"spm": ("/opt/spm12/run_spm12.sh", "/opt/mcr")},
    )

    def batch(self, ws: Workspace, script: Path) -> None:
        """Run a batch file."""
        ws.run(self, "spm", "batch", script)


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

    def process(self, ws: Workspace, inputs: Inputs, outputs: Outputs):
        t1w = ws.gunzip(inputs.t1w)            # before: SPM reads .nii only
        script = ws.render(self.batch.read_text(), t1w=t1w,
                           **self.config.to_dict())
        self.tool.batch(ws, script)
        # after: SPM writes c1<name>.nii... next to its input
        made = {"gm": "c1", "wm": "c2", "csf": "c3", "fwd": "y_",
                "warped_gm": "wc1"}
        for field, prefix in made.items():
            if (dst := getattr(outputs, field)) is not None:
                ws.gzip(t1w.with_name(prefix + t1w.name), dst)
```

Here `Config = SegmentConfig` is the class, and `self.config` is the
instance the grinder was made with.

Used three ways:

```
bx ixi grind spm-segment --biasreg 1e-3          # a dataset, planned, recorded
```

```python
Segment(biasreg=1e-3)(t1w="sub-01_T1w.nii.gz", out="derivatives/spm-segment")
# braingrinder alone: one set of files, a temporary workspace, no records

Segment(biasreg=1e-3).grind("/data/IXI", sub=["002", "012"])
# brainspresso: what bx does, from Python
```

## 6. Example B: N4 (Python processing in its own environment)

SimpleITK must not enter brainspresso's environment. The grinder is a
class like the others; its tool is a `PythonFunction`: a function that
runs in the tool's environment, through the runner.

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
    BidsPath, Binding, CondaEnv, Config, Grinder, PythonFunction,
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
        default=Binding(CondaEnv(files("bx_n4") / "environment.yml")),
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
3. In the bound environment: `python /work/.grind/runner.py
   bx_n4.correct:run /work/task.json`. The runner gives the function a
   plain object (`task.inputs`, `task.outputs`: paths as strings;
   `task.config`, `task.unit`, `task.resources`: dicts; `task.tmp`), and
   writes what it returns to `/work/result.json`.
4. Back in brainspresso: outputs are committed, and `result.json` adds
   sidecar fields.

A grinder can also do steps around the function by overriding
`process`:

```python
    def process(self, ws, inputs, outputs):
        t1w = ws.gunzip(inputs.t1w)
        self.tool.call(ws, inputs={"t1w": t1w}, outputs=outputs,
                       config=self.config)
```

## 7. Example C: a BIDS App (MRIQC)

A `BidsApp` subclass with class attributes; `process` is inherited. Its
`Inputs` has one field, `files: list[BidsPath]`; `inputs` defaults to
every data file of the unit, and a subclass narrows it. The app gets a
minimal BIDS dataset in `ws.in_` that holds only the selected files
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
        default=Binding(Image("nipreps/mriqc:24.0.2")),   # app: the image's entry point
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

The same app, installed with pip in a user's venv:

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
    default = Binding(Image("freesurfer/freesurfer:7.4.1"))

    def recon_all(self, ws, *args):
        ws.run(self, "recon-all", "-sd", ws.out, *args)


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

    def process(self, ws, inputs, outputs):
        self.tool.recon_all(ws, "-s", outputs.subject.name,
                            "-i", ws.stage(inputs.t1w), "-all")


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
               (+ the binding's identity, compared apart, as image digests in §7)
               done and unchanged? skip

run time (on the node)
5. workspace   <scratch>/<task>/{in,out,tmp,logs}; Outputs re-pointed into it
6. process()   tool commands run in their binding's environment, the workspace mounted
7. commit      each Outputs path -> derivative (rename or copy, atomic), sidecars
8. record      task record; workspace removed (kept on failure if asked)
```

**Workspace location and copies: one option, `--stage local|shared`.**

* `local`: the workspace is on node-local disk (`$SLURM_TMPDIR`,
  `$TMPDIR`, or the profile's path), and `ws.stage()` copies inputs
  there. A stage may declare `Resources(scratch="20G")`, which becomes
  `--tmp=20G` on SLURM.
* `shared`: the workspace is under `<state>/work/`, and `ws.stage()`
  links.

The default is `shared` on the local backend, and set by the profile on
a scheduler. `--scratch PATH` remains only as a profile field (and an
override) for clusters whose node disk is not in `$TMPDIR`.

## 10. TOML and JSON: representations only

| Python | TOML / JSON | used for |
|---|---|---|
| `Config` instance | TOML: `[<ds>.grind.<grinder>]` sections and config files; JSON: the effective config saved in the state, and `task.json` | options |
| `Binding` instance | TOML: `[profiles.<p>.tools.<tool>]` (`environment` is an `Environment` instance, `kind` names its class) | users' installations |
| `BidsApp` subclass | TOML: `[grind.apps.<name>]` → `BidsApp.from_toml(name, table)` builds the subclass | BIDS Apps without Python |
| `Task` instance | JSON: `task.json` in the workspace (grinder import path and version, config, unit, inputs, outputs, resources) | the runner; re-running a task by hand: `bx grinder n4 --run task.json` |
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
| `bx grinder <name>` | options (from the `Config` docstrings), stages, inputs, outputs, tools and their bindings |
| `bx grinder <name> --install` | builds or pulls the environment of each tool's binding, into the cache |
| `bx grinder <name> --check` | runtime or manager found, environment built, licence files, GPU; runs each tool's probe against `requires` |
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
* `Container` and `ContainerRuntime` → `Environment` (six kinds),
  `Tool` and `Binding`; the `none` runtime → `Host` with a probe; image
  digests generalise to environment identities.
* The model classes move from `brainspresso/grind/` to `braingrinder`;
  brainspresso keeps planning, records, plans and execution.
* `--stage none|inputs|all` → `--stage local|shared`.
* Unchanged: units and levels, task records and signatures, plans and
  percolate, locks, failures, variants, provenance.
