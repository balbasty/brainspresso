# Grinders: draft design and skeletons

Draft for discussion, not a decided part of the contract (§7 of
`architecture.md`). Names that don't exist yet are proposals. Image
references with `<org>` are placeholders.

## 0. Principles

1. **Grinders are classes.** A grinder is a subclass of `Grinder`,
   with class attributes and methods to override, like a `Dataset`. An
   instance is a grinder with its configuration: `Segment(biasreg=1e-3)`,
   as in the `wiip-grind` prototype.
2. **TOML and JSON are only representations** of a class or an
   instance, always with a `from_…`/`to_…` pair on the class. There is
   no format with semantics of its own (section 8).
3. **The grinder selects, the tool gets paths.** A grinder's `inputs`
   method selects files with brainfilter when the run is planned. Its
   `process` method, and any program it calls, only gets exact paths.
4. **Selection and names are brainfilter's.** No query or path-template
   language of our own: `BidsFilter` conditions in, `BidsPath`
   `with_entities` / `with_suffix` / `with_extension` out. This replaces
   the `Query`, `Requirement.min/max/pick` and `format_output` stubs of
   §7.
5. **A tool's dependencies live in its environment**, never in
   brainspresso: an image, a pixi environment, or a host install whose
   version is probed.

## 1. The classes

```
Config (pydantic BaseModel)        the options of a grinder, documented fields

Environment                        where a program runs
├── Image                          docker / apptainer image
├── PixiEnv                        pixi environment built from a lockfile
└── Host                           installed on the host; version probed

Tool                               a program and its commands, as methods
├── SPM12                          .batch(ws, script)
├── FreeSurfer                     .recon_all(ws, ...)
└── ...                            (each with a default Environment)

Stage                              one kind of task
│   level, tool, resources
│   Inputs, Outputs                (nested dataclasses: typed fields)
│   inputs(unit) -> Inputs         plan time: select with brainfilter
│   outputs(out, inputs) -> Outputs  plan time: derive the names
│   process(ws, inputs, outputs)   run time: files in, files out
└── Grinder                        what `bx <ds> grind <name>` runs
    │   name, version, config, description, code_url
    │   stages = ()                (empty: the grinder is its own stage)
    │   requires = ()              (other grinders it reads)
    │   __init__(config=None, **options); __call__(...)  (direct use)
    └── BidsApp                    a BIDS App: flags as class attributes

Unit                               what `inputs` receives (one session, subject...)
Workspace                          what `process` receives (a folder of the task)
Derivative                         what `outputs` receives (the output dataset)
Task                               one stage on one unit, resolved (JSON: task.json)
```

### Inputs and outputs are typed

`Inputs` and `Outputs` are nested dataclasses. The type of a field says
how many files it takes, which replaces `min`/`max`/`need`:

| field type | meaning | when the selection doesn't fit |
|---|---|---|
| `BidsPath` | exactly one file | none or several: the unit is **blocked**, with the reason (a dataset override can pick one) |
| `BidsPath \| None` | optional | several: blocked |
| `list[BidsPath]` | any number (at least one) | none: blocked |
| `Cross.Outputs` | the outputs of an upstream stage, same unit | upstream failed: blocked |
| `list[Cross.Outputs]` | fan-in from a finer level (`need="any"`) | none succeeded: blocked |
| `All[list[Cross.Outputs]]` | fan-in, every upstream unit must succeed (`need="all"`) | any failed: blocked |

Construction validates the fields: `inputs()` may return lists, and the
dataclass checks them. `Outputs` fields are `BidsPath` (one file),
`BidsPath | None` (only written with some options), or `Claim` (a
folder whose content is only known afterwards: FreeSurfer subjects,
BIDS Apps).

### What the plan-time methods receive

* **`Unit`**: the unit's entities (`unit.sub`, `unit.ses`) and
  `unit.raw`, the raw dataset as a `BidsPath` already filtered by the
  unit, the user's selection (`--sub`, `--where`...) and the dataset's
  overrides. `unit.files(**conditions)` lists its data files that match
  more conditions: `list(unit.raw.rglob("*", type="file",
  filter=BidsFilter(kind="data", **conditions)))`. `unit.upstream(Cross)`
  returns the `Outputs` of an upstream stage for this unit (a list when
  that stage is at a finer level).
* **`Derivative`**: the output dataset, a `BidsPath` with one helper,
  `out.derive(src, **entities)`: the path of `src` re-rooted in the
  derivative, with entities changed (`keep_existing=True`); its suffix
  and extension are kept unless the `suffix` / `extension` keywords are
  given. `out.unit` is the unit, and `out.claim(path)` declares a folder.
  It may move to brainfilter.

### What `process` receives

**`Workspace`**: the task's folder (`ws.in_`, `ws.out`, `ws.tmp`,
`ws.logs`), and methods for the steps around the tool:

| method | what it does |
|---|---|
| `ws.stage(path)` | a path the tool can read: a link, or a copy with `--stage local` |
| `ws.gunzip(path)` / `ws.gzip(src, dst)` | `.nii.gz` ↔ `.nii` (stdlib gzip) |
| `ws.convert(src, dst)` | `.mgz` ↔ `.nii.gz` etc. (nibabel, a core dependency) |
| `ws.render(template, **fields)` | writes a text file (batch, script) under `ws.tmp` |
| `ws.write(dst, data)` | writes an output (and its sidecar) |

The `outputs` paths given to `process` are paths **in the workspace**.
Grind commits them into the derivative when `process` returns: atomic,
under the action layer's locks, sidecars added (`Sources`,
`GeneratedBy`). A half-written derivative is never visible.

## 2. Example A: SPM Segment (a tool in an image, pre/post steps)

This sits next to the `wiip-grind` prototype: `SegmentConfig` is its
config (documented fields); `Segment(config, **kwargs)` is its
constructor; `Segment.__call__` is still "run on these files".

```python
from importlib.resources import files
from pathlib import Path

from brainfilter import BidsPath
from brainspresso.grind import (
    Config, Derivative, Grinder, Image, Resources, Tool, Unit, Workspace,
)


class SPM12(Tool):
    """Compiled standalone SPM12 (MATLAB Runtime in the image)."""

    name = "spm12"
    environment = Image("ghcr.io/<org>/spm12:r7771")
    entrypoint = ("/opt/spm12/run_spm12.sh", "/opt/mcr")
    probe = ("--version",)               # identity of a host install

    def batch(self, ws: Workspace, script: Path) -> None:
        """Run a batch file."""
        self.run(ws, ["batch", script])


class SegmentConfig(Config):
    """Options of SPM's unified segmentation."""

    biasreg: float = 1e-4
    """Regularisation of the bias field (0: none, 1: extremely heavy)."""
    biasfwhm: float = 60
    """FWHM (mm) of the bias field; Inf: no correction."""
    warped: bool = False
    """Also write the tissue maps in template space."""


class Segment(Grinder):
    """SPM12 unified segmentation."""

    name = "spm-segment"
    version = "0.1.0"
    level = "session"
    config = SegmentConfig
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
        t1w = ws.gunzip(inputs.t1w)            # pre: SPM reads .nii only
        script = ws.render(self.batch.read_text(), t1w=t1w,
                           **self.config.model_dump())
        self.tool.batch(ws, script)
        # post: SPM writes c1<name>.nii... next to its input
        made = {"gm": "c1", "wm": "c2", "csf": "c3", "fwd": "y_",
                "warped_gm": "wc1"}
        for field, prefix in made.items():
            if (dst := getattr(outputs, field)) is not None:
                ws.gzip(t1w.with_name(prefix + t1w.name), dst)
```

Used three ways:

```
bx ixi grind spm-segment --biasreg 1e-3          # a dataset, planned, recorded
```

```python
Segment(biasreg=1e-3)(t1w="sub-01_T1w.nii.gz", out="derivatives/spm-segment")
# one set of files, a temporary workspace, no state (the prototype's __call__)

Segment(biasreg=1e-3).grind("/data/IXI", sub=["002", "012"])
# what bx does, from Python
```

`__call__` takes the `Inputs` fields as keywords, builds the `Unit` from
the file's entities, and runs `outputs` then `process` in a temporary
workspace.

## 3. Example B: N4 (heavy Python dependency, run inside the tool's environment)

SimpleITK must not enter brainspresso's environment. The grinder is the
same kind of class; its tool is a pixi environment that holds SimpleITK
and brainspresso. With `process_in_tool = True`, grind writes the
`Task` as `task.json` and runs `python -m brainspresso.grind.exec
task.json` inside that environment, which rebuilds the instance and
calls `process`. Heavy imports stay inside `process`: the class itself
imports in a core install, so `bx` can plan it.

```python
# (imports as in section 2, plus PixiEnv)

class N4Env(Tool):
    name = "bx-n4"
    environment = PixiEnv(lock=files(__package__) / "pixi.lock")
    # or: Image("ghcr.io/<org>/bx-n4:0.1.0"), built from the same lock


class N4Config(Config):
    shrink: int = 4
    """Shrink factor used to estimate the field."""
    iterations: list[int] = [50, 50, 30, 20]
    """Iterations per resolution level."""


class N4(Grinder):
    """N4 bias field correction (SimpleITK)."""

    name = "n4"
    version = "0.1.0"
    level = "session"
    config = N4Config
    tool = N4Env()
    process_in_tool = True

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

    def process(self, ws, inputs, outputs):
        import SimpleITK as sitk  # noqa: PLC0415 (only in the tool's env)

        img = sitk.ReadImage(str(inputs.t1w), sitk.sitkFloat32)
        mask = sitk.OtsuThreshold(img, 0, 1, 200)
        n4 = sitk.N4BiasFieldCorrectionImageFilter()
        n4.SetMaximumNumberOfIterations(self.config.iterations)
        s = [self.config.shrink] * 3
        n4.Execute(sitk.Shrink(img, s), sitk.Shrink(mask, s))
        bias = sitk.Exp(n4.GetLogBiasFieldAsImage(img))
        sitk.WriteImage(img / bias, str(outputs.corrected))
        sitk.WriteImage(bias, str(outputs.bias))
```

## 4. Example C: a BIDS App (MRIQC)

A `BidsApp` subclass with class attributes; `process` is inherited.
Its `Inputs` has one field, `files: list[BidsPath]`; `inputs` defaults
to every data file of the unit, and a subclass narrows it. The app gets a minimal BIDS dataset in `ws.in_` that holds only the
selected files (links or copies), so the selection stays ours.

```python
class MRIQC(BidsApp):
    """MRIQC: image quality metrics."""

    name = "mriqc"
    version = "24.0.2"
    code_url = "https://github.com/nipreps/mriqc"
    tool = BidsAppTool(Image("nipreps/mriqc:24.0.2"))
    level = "session"                     # one task per session
    group = True                          # then the group level, once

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

The same class, in TOML (section 8), for a user who adds an app without
writing Python:

```toml
[grind.apps.mriqc]
version = "24.0.2"
image = "nipreps/mriqc:24.0.2"
level = "session"
group = true
participant_flag = "--participant-label"
session_flag = "--session-id"
...
```

## 5. Example D: several stages (FreeSurfer longitudinal, sketch)

Stages are `Stage` subclasses; the grinder lists them. The order
follows from the `Inputs` types (an `Outputs` of another stage is a
dependency).

```python
class FreeSurfer(Tool):
    name = "freesurfer"
    environment = Image("freesurfer/freesurfer:7.4.1")
    licence = Licence("FS_LICENSE", default="~/.freesurfer/license.txt")

    def recon_all(self, ws, *args): ...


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
    version = "7.4.1"
    stages = (Cross, Base, Long)
```

## 6. One task, whatever the grinder

```
plan time
1. unit       Unit (raw dataset filtered by unit + selection + overrides)
2. inputs()   -> Inputs; validated by its types; blocked with a reason if it doesn't fit
3. outputs()  -> Outputs; paths in the derivative
4. signature  grinder, version, config fingerprint, tool identity, inputs, upstream signatures
              done and unchanged? skip

run time (on the node)
5. workspace  <scratch>/<task>/{in,out,tmp,logs}; Outputs re-pointed into it
6. process()  in brainspresso's environment, or inside the tool's (process_in_tool)
              tool commands run in the tool's environment, the workspace mounted
7. commit     each Outputs path -> derivative (rename or copy, atomic), sidecars
8. record     task record; workspace removed (kept on failure if asked)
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

## 7. Discovery

* **Packages**: entry points `brainspresso.grinders` point at `Grinder`
  subclasses (`spm-segment = "brainspresso_spm:Segment"`). The name is
  listed without importing the package; the class is imported on use. A
  package that defines grinders depends on brainspresso only.
* **Unpublished code**: `bx <ds> grind mypkg.module:MyGrinder`, anything
  importable.
* **BIDS Apps added by a user**: `[grind.apps.<name>]` in a config file
  (a `BidsApp` subclass, section 8).
* A name defined twice is an error that names both sources.
* A plan records each grinder's name, version and import path. A task
  whose grinder is no longer there, or no longer at that version,
  refuses to run (as in §7).

## 8. TOML and JSON: representations only

| Python | TOML / JSON | used for |
|---|---|---|
| `Config` instance | TOML: `[<ds>.grind.<grinder>]` sections, `--config` files; JSON: the effective config saved in the state | options |
| `BidsApp` subclass | TOML: `[grind.apps.<name>]` → `BidsApp.from_toml(name, table)` builds the subclass | BIDS Apps without Python |
| `Environment` instance | TOML in a profile: `[profiles.<p>.tools.freesurfer]` → `Host(setup=[...], probe=..., expect="7.4.1")` replaces `FreeSurfer.environment` on that site | site installs |
| `Task` instance | JSON: `task.json` in the workspace (grinder import path, version, config, unit, `Inputs`, `Outputs`) | `process_in_tool`, re-running a task by hand: `bx grinder n4 --run task.json` |
| `Grinder` subclass | JSON / TOML: `bx grinder <name> --json` (options with their documentation, stages, inputs, outputs, tool) | docs, tooling |
| `Plan` | YAML (as in §7) | percolate |

Each table above is read by a classmethod (`from_toml`, `from_json`)
and written by a method (`to_toml`, `to_json`). There are no other
readers.

A site install, for example:

```toml
[profiles.mycluster.tools.freesurfer]
kind = "host"
setup = ["module load freesurfer/7.4.1"]
probe = ["recon-all", "--version"]
expect = "7.4.1"
```

## 9. Commands

| command | what it does |
|---|---|
| `bx grinders` | list: name, version, source, tool installed? |
| `bx grinder <name>` | options (from the `Config` docstrings), stages, inputs, outputs, tool |
| `bx grinder <name> --install` | pull the image, build the apptainer image or the pixi environment, into the cache |
| `bx grinder <name> --check` | runtime, image or environment, licences, GPU; runs the tool's probe |
| `bx grinder <name> --run task.json` | run one task by hand |
| `bx <ds> grind <name>` | plan and run (§7) |
| `bx <ds> label` | what was `bx <ds> info` |

## 10. Relation to §7 (what would change)

* `Pipeline` → `Grinder`; `Stage` keeps its role but becomes a class to
  subclass with `Inputs`/`Outputs`/`inputs`/`outputs`/`process`, not
  `FunctionStage`/`CommandStage` instances with callables.
* `Query`, `Requirement` (`min`, `max`, `pick`, `need`), `Output`
  templates and `format_output` go: brainfilter conditions, typed
  `Inputs` fields and `Derivative.derive`.
* `Container` → `Environment` (`Image`, `PixiEnv`, `Host`), held by a
  `Tool`; the `none` runtime → `Host` with a probe.
* `--stage none|inputs|all` → `--stage local|shared`.
* Unchanged: units and levels, task records and signatures, plans and
  percolate, locks, failures, variants, provenance.
