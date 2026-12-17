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
4. **Everything that selects files is a brainfilter filter.** The
   user's selection, the dataset's exclusions, a grinder's inputs, and
   the units themselves: a unit is a filter of a particular kind, with
   an identity (section 2).
5. **Files are declared, not handled in code.** An input declares where
   it comes from, an output where it goes. In the kitchen, files keep
   their paths relative to their datasets, and tools declare the formats
   they read and write; staging, conversions and committing follow.
   `process` only runs the tool (section 2).
6. **The grinder selects, the tool gets paths.** Selection happens when
   the run is planned. `process`, and any program it calls, only gets
   paths in the kitchen.
7. **Names are brainfilter's.** No path-template language of our own:
   output paths come from brainfilter's `derive`.
8. **Where a program runs is separate from what it is.** A `Tool` is
   what (a program, its version). Its **recipes** say how to get it; an
   **installation** is where it is on this machine.
9. **The user chooses how a tool runs.** Every official tool can run
   from an image (docker, apptainer), from an environment that
   brainspresso builds without root (conda, Python, or a downloaded
   archive), or from the user's own install (given or discovered).
10. **Anything outside what the author published is marked.** Users may
    change option values freely. They may also replace a tool's recipe,
    run another version of the tool, or override the grinder's code;
    the outputs then carry a modified version (`0.1.0+u3f2a9c1e`).
11. **A tool's dependencies live in its environment.** Grinder packages
    depend on a small package, `braingrinder`, not on brainspresso and
    not on what their tools need.

## 1. Packages: who runs what, where

| package | runs in | contains | depends on |
|---|---|---|---|
| `braingrinder` | brainspresso's environment, or any Python ≥ 3.10 | the base classes (`Config`, `Grinder`, `Stage`, `Unit`, `Input`, `Output`, `Tool`, recipes, environments, `Kitchen`, `Task`), installing a tool (pulling, building, discovering) and running one task locally | brainfilter only (which needs bagof-paths and typing_extensions) |
| `brainspresso` | the user's environment | datasets, planning, task records and signatures, plans, `percolate`, schedulers, locks, the CLI | `braingrinder`, cyclopts, PyYAML, ... |
| a grinder package (`bx-n4`, `brainspresso-spm`) | its definitions: brainspresso's environment. Its Python processing: the tool's environment | `Grinder` subclasses; optionally functions that run in the tool's environment | `braingrinder` only |
| the runner (`runner.py`) | the tool's environment, any Python ≥ 3.8 | one file, standard library only: reads `task.json`, calls `module:function(task)` | nothing |

`braingrinder` can run a grinder on a few files by itself
(`Segment()(t1w=...)`). Datasets, records, plans and clusters are
brainspresso's.

## 2. The classes

```
Config                       frozen dataclass: options, a docstring under each field

Unit (a BidsFilter)          equality on the entities of a level, with an identity
Input, Output                declarations of the fields of Inputs / Outputs: source, destination
Claim                        an output folder whose content is only known afterwards
Kitchen                      the task's temporary folder: mirrors the datasets
Task                         one stage on one unit, resolved (JSON: task.json)

Stage                        one kind of task
│   level                    the entities that group the data into units
│   tool, resources
│   Inputs, Outputs          nested classes of declared fields (made frozen dataclasses)
│   inputs(unit)             plan time; default: from the declarations
│   outputs(derivative, inputs, unit)  plan time; default: from the declarations
│   process(kitchen, inputs, outputs)  run time: runs the tool
│   pickup(inputs, outputs)  run time; default: outputs where the rule put them
└── Grinder                  what `bx <ds> grind <name>` runs
    │   name, version, Config, description, code_url
    │   stages = ()          (empty: the grinder is its own stage)
    │   requires = ()        (grinders it reads)
    │   __init__(config=None, **options); __call__(**inputs, out=...)
    └── BidsApp              a BIDS App: its flags as class attributes

Tool                         a program: probe, version constraint, formats, methods
│   reads, writes            the formats it reads and writes (default: anything)
│   scripts                  scripts shipped with the grinder: {command: file}
│   variables(kitchen)       environment variables it needs in a kitchen
│   @command(name)           a helper that builds a command's arguments; declares the command
│   .<command>(*args)        bound to a kitchen: runs a logical command (recon-all: .recon_all)
│   .command(name, *args)    bound to a kitchen: runs any declared command
│   image, env               recipes (class attributes; None: not supported)
│   find()                   the host method: discover an install
├── SPM12, FreeSurfer, ...
├── PythonFunction           runs `module:function` through the runner
└── BidsAppTool

Recipe                       how to get a tool, for one brew method
├── ImageRecipe, CondaRecipe, PythonRecipe, ArchiveRecipe

Installation                 a tool on this machine: (environment, argv of each command, files)

Environment                  where programs run; launches a command, reports its identity
├── Image, CondaEnv, PythonEnv, Unpacked, Host
```

`Grinder.__init_subclass__` makes `Inputs` and `Outputs` frozen
dataclasses; `Config.__init_subclass__` does the same for configs. A
field whose default would be a list uses a tuple
(`tuple[int, ...] = (1, 1, 2)`).

### Units are filters

Every way of choosing files is a brainfilter `BidsFilter`:

| filter | written by | what it keeps |
|---|---|---|
| the selection | the user: `--sub`, `--ses`, `--where`, ... | the files of the run |
| the exclusions | the dataset (`GrindOverrides`, its config section) | what the dataset never grinds |
| a unit | brainspresso, from the stage's level | the files of one task |
| an input | the grinder's author (`Input(...)`) | the files of one input field, in a unit |

A **level** is the tuple of entities that groups the data into units.
The usual ones are named, and a stage can use any tuple:

```python
SESSION = ("sub", "ses")
SUBJECT = ("sub",)
DATASET = ()  # one unit per dataset
GROUP  # one unit per run, across datasets (special)

level = ("sub", "ses", "task")  # one task per session and task
```

A **unit** is the filter "these entities have these values", with an
identity: `Unit(sub="01", ses="1")` is a `BidsFilter` (a subclass, or a
thin wrapper if `BidsFilter` is not meant to be subclassed *(to
check)*), and it also has:

* a **level**, a **dataset** and a **label** (`sub-01/ses-1`), used in
  task ids, records and plans; units are hashable and compare by value;
* **containment**: `Unit(sub="01").contains(Unit(sub="01", ses="1"))`.
  This is cheap because a unit is only equalities, and it is what fan-in
  (a subject gets its sessions) and broadcast (a session gets its
  subject) use.

Because it is a filter, a unit composes with the others:
`unit.raw` is `dataset.with_filter(selection & exclusions & unit)`, and
an input field's files are `unit.raw` filtered by the field's
conditions.

**Units are found by grouping.** brainfilter gets one more method
(branch `claude/feat/groupby` of brainfilter): `path.groupby(*entities)` lists the data files that a
filtered path selects, groups them by the values of these entities, and
yields `(labels, path)` pairs, each path filtered to its group
(`dict(...)` gives a mapping, `[p for _, p in ...]` a list). brainspresso
calls `dataset.with_filter(selection & exclusions).groupby(*level)` and
makes a `Unit` of each `labels`. A dataset without sessions gives `ses=None`, so one
session unit per subject. A unit exists because some selected file has
its values, even if no input of the stage matches in it: that is how a
task is reported "blocked: no T1w in sub-07".

So the only thing a unit adds to a filter is identity. Within a level,
units never overlap and cover everything selected, because they are
built by grouping.

### Inputs and outputs: the kitchen mirrors the datasets

A grinder declares only what is specific to it: where each input comes
from, and where each output goes. Where files sit in the kitchen
follows from one general rule, **the kitchen mirrors the datasets**: a
file keeps its path relative to its dataset.

```
<kitchen>/
├── in/                       mirrors the raw dataset
│   └── derivatives/<name>/   mirrors the derivative of a required grinder
└── out/                      mirrors this grinder's derivative dataset
```

* **Inputs** are staged at their own relative paths: a raw file under
  `in/`, an output of a required grinder under `in/derivatives/<name>/`,
  and an output of an earlier stage of this grinder under `out/`, where
  it already sits in the derivative (it is not committed again: it is
  not an output of this task). In a group unit across datasets, each
  dataset has its own folder, `in/<dataset>/`.
* **Outputs** are written at `out/` plus their destination's relative
  path, and committing moves them to the same path in
  `derivatives/<grinder>/`. Declaring a destination is enough to know
  where the tool writes.
* **Formats belong to the tool.** A tool declares what it reads and
  writes (`reads = (".nii",)`, `writes = ".nii"` for SPM; by default,
  anything, unchanged). Staging converts an input that the tool cannot
  read, keeping its path apart from the extension; committing converts
  an output to its destination's extension. The converters are a small
  registry: `.nii.gz` ↔ `.nii` (gzip), `.mgz` ↔ `.nii.gz` (nibabel), ...
* **A BIDS App needs nothing special**: `in/` is its `bids_dir`
  (with a `dataset_description.json`), and `out/` its `out_dir`.
* **A tool that chooses its own output names** (SPM writes
  `c1<name>.nii` next to its input) is the one thing no rule can know.
  The stage says where the tool put each output, in one method,
  `pickup(inputs, outputs)` (below).

The declarations:

```python
class Inputs:
    t1w: BidsPath = Input(datatype="anat", suffix="T1w")


class Outputs:
    gm: BidsPath = Output(
        like="t1w",
        space="T1w",
        label="GM",
        suffix="probseg",
        extension=".nii.gz",
    )
```

**`Input(**conditions, copy=False)`**

* the conditions are those of a `BidsFilter` (`suffix="T1w"`,
  `acq={Missing, "mprage"}`, `MagneticFieldStrength=3`), or
  `filter=BidsFilter(...)`; they apply inside the unit;
* the field's type says how many files it takes (table below);
* `copy=True`: always copied, never linked, for a tool that writes into
  its input;
* an upstream stage's outputs are an input too: the field's type is
  that stage's `Outputs` (`cross: Cross.Outputs = Input()`).

**`Output(like=None, path=None, *, when=None, claim=False, entities=None, **derive)`**

* the destination: `like=<input field>` and the keywords of
  brainfilter's `derive` (entities, `suffix`, `extension`, `datatype`;
  `entities={"from": ...}` for names that are Python keywords), the
  input's path derived into the derivative dataset; or `path=`, a path
  relative to the derivative dataset with the unit's entities
  (`"sub-{sub}_ses-{ses}/"`), for what is not derived from one input;
* `when="warped"`: only written when that config field is true;
* `claim=True`: a folder whose content is only known afterwards (the
  field's type is then `Claim`).

The field types say how many files an input takes:

| field type | meaning | when the selection doesn't fit |
|---|---|---|
| `BidsPath` | exactly one file | none or several: the unit is **blocked**, with the reason (a dataset override can narrow the filter) |
| `BidsPath \| None` | optional | several: blocked |
| `list[BidsPath]` | any number (at least one) | none: blocked |
| `Cross.Outputs` | the outputs of an upstream stage, same unit | upstream failed: blocked |
| `list[Cross.Outputs]` | fan-in from a finer level, on what succeeded | none succeeded: blocked |
| `All[list[Cross.Outputs]]` | fan-in, every upstream unit must succeed | any failed: blocked |

**The methods of a stage**, all but `process` with a default:

| method | when | default |
|---|---|---|
| `inputs(unit) -> Inputs` | plan time | each field's filter in the unit |
| `outputs(derivative, inputs, unit) -> Outputs` | plan time | each field's destination |
| `process(kitchen, inputs, outputs)` | run time | none (a `PythonFunction` or `BidsApp` tool provides one) |
| `pickup(inputs, outputs) -> {field: path}` | run time, after `process` | each output where the rule put it (`out/` plus its destination) |

A stage overrides `inputs` or `outputs` only for what declarations
cannot say (picking a T1w by a sidecar value, outputs whose number
depends on the inputs), and `pickup` only when its tool chooses its
own output names. In `process` and `pickup`, `inputs` and `outputs`
hold paths in the kitchen.

`derivative` is the root of this grinder's derivative dataset,
`<DS>/derivatives/<grinder>[-<variant>]/`, as a `BidsPath`;
brainspresso computes it. The planner refuses an `Outputs` path that is
not under it: `derive` without a root would put a file in the input's
dataset, here the raw data.

### The kitchen

The **kitchen** is a private, temporary folder for one task, and only
that. The task runs entirely in it, and outputs reach the derivative
dataset only at the end.

```
<kitchen>/                       mounted at /work in a container
├── in/          the inputs, mirroring their datasets (links, copies, or converted files)
├── out/         the outputs, mirroring this grinder's derivative dataset
├── tmp/         scratch: batch files, intermediate files
├── logs/        the tool's stdout and stderr
├── task.json    the resolved task: unit, config, every file's source or destination
├── result.json  what a Python tool returns (sidecar fields, metrics)
└── .grind/      the tool's scripts (`scripts/`), the runner, and the grinder's
                 source on PYTHONPATH (Python tools)
```

What happens in it, in order. The steps have names, used in the docs,
logs and progress ("stocking sub-01/ses-1", "serving 5 outputs"). Only
`prep` and `cook` are in a grinder's code (in `process`), and `pickup`
when a stage overrides it; the rest is automatic:

| step | what | who |
|---|---|---|
| **stock** | make the folders; stage the inputs at their mirrored paths, as links (`--stage shared`) or copies (`--stage local`, or `copy=True`), converted when the tool cannot read them; point every `Outputs` field at its mirrored path under `out/` (with the extension the tool writes); write `task.json`; copy the tool's scripts into `.grind/scripts/` (and, for a `PythonFunction`, add the runner and mount the source) | automatic |
| **prep** | write text files: `kitchen.prep(template, **fields)` (batch files, scripts) | `process` |
| **cook** | run the tool: `self.tool.<command>(*args)` (below) | `process` |
| **pickup** | find each output where the tool put it: `pickup(inputs, outputs)`; each must exist, unless optional or its `when` is false | automatic; a stage overrides it |
| **serve** | convert each output to its destination's extension; write sidecars (`Sources`: the BIDS URIs of the inputs it derives from; `GeneratedBy`; what `result.json` adds); commit each output to its destination: a rename on the same filesystem, else a copy then a rename. Under brainspresso, through the action layer (locks, records); under `braingrinder` alone, a plain rename | automatic |
| **clean** | remove the kitchen; with `--keep-failed`, keep it when the task failed | automatic |

`kitchen.inp`, `kitchen.out` and `kitchen.tmp` are its folders, and
`kitchen.convert(src, dst)` remains for an unusual conversion inside
`process`. Where the kitchen is: section 9.

### Tools in the kitchen

Running a command needs both the tool's installation (which
environment, the argv behind a logical command, setup lines, licence
files) and the task's kitchen (mounts, path arguments translated into
the container's paths, working directory, `logs/`, `TMPDIR` in `tmp/`,
thread variables from the task's resources, the command line recorded
in the task record). So during a task, **the stage's tool is bound to
its kitchen**: in `process`, `self.tool` knows both, and each logical
command is a method of it (`self.tool.spm(...)`; a dash becomes an
underscore: `recon-all` is `self.tool.recon_all(...)`), and any declared
command, whatever its name, runs with `self.tool.command(name, *args)`.
A name that was not declared is refused at once.

**Helpers** are methods decorated with `@command(name)`. A helper only
builds the arguments; the decorator runs the command with them, in the
bound tool, and declares the command, which then needs no other
listing:

```python
class AFNI(Tool):
    probe = ("afni", "-ver")  # its command: afni

    @command("3dSkullStrip")  # not a Python name: a helper
    def skullstrip(self, src, dst):
        """Remove the skull from an image."""
        return ["-input", src, "-prefix", dst]


# in a stage: self.tool.skullstrip(inputs.t1w, outputs.brain)
```

`@command` without a name uses the method's name exactly (`def
mri_convert` runs `mri_convert`: underscores are kept, since commands
have them). A helper with the name of a command (`recon_all`) replaces
its raw method, which stays available as `self.tool.command("recon-all",
...)`. A helper that runs several commands is a plain method that calls
`self.command(...)` or other helpers.

A tool that needs environment variables in every command defines
`variables(kitchen)`: FreeSurfer returns `{"SUBJECTS_DIR": kitchen.out}`.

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
    commands = ("mri_convert",)  # recon-all: from the probe
    requires = "7.4.1"  # the same version in every method
    probe = ("recon-all", "--version")

    image = ImageRecipe("freesurfer/freesurfer:7.4.1")
    env = ArchiveRecipe(
        url="https://.../freesurfer-linux-ubuntu22_amd64-7.4.1.tar.gz",  # (to check)
        sha256="...",
        home="FREESURFER_HOME",  # set to the unpacked folder
        path=("bin",),  # added to PATH
    )

    def find(self) -> Host | None:  # the host method: discovery
        home = os.environ.get("FREESURFER_HOME")
        return (
            Host(env={"FREESURFER_HOME": home}, path=(f"{home}/bin",))
            if home
            else None
        )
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

### Logical commands, not entry points

A tool's commands are called as methods (`self.tool.spm(...)`,
section 2), and never see an argv. Each recipe, and each installation, says what argv a logical
command is in that installation; by default, the name on `PATH`:

| installation of `SPM12` | `spm` is |
|---|---|
| image (standalone) | `/opt/spm12/run_spm12.sh /opt/mcr` |
| env (archive: standalone + MATLAB Runtime) | `{prefix}/spm12/run_spm12.sh {prefix}/mcr/v97` |
| host (a cluster module) | `spm12`, after `module load spm12` |
| host (licensed MATLAB) | `matlab -batch ...` *(sketch)* |

Running does not strictly need the commands to be declared: a bound
tool could look a name up when it is called. They are declared for
checks, and mostly without writing a list: **a tool's commands are its
probe's** (`recon-all` for `probe = ("recon-all", "--version")`), **its
helpers'** (`@command("3dSkullStrip")`), and only for commands used
without a helper, a `commands = ("mri_convert",)` attribute. Declared
commands serve to:

1. check, when the run is planned and with `--check`, that every
   command exists in the chosen installation (a missing `mri_convert`
   is found on the login node, not hours later on a compute node);
2. discover a host install: by default, `find()` looks for each command
   on `PATH`;
3. refuse an unknown name in an override (`commands.smp = [...]` in a
   profile is a typo, not a new command);
4. show what a tool needs in `bx grinder <name>`.

### Scripts shipped with the grinder

A program can live in two places:

* **installed with the tool** (in the image, the conda or pip package,
  the host): the grinder only knows the command's name, and the probe
  gives its version. Right for a program used by several grinders,
  released on its own, or written by someone else;
* **shipped with the grinder**, in its package: the tool's `scripts`.
  Right for a script written for this grinder: its code is covered by
  the grinder's version, and the environment holds only third-party
  libraries, so an image need not be rebuilt when the script changes.

```python
class N4Script(Tool):
    scripts = {"n4": files(__package__) / "n4.py"}  # command -> file
    env = CondaRecipe(files(__package__) / "environment.yml")  # SimpleITK

    @command("n4")
    def correct(self, src, dst, shrink):
        return [src, dst, "--shrink", shrink]
```

A script is a command of the tool. When a task is stocked, it is copied
into the kitchen (`.grind/scripts/n4.py`), and its command runs it with
an interpreter of the environment, chosen by its extension (`.py`:
`python`, `.sh`: `bash`, `.R`: `Rscript`; another extension: the file
itself, which must be executable), or given:
`scripts = {"n4": Script(files(...) / "n4", interpreter="python3")}`.
The interpreter is a logical command too: an installation can map it
(`commands.python = ["/opt/conda/bin/python"]`), and the host method's
`find()` looks for it on `PATH` (not for the script). An installation
that maps the script's own command (`commands.n4 = [...]`) runs that
instead: the user's own install of the program.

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

**Decided: what makes outputs stale is an option,
`--stale-on version|build`** (default `version`; a profile or
`[grind] stale_on` may change it), next to `--if-stale error|redo|keep`
(§7), which says what to do with stale outputs.

* `version`: the tool version decides. Outputs made with FreeSurfer 7.4.1
  from an image stay done when the same version is later run from a host
  install; a different version makes them stale.
* `build`: for bit-for-bit reproducibility, a different build (another
  digest, another set of packages, another method) makes outputs stale
  too, as a changed image digest does in §7.

Both identities are recorded either way, so a run can be checked against
the stricter one later.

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

| what | where | the author | the user |
|---|---|---|---|
| name, version | `Grinder.name`, `.version` | sets | — (a deviation changes the version, below) |
| stages, levels, requirements | `.stages`, `.level`, `.requires`, `Inputs` | sets | — |
| which files | `Input(...)`, `inputs()` | sets | narrows: `--sub`, `--where`..., dataset overrides ("which T1w") |
| output names | `Output(...)`, `outputs()` | sets | — (a `--variant` only renames the folder) |
| options (the fields of `Config`) | `Config` | sets | — |
| **option values** | `Config` defaults | defaults | **freely**: dataset overrides < config file < command line |
| tool and version constraint | `.tool`, `Tool.requires` | sets | another version, with `--allow-version`: a deviation |
| recipes (image, env spec, archive) | `Tool.image`, `Tool.env` | sets | replaces one, in a config file or profile: a deviation |
| which method is used | | | `[grind] brew` < profile < `--brew` |
| the user's own install, within `requires` | | | an installation in a config file or profile |
| host files (licences) | `Tool.files` | default paths | profile |
| resources | `.resources` | defaults | profile < dataset overrides < command line |
| container runtime, managers, where envs are built | | | `[grind]`, profile |
| execution (backend, staging, jobs) | | | profile < command line |
| the grinder's code | the class | writes it | a subclass that keeps the grinder's name: a deviation |

**Option values are the user's.** Changing them is ordinary use, not a
deviation: the effective config is in the task signature and saved
with the outputs, outputs made with other values become stale, and
`--variant` keeps two configurations side by side.

**`version` is the version of the grinder**: its selection, names and
processing. The author bumps it when any of them change, and earlier
outputs then become stale. The tool's version is the tool's
`requires`, and exactly, the installation's probed version (section 3).

### Deviations and the modified version

A **deviation** is anything outside what the author published and
tested:

* **another tool version**: the probe does not satisfy `requires`, and
  the user allowed it (`--allow-version`, or `allow_version = true` in
  the tool's config section). Without that, the installation is
  refused, as before;
* **a replaced recipe**: another image reference, env spec or archive
  than the tool's (`[tools.spm12] image = "myorg/spm12:patched"`);
* **changed code**: a subclass that keeps the grinder's name, run with
  `bx <ds> grind mypkg.module:MySegment`.

These are not deviations: option values; choosing the brew method; the
user's own environment, host install or image file, as long as the
probed version satisfies `requires` (their build is recorded, section
3).

With a deviation, the grinder's version becomes a PEP 440 **local
version**: `0.1.0+u` followed by the first 8 hex characters of a hash
of what deviates (`0.1.0+u3f2a9c1e`), so two different deviations never
share a version string. It is written in `GeneratedBy.Version`, enters
the task signature (outputs of the published version become stale),
and the task record lists what deviates (`deviations`: the tool and the
version found, the recipe replaced, the class). `--check` and the plan
summary say it before anything runs. A deviation is best run under a
`--variant`, so that it sits beside the published outputs.

## 5. Example A: SPM Segment (a compiled tool that reads .nii and names its outputs)

`brainspresso-spm/brainspresso_spm/segment.py`. `SegmentConfig` is the
prototype's config as a dataclass; `Segment(config, **options)` is its
constructor; `Segment.__call__` is still "run on these files".

```python
import os
from importlib.resources import files
from pathlib import Path
from typing import Literal

from braingrinder import (
    SESSION,
    ArchiveRecipe,
    BidsPath,
    Config,
    Grinder,
    Host,
    ImageRecipe,
    Input,
    Kitchen,
    MatlabRuntime,
    Output,
    Resources,
    Tool,
    command,
)


class SPM12(Tool):
    """Compiled standalone SPM12 (MATLAB Runtime)."""

    name = "spm12"
    probe = ("spm", "--version")  # (to check); its command: spm
    requires = "r7771"  # matched against the probe
    reads = (".nii",)  # inputs are decompressed when staged
    writes = ".nii"

    image = ImageRecipe(
        "ghcr.io/<org>/spm12:r7771",
        commands={"spm": ("/opt/spm12/run_spm12.sh", "/opt/mcr")},
    )
    env = ArchiveRecipe(  # no MATLAB licence needed
        url="https://github.com/spm/spm12/releases/...",  # (to check)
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

    @command("spm")
    def batch(self, script: Path) -> list:
        """Run a batch file."""
        return ["batch", script]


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


#: Tissue maps in the space of the T1w
NATIVE = dict(like="t1w", space="T1w", suffix="probseg", extension=".nii.gz")
#: What SPM writes next to its input, by output: the prefix of its name
PREFIXES = {
    "gm": "c1",
    "wm": "c2",
    "csf": "c3",
    "fwd": "y_",
    "warped_gm": "wc1",
}


class Segment(Grinder):
    """SPM12 unified segmentation."""

    name = "spm-segment"
    version = "0.1.0"
    level = SESSION
    Config = SegmentConfig
    tool = SPM12()
    resources = Resources(cpus=1, mem="6G", time="1:00:00")
    template = files(__package__) / "segment.m.tmpl"  # the batch

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        gm: BidsPath = Output(label="GM", **NATIVE)
        wm: BidsPath = Output(label="WM", **NATIVE)
        csf: BidsPath = Output(label="CSF", **NATIVE)
        fwd: BidsPath = Output(
            like="t1w",
            entities={"from": "T1w", "to": "IXI549Space", "mode": "image"},
            suffix="xfm",
            extension=".nii.gz",
        )
        warped_gm: BidsPath | None = Output(
            like="t1w",
            space="IXI549Space",
            label="GM",
            suffix="probseg",
            extension=".nii.gz",
            when="warped",
        )

    def process(self, kitchen: Kitchen, inputs: Inputs, outputs: Outputs):
        script = kitchen.prep(
            self.template.read_text(), t1w=inputs.t1w, **self.config.to_dict()
        )
        self.tool.batch(script)

    def pickup(self, inputs: Inputs, outputs: Outputs) -> dict[str, Path]:
        # SPM names its outputs itself, next to its input
        t1w = inputs.t1w
        return {
            field: t1w.with_name(prefix + t1w.name)
            for field, prefix in PREFIXES.items()
        }
```

No `inputs()` or `outputs()`: the declarations are enough. For one
session of a study-layout dataset:

| | in the dataset | in the kitchen |
|---|---|---|
| `t1w` (source) | `rawbids/sub-01/ses-1/anat/sub-01_ses-1_T1w.nii.gz` | `in/sub-01/ses-1/anat/sub-01_ses-1_T1w.nii` (staged, decompressed: SPM reads `.nii`) |
| `gm` (destination) | `derivatives/spm-segment/sub-01/ses-1/anat/sub-01_ses-1_space-T1w_label-GM_probseg.nii.gz` (committed, compressed) | `in/sub-01/ses-1/anat/c1sub-01_ses-1_T1w.nii` (written by SPM, found by `pickup`) |
| `fwd` (destination) | `.../anat/sub-01_ses-1_from-T1w_to-IXI549Space_mode-image_xfm.nii.gz` | `in/sub-01/ses-1/anat/y_sub-01_ses-1_T1w.nii` |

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
    SESSION,
    BidsPath,
    CondaRecipe,
    Config,
    Grinder,
    ImageRecipe,
    Input,
    Output,
    PythonFunction,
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
    level = SESSION
    Config = N4Config
    tool = PythonFunction(
        "bx_n4.correct:run",
        source=files("bx_n4"),  # mounted, put on PYTHONPATH
        imports=("SimpleITK",),  # the probe: python -c "import SimpleITK"
        image=ImageRecipe(
            "ghcr.io/<org>/bx-n4:0.1.0"
        ),  # built from environment.yml
        env=CondaRecipe(files("bx_n4") / "environment.yml"),
        # host: find() looks for a `python` on PATH that imports SimpleITK
    )

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        corrected: BidsPath = Output(like="t1w", desc="n4")
        bias: BidsPath = Output(like="t1w", desc="n4bias")

    # process() is inherited: with a PythonFunction tool, it runs the
    # function in the tool's environment
```

`bx_n4/correct.py` (runs in the tool's environment; imports SimpleITK,
never braingrinder):

```python
def run(task):
    import SimpleITK as sitk

    cfg = task.config  # a dict
    img = sitk.ReadImage(task.inputs["t1w"], sitk.sitkFloat32)
    mask = sitk.OtsuThreshold(img, 0, 1, 200)
    n4 = sitk.N4BiasFieldCorrectionImageFilter()
    n4.SetMaximumNumberOfIterations(list(cfg["iterations"]))
    s = [cfg["shrink"]] * 3
    n4.Execute(sitk.Shrink(img, s), sitk.Shrink(mask, s))
    bias = sitk.Exp(n4.GetLogBiasFieldAsImage(img))
    sitk.WriteImage(img / bias, task.outputs["corrected"])
    sitk.WriteImage(bias, task.outputs["bias"])
    return {"corrected": {"BiasCorrectionMethod": "N4"}}  # sidecar fields
```

How the call works:

1. The kitchen stages the input at its mirrored path
   (`/work/in/sub-01/ses-1/anat/sub-01_ses-1_T1w.nii.gz`), points the
   outputs at theirs (`/work/out/sub-01/ses-1/anat/sub-01_ses-1_desc-n4_T1w.nii.gz`,
   ...), writes `/work/task.json`, and adds the runner as
   `/work/.grind/runner.py`.
2. `bx_n4/` is mounted read-only at `/work/.grind/src/bx_n4`, and
   `/work/.grind/src` is put on `PYTHONPATH`: the environment only holds
   third-party libraries, and the code that runs is always the one of
   the grinder's version.
3. In the tool's installation: `python /work/.grind/runner.py
   bx_n4.correct:run /work/task.json`. The runner gives the function a
   plain object (`task.inputs`, `task.outputs`: kitchen paths as
   strings; `task.config`, `task.unit`, `task.resources`: dicts;
   `task.tmp`), and writes what it returns to `/work/result.json`.
4. The kitchen picks up the outputs, adds the fields of `result.json`
   to their sidecars, and commits them.

If the function needed uncompressed images, the tool would say so
(`PythonFunction(..., reads=(".nii",))`), and neither the declarations
nor the function would change.

### Variant: N4 as a script

The same processing as a plain script with its own command line,
shipped with the grinder (section 3, "Scripts shipped with the
grinder"). It knows nothing of grinders, tasks or the runner: it gets
paths and options as arguments.

```
bx-n4/
└── bx_n4/
    ├── grinder.py        the Grinder and its Tool (imported by brainspresso)
    ├── n4.py             the script: SimpleITK only, its own command line
    └── environment.yml   SimpleITK and Python
```

`bx_n4/n4.py`:

```python
"""N4 bias field correction: n4.py SRC DST [--shrink N] [--iterations N...]."""

import argparse

import SimpleITK as sitk

parser = argparse.ArgumentParser()
parser.add_argument("src")
parser.add_argument("dst")
parser.add_argument("--bias")
parser.add_argument("--shrink", type=int, default=4)
parser.add_argument(
    "--iterations", type=int, nargs="+", default=[50, 50, 30, 20]
)
args = parser.parse_args()

img = sitk.ReadImage(args.src, sitk.sitkFloat32)
mask = sitk.OtsuThreshold(img, 0, 1, 200)
n4 = sitk.N4BiasFieldCorrectionImageFilter()
n4.SetMaximumNumberOfIterations(args.iterations)
s = [args.shrink] * 3
n4.Execute(sitk.Shrink(img, s), sitk.Shrink(mask, s))
bias = sitk.Exp(n4.GetLogBiasFieldAsImage(img))
sitk.WriteImage(img / bias, args.dst)
if args.bias:
    sitk.WriteImage(bias, args.bias)
```

`bx_n4/grinder.py`:

```python
class N4Script(Tool):
    """n4.py, in an environment with SimpleITK."""

    scripts = {"n4": files("bx_n4") / "n4.py"}
    image = ImageRecipe("ghcr.io/<org>/simpleitk:2.4")  # no n4.py inside
    env = CondaRecipe(files("bx_n4") / "environment.yml")
    # host: find() looks for `python` on PATH

    @command("n4")
    def correct(self, src, dst, bias, shrink, iterations):
        return [
            src,
            dst,
            "--bias",
            bias,
            "--shrink",
            shrink,
            "--iterations",
            *iterations,
        ]


class N4(Grinder):
    """N4 bias field correction (SimpleITK)."""

    name = "n4"
    version = "0.1.0"
    level = SESSION
    Config = N4Config
    tool = N4Script()

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        corrected: BidsPath = Output(like="t1w", desc="n4")
        bias: BidsPath = Output(like="t1w", desc="n4bias")

    def process(self, kitchen, inputs, outputs):
        self.tool.correct(
            inputs.t1w,
            outputs.corrected,
            outputs.bias,
            self.config.shrink,
            self.config.iterations,
        )
```

Compared with the `PythonFunction` version: the script runs (and can be
tested) on its own, `n4.py in.nii.gz out.nii.gz`, and the grinder writes
a `process` that passes the options; the `PythonFunction` version needs
no `process` but its function receives a `task`. Both keep SimpleITK out
of brainspresso's environment, and neither depends on `braingrinder`.

## 7. Example C: a BIDS App (MRIQC)

A `BidsApp` subclass with class attributes; `process` is inherited. Its
`Inputs` has one field, `files: list[BidsPath] = Input()`: every data
file of the unit, staged under `in/` at its own path, so `in/` (with a
`dataset_description.json`) is the app's `bids_dir`, holding only what
was selected, and `out/` its `out_dir`. A subclass narrows the filter;
the selection stays ours. The base class turns `claims` into
`Output(path=..., claim=True)` fields.

```python
class MRIQC(BidsApp):
    """MRIQC: image quality metrics."""

    name = "mriqc"
    version = "1"  # of this definition
    code_url = "https://github.com/nipreps/mriqc"
    tool = BidsAppTool(
        "mriqc",
        requires="24.0.2",
        image=ImageRecipe(
            "nipreps/mriqc:24.0.2"
        ),  # app: the image's entry point
        env=PythonRecipe(
            "mriqc==24.0.2", commands={"app": ("mriqc",)}
        ),  # (to check: its non-Python dependencies)
        # host: find() looks for `mriqc` on PATH
    )
    level = SESSION  # one task per session
    group = True  # then the group level, once

    # flags (to check against the pinned version)
    participant_flag = "--participant-label"
    session_flag = "--session-id"
    threads_flag = "--nprocs"
    mem_flag = ("--mem-gb", "GB")
    workdir_flag = "-w"
    claims = ("sub-{sub}/ses-{ses}/", "sub-{sub}_ses-{ses}_*.html")
    resources = Resources(cpus=4, mem="16G", time="2:00:00")

    class Inputs(BidsApp.Inputs):
        files: list[BidsPath] = Input(datatype=["anat", "func"])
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
level = ["sub", "ses"]
group = true
inputs = { datatype = ["anat", "func"] }
participant_flag = "--participant-label"
session_flag = "--session-id"
...
```

## 8. Example D: several stages (FreeSurfer longitudinal, sketch)

Stages are `Stage` subclasses; the grinder lists them. The order
follows from the `Inputs` types. FreeSurfer reads and writes subjects by
name in one folder (`SUBJECTS_DIR`). With the mirroring rule, that
folder is `out/`: each stage writes its subject there, and the subjects
of earlier stages are staged there too, under the names they have in
the derivative.

```python
class FreeSurfer(Tool):
    """FreeSurfer."""

    name = "freesurfer"
    probe = ("recon-all", "--version")  # its command: recon-all
    requires = ">=7.4,<7.5"
    files = {"FS_LICENSE": "~/.freesurfer/license.txt"}  # mounted, read-only
    image = ImageRecipe("freesurfer/freesurfer:7.4.1")
    env = ArchiveRecipe(...)  # section 3
    # find(): section 3

    def variables(self, kitchen):
        # every stage reads and writes subjects in out/ (section 2)
        return {"SUBJECTS_DIR": str(kitchen.out)}


class Cross(Stage):
    level = SESSION
    tool = FreeSurfer()

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        subject: Claim = Output(path="sub-{sub}_ses-{ses}/", claim=True)

    def process(self, kitchen, inputs, outputs):
        self.tool.recon_all(
            "-s", outputs.subject.name, "-i", inputs.t1w, "-all"
        )


class Base(Stage):
    level = SUBJECT
    tool = FreeSurfer()

    class Inputs:
        # every session must succeed; staged under out/, by name
        cross: All[list[Cross.Outputs]] = Input()

    class Outputs:
        subject: Claim = Output(path="sub-{sub}_base/", claim=True)

    def process(self, kitchen, inputs, outputs):
        tps = [a for c in inputs.cross for a in ("-tp", c.subject.name)]
        self.tool.recon_all("-base", outputs.subject.name, *tps, "-all")


class Long(Stage):
    level = SESSION
    tool = FreeSurfer()

    class Inputs:
        cross: Cross.Outputs = Input()
        base: Base.Outputs = Input(copy=True)
        # broadcast: the subject's base. copy=True: an input the tool
        # may write into is copied, never linked (to check: whether
        # -long writes in the base folder)

    class Outputs:
        subject: Claim = Output(
            path="sub-{sub}_ses-{ses}.long.sub-{sub}_base/",
            claim=True,
        )

    def process(self, kitchen, inputs, outputs):
        self.tool.recon_all(
            "-long",
            inputs.cross.subject.name,
            inputs.base.subject.name,
            "-all",
        )


class FreeSurferLong(Grinder):
    """FreeSurfer longitudinal stream."""

    name = "fs-long"
    version = "0.1.0"
    stages = (Cross, Base, Long)
```

Inputs from an upstream stage are staged like raw inputs: links (or
copies) of the upstream task's committed outputs, at their paths in the
derivative, so under `out/`.

## 9. One task, whatever the grinder

```
plan time (brainspresso)
1. units       dataset.with_filter(selection & exclusions).groupby(*level) -> one Unit per group
2. inputs()    -> Inputs: each Input's filter in the unit (default); validated by the
               field types; blocked, with the reason, if they don't fit
3. outputs()   -> Outputs: destinations, derived from the inputs (default); refused
               if not under the derivative dataset
4. signature   grinder name and version (with any deviation), config, inputs,
               upstream signatures (+ each tool's installation: its version decides
               staleness, its build is recorded; section 3); done and unchanged? skip

run time (on the node)
5. stock       kitchen made; inputs staged at their mirrored paths (linked or
               copied, converted to what the tool reads); Outputs pointed at theirs
6. process()   prep and cook: runs the tool, with paths in the kitchen
7. pickup      pickup() finds the outputs
8. serve       converted, sidecars written, committed (atomic); task record
9. clean       kitchen removed (kept on failure with --keep-failed)
```

**Kitchen location and copies: one option, `--stage local|shared`**
(decided).

* `local`: the kitchen is on node-local disk (`$SLURM_TMPDIR`,
  `$TMPDIR`, or the profile's path), and inputs are copied into it. A
  stage may declare `Resources(scratch="20G")`, which becomes
  `--tmp=20G` on SLURM.
* `shared`: the kitchen is under `<state>/kitchens/`, and inputs are
  linked (except those declared `copy=True`, and converted ones).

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
| `Task` instance | JSON: `task.json` in the kitchen (grinder import path and version, deviations, config, unit, and for each file its source or destination, resources) | the runner; re-running a task by hand: `bx grinder n4 --run task.json` |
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
| `bx <ds> grind <name> --allow-version` | accepts a tool whose version does not satisfy `requires`: a deviation (section 4) |
| `bx <ds> grind <name> --keep-failed` | keeps the kitchen of a task that failed |
| `bx <ds> grind <name> --stale-on version\|build` | what makes outputs stale: another tool version (default), or another build (section 3) |
| `bx grinder <name> --run task.json` | runs one task by hand |
| `bx <ds> grind <name>` | plans and runs (§7) |
| `bx <ds> label` | what was `bx <ds> info` |

## 13. Relation to §7 (what would change)

* `Pipeline` → `Grinder`; `Stage` becomes a class to subclass, with
  declared `Inputs`/`Outputs` and `process` (`inputs` and `outputs`
  have defaults), not `FunctionStage`/`CommandStage` instances holding
  callables.
* **Config: frozen dataclasses, not pydantic** (reverses the §7
  decision); cyclopts makes the options. The `Config` protocol
  (`model_dump`, `model_validate`, `model_json_schema`) becomes
  `to_dict`, `from_dict` and a small schema generator for `--json`.
* `Query`, `Requirement` (`min`, `max`, `pick`, `need`), `Output`
  templates and `format_output` go: `Input` and `Output` declarations
  (brainfilter conditions, brainfilter's `derive`), the field types for
  counts and fan-in, and the kitchen's mirroring rule with the tools'
  formats (`reads`, `writes`).
* `Unit` becomes a `BidsFilter` with an identity; `LEVELS` become
  tuples of entities (`SESSION`, `SUBJECT`, `DATASET`, any tuple, and
  `GROUP`); `enumerate_units` becomes brainfilter's `groupby` (branch
  `claude/feat/groupby` of brainfilter).
* `Work` (what a stage received) becomes the `Kitchen`, with the
  `Inputs`/`Outputs` instances; staging and committing follow from the
  declarations (`grind/staging.py`).
* `Container` and `ContainerRuntime` → `Tool` (logical commands,
  probe, version constraint), recipes for three brew methods (`image`,
  `env`, `host`), installations and environments. `--container-runtime
  docker|apptainer|none` → `--brew` and the `[grind] image` setting.
* Staleness: `--stale-on version|build` (decided; default `version`):
  the tool version decides, the build (image digest, packages) is
  recorded; `build` keeps the §7 rule that a changed digest makes a task
  stale.
* The model classes move from `brainspresso/grind/` to `braingrinder`;
  brainspresso keeps planning, records, plans and execution.
* `--stage none|inputs|all` → `--stage local|shared` (decided);
  `--keep-scratch-on-failure` → `--keep-failed`.
* New: deviations (another tool version, a replaced recipe, changed
  code) give the grinder a local version (`0.1.0+u3f2a9c1e`).
* Unchanged: task records and signatures, plans and percolate, locks,
  failures, variants, provenance.
