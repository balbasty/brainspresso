# Grinders: draft design and skeletons

Draft for discussion, not a decided part of the contract (§7 of
`architecture.md`). Names that don't exist yet are proposals. Image
references with `<org>` are placeholders.

Vocabulary:

* **grinder**: what `bx <ds> grind <name>` runs. Its stages, inputs,
  outputs, config and environment. In code, today's `Pipeline`.
* **tool**: the program that does the work (SPM, SimpleITK, MRIQC...).
  It runs in an **environment**, never inside brainspresso.
* **environment**: `image` (docker / apptainer), `lock` (a pixi
  environment built from a lockfile) or `host` (installed by a sysadmin,
  version probed).

## 1. One task, whatever the grinder

Every task (one stage on one unit) has the same lifecycle. Only step 5
depends on the kind of stage.

```
1. resolve inputs      originals in the dataset -> signature -> done? skip
2. make the workspace  <scratch>/<task>/{in,out,tmp,logs}/ + job.json
3. stage in            each input: link | copy | convert (adapter)
4. pre hooks           Python, in brainspresso, core deps only
5. run the tool        in its environment; the workspace is mounted at /work
                         tool stage:    <entrypoint> run /work/job.json
                         command stage: an argv template
                         BIDS-App stage: <app> /work/in /work/out participant ...
6. post / stage out    find outputs (declared path or `match` glob)
                       -> convert (adapter) -> sidecars -> commit into
                       derivatives/<grinder>/ through File / CommitTree (atomic)
7. record              task record; delete the workspace (kept on failure if asked)
```

So pre/post steps and copying to the node are the same mechanism. The
tool only ever sees the workspace, and the workspace decides where the
data physically is.

* **Where the workspace lives**: `--scratch PATH`. The profile default
  on a cluster is `$SLURM_TMPDIR` / `$TMPDIR` (node-local disk); locally
  it is `<state>/work/`. A stage can declare `resources.scratch = "20G"`,
  which becomes `--tmp=20G` on SLURM.
* **How inputs get there**: `--stage link` (the default; symlinks, and
  the dataset is mounted read-only at the same path in the container) or
  `--stage copy` (copied to the node). An input that needs an adapter is
  always converted into the workspace.
* **Outputs always go through the workspace** and are committed at the
  end: a rename on the same filesystem, else a copy then a rename. A
  derivative is never half-written, whichever backend runs it.
  This simplifies today's `--stage none|inputs|all` to two orthogonal
  options.

### Adapters

An input declares what the tool `accepts`. An output declares what the
tool `produces` (or a `match` pattern). The derivative path's extension
says what is stored. When they differ, grind inserts an adapter from a
small registry keyed by `(from, to)`:

| from | to | how |
|---|---|---|
| `.nii.gz` | `.nii` | gzip (stdlib) |
| `.nii` | `.nii.gz` | gzip (stdlib) |
| `.mgz` | `.nii.gz` | nibabel (core dep) |
| ... | ... | |

Adapters run in brainspresso (core deps only). Anything heavier is a
pre/post **command** in the tool's environment (section 3).

## 2. The grind protocol (the common entry point)

For tools we write, or wrap once. It's like a BIDS App, but per stage
and BIDS-agnostic: brainspresso resolves the BIDS side, and the tool
only sees paths.

```
<entrypoint> describe          -> prints the manifest (JSON), optional
<entrypoint> run /work/job.json -> writes /work/result.json, exit 0 on success
```

`job.json` (written by grind, paths as the tool sees them):

```json
{
  "api": 1,
  "grinder": "n4", "version": "0.1.0", "stage": "correct",
  "unit": {"sub": "01", "ses": "1"},
  "inputs": {"t1w": ["/work/in/t1w/sub-01_ses-1_T1w.nii.gz"]},
  "outputs": {"corrected": "/work/out/corrected.nii.gz",
              "bias": "/work/out/bias.nii.gz"},
  "config": {"shrink": 4, "iterations": [50, 50, 30, 20]},
  "resources": {"cpus": 4, "mem_mb": 8000, "gpus": 0},
  "tmp": "/work/tmp",
  "result": "/work/result.json"
}
```

`result.json` (written by the tool, everything optional):

```json
{
  "metadata": {"corrected": {"BiasCorrectionMethod": "N4"}},
  "metrics": {"iterations_run": 150},
  "warnings": ["mask from Otsu threshold"]
}
```

The output paths are generic, chosen by grind. The tool never builds a
BIDS name, and grind renames to the derivative path at commit. Any
language can implement this: Python, a bash script with `jq`, or MATLAB
`jsondecode`. A tool is testable without brainspresso: write a
`job.json` and run it.

## 3. Example A: a grinder that is only data (N4, SimpleITK)

A heavy Python dependency (SimpleITK) that must not enter brainspresso.
The whole grinder is a manifest plus a tool in its own image or pixi
env.

```
bx-n4/
├── grinder.toml        # the grinder (data)
├── pixi.toml           # the tool's environment (+ pixi.lock)
├── Dockerfile          # same env, as an image
└── bx_n4/__main__.py   # the tool (speaks the protocol)
```

`grinder.toml`:

```toml
api = 1
name = "n4"
version = "0.1.0"
description = "N4 bias field correction (SimpleITK)"
code_url = "https://github.com/<org>/bx-n4"

[environment]
image = "ghcr.io/<org>/bx-n4:0.1.0"   # default
lock = "pixi.lock"                     # alternative, relative to this file
entrypoint = ["python", "-m", "bx_n4"]

# Config fields: JSON Schema subset. CLI options (--shrink, --iterations),
# config file sections and signatures derive from it.
[config.shrink]
type = "integer"
default = 4
minimum = 1
description = "Shrink factor used to estimate the field"

[config.iterations]
type = "array"
items = { type = "integer" }
default = [50, 50, 30, 20]
description = "Iterations per resolution level"

[[stages]]
name = "correct"
level = "session"
kind = "tool"                          # speaks the protocol (default)
resources = { cpus = 1, mem = "4G", time = "0:20:00" }

[stages.inputs.t1w]
query = { datatype = "anat", suffix = "T1w" }
accepts = [".nii", ".nii.gz"]          # reads both: no adapter

[stages.outputs.corrected]
path = "sub-{sub}[/ses-{ses}]/anat/{t1w.base}_desc-n4_T1w.nii.gz"

[stages.outputs.bias]
path = "sub-{sub}[/ses-{ses}]/anat/{t1w.base}_desc-n4bias_T1w.nii.gz"
fingerprint = []                       # config fields that don't change it
```

`bx_n4/__main__.py` (runs in the tool's env, which has SimpleITK):

```python
import json
import sys

import SimpleITK as sitk


def run(job):
    cfg, out = job["config"], job["outputs"]
    img = sitk.ReadImage(job["inputs"]["t1w"][0], sitk.sitkFloat32)
    mask = sitk.OtsuThreshold(img, 0, 1, 200)
    n4 = sitk.N4BiasFieldCorrectionImageFilter()
    n4.SetMaximumNumberOfIterations(cfg["iterations"])
    small = sitk.Shrink(img, [cfg["shrink"]] * 3)
    n4.Execute(small, sitk.Shrink(mask, [cfg["shrink"]] * 3))
    bias = sitk.Exp(n4.GetLogBiasFieldAsImage(img))
    sitk.WriteImage(img / bias, out["corrected"])
    sitk.WriteImage(bias, out["bias"])
    return {"metadata": {"corrected": {"BiasCorrectionMethod": "N4"}}}


if __name__ == "__main__":
    cmd, *args = sys.argv[1:]
    if cmd == "run":
        job = json.load(open(args[0]))
        result = run(job)
        json.dump(result, open(job["result"], "w"))
```

(A single-file, dependency-free helper, `grindkit.py`, could do the
argv/JSON boilerplate for Python tools.)

## 4. Example B: SPM Segment (Python definition, command stage, adapters)

SPM reads and writes uncompressed NIfTI and picks its own output names,
next to its input. This needs custom logic (a MATLAB batch file), so
the definition is Python in a separate package. That package depends on
brainspresso only; SPM itself is a compiled standalone image.

```
brainspresso-spm/
├── pyproject.toml
└── brainspresso_spm/
    ├── __init__.py
    ├── segment.py
    └── segment.m.tmpl
```

`pyproject.toml`:

```toml
[project]
name = "brainspresso-spm"
dependencies = ["brainspresso >= 0.x"]     # nothing else

[project.entry-points."brainspresso.grinders"]
spm-segment = "brainspresso_spm.segment:grinder"
```

`brainspresso_spm/segment.py`:

```python
from importlib.resources import files

from brainspresso.grind import (
    CommandStage, Config, Environment, Grinder, Input, Output, Query,
    Resources, field,
)
from brainspresso.actions import File


class SegmentConfig(Config):
    biasreg: float = field(1e-4, help="Bias regularisation")
    biasfwhm: float = field(60, help="Bias FWHM (mm)")
    warped: bool = field(False, help="Also write warped tissue maps")


ANAT = "sub-{sub}[/ses-{ses}]/anat/{t1w.base}"


def write_batch(ctx, work):
    """Pre hook: runs in brainspresso, writes /work/tmp/batch.m."""
    template = files(__package__).joinpath("segment.m.tmpl").read_text()
    text = template.format(t1w=work.inputs["t1w"][0],
                           **work.config.model_dump())
    yield File(work.tmp / "batch.m", text)


segment = CommandStage(
    name="segment",
    level="session",
    inputs={
        # SPM reads .nii only: grind gunzips the input into /work/in/
        "t1w": Input(Query(datatype="anat", suffix="T1w"), accepts=[".nii"]),
    },
    pre=[write_batch],
    command=["{entrypoint}", "batch", "{tmp}/batch.m"],
    outputs={
        # `match`: what SPM writes (next to its input); the path's
        # .nii.gz makes grind gzip it at commit
        "gm": Output(f"{ANAT}_space-T1w_label-GM_probseg.nii.gz",
                     match="in/t1w/c1{t1w.stem}.nii"),
        "wm": Output(f"{ANAT}_space-T1w_label-WM_probseg.nii.gz",
                     match="in/t1w/c2{t1w.stem}.nii"),
        "csf": Output(f"{ANAT}_space-T1w_label-CSF_probseg.nii.gz",
                      match="in/t1w/c3{t1w.stem}.nii"),
        "fwd": Output(f"{ANAT}_from-T1w_to-IXI549Space_mode-image_xfm.nii.gz",
                      match="in/t1w/y_{t1w.stem}.nii"),
        "warped_gm": Output(
            "sub-{sub}[/ses-{ses}]/anat/{t1w.base}_space-IXI549Space"
            "_label-GM_probseg.nii.gz",
            match="in/t1w/wc1{t1w.stem}.nii", when="warped"),
    },
    resources=Resources(cpus=1, mem="6G", time="1:00:00"),
)

grinder = Grinder(
    name="spm-segment",
    version="0.1.0",
    stages=(segment,),
    config=SegmentConfig,
    environment=Environment(
        image="ghcr.io/<org>/spm12:r7771",
        entrypoint=["/opt/spm12/run_spm12.sh", "/opt/mcr"],
    ),
    code_url="https://github.com/<org>/brainspresso-spm",
)
```

`segment.m.tmpl` (excerpt):

```matlab
matlabbatch{1}.spm.spatial.preproc.channel.vols = {'{t1w},1'};
matlabbatch{1}.spm.spatial.preproc.channel.biasreg = {biasreg};
matlabbatch{1}.spm.spatial.preproc.channel.biasfwhm = {biasfwhm};
...
```

What happens for one session:

```
/work/in/t1w/sub-01_ses-1_T1w.nii        <- gunzipped (adapter)
/work/tmp/batch.m                        <- pre hook
spm batch /work/tmp/batch.m              <- in the SPM image
/work/in/t1w/c1sub-01_ses-1_T1w.nii      -> gzip -> derivatives/spm-segment/
                                            sub-01/ses-1/anat/sub-01_ses-1_space-T1w_label-GM_probseg.nii.gz
                                            (+ sidecar: Sources, GeneratedBy, result metadata)
```

The same grinder could be shipped as a data-only `grinder.toml`, with
the pre hook as a command in the SPM image (`pre = [["{entrypoint}",
"render-batch", ...]]`). Python is only needed when the logic must run
in brainspresso.

## 5. Example C: a BIDS App, as a catalog entry (MRIQC)

No code. Bundled entries live in brainspresso. A user adds theirs in
`[grind.apps.<name>]` of a config file, or under
`~/.brainspresso/grinders/`. Flags are to check against the pinned
version.

```toml
api = 1
name = "mriqc"
kind = "bids-app"
version = "24.0.2"
description = "MRIQC: image quality metrics"
code_url = "https://github.com/nipreps/mriqc"

[environment]
image = "nipreps/mriqc:24.0.2"

[bids_app]
participant_flag = "--participant-label"
session_flag = "--session-id"          # one task per session
threads_flag = "--nprocs"
mem_flag = "--mem-gb"                  # value in GB
workdir_flag = "-w"
filter_flag = "--bids-filter-file"
skip_validation_flag = "--no-sub"      # (example of an app-specific extra)
group = true                           # run the group level after participants
claims = ["sub-{sub}/ses-{ses}/", "sub-{sub}_ses-{ses}_*.html"]

[resources]
cpus = 4
mem = "16G"
time = "2:00:00"
```

BIDS Apps go through the same lifecycle: `/work/in` is a minimal BIDS
dataset (links or copies of the selected files), and `/work/out` is the
app's `out_dir`.

## 6. Example D: levels and fan-in (FreeSurfer longitudinal, sketch)

```python
cross = CommandStage(
    name="cross", level="session",
    inputs={"t1w": Input(Query(datatype="anat", suffix="T1w"))},
    command=["recon-all", "-sd", "{out}", "-s", "{unit.label_flat}",
             "-i", "{t1w}", "-all"],
    outputs={"subj": Output("sub-{sub}_ses-{ses}/", claim=True)},
)
base = CommandStage(
    name="base", level="subject",
    inputs={"cross": Input(stage="cross", need="all")},   # every session
    command=lambda work: ["recon-all", "-sd", "{in}/cross", "-base",
                          "sub-{sub}_base", *tp_flags(work), "-all"],
    outputs={"subj": Output("sub-{sub}_base/", claim=True)},
)
long = CommandStage(
    name="long", level="session",
    inputs={"cross": Input(stage="cross"), "base": Input(stage="base")},
    command=[...],
    outputs={"subj": Output("sub-{sub}_ses-{ses}.long.sub-{sub}_base/",
                            claim=True)},
)
grinder = Grinder(
    name="fs-long", version="7.4.1", stages=(cross, base, long),
    environment=Environment(image="freesurfer/freesurfer:7.4.1",
                            files={"FS_LICENSE": "~/.freesurfer/license.txt"}),
)
```

Upstream outputs are staged into `/work/in/<input name>/` like raw
inputs (links or copies), so `base` sees every `cross` subject of the
subject under one folder.

## 7. Discovery and packaging

Three sources, merged into one catalog by name:

| source | what | how it's found |
|---|---|---|
| Python packages | `Grinder` objects | entry points `brainspresso.grinders` (`importlib.metadata`, stdlib). The name is read without importing; the module is imported on use |
| manifests | `grinder.toml` (data-only grinders, BIDS-App entries) | bundled in brainspresso; `~/.brainspresso/grinders/*.toml`; `[grind] paths = [...]` in config files |
| images | a manifest inside the image | `bx grinder <image-ref> --install` runs `<entrypoint> describe` (or reads `/brainspresso/grinder.toml`) and saves the manifest under `~/.brainspresso/grinders/` |

Rules:

* A name defined twice is an error that names both sources. A config
  file entry (`[grind.alias] n4 = "pkg-name:n4"`) picks one.
* Each manifest and each `Grinder` declares `api = 1`. brainspresso
  refuses an API it doesn't know.
* A definition package depends on brainspresso only. Its tool's
  dependencies live in the environment.
* Plans record the grinder name, version and source. A task whose
  grinder is no longer installed, or no longer at that version, refuses
  to run (as today).

## 8. Environments: install and check

```
bx grinders                         # list: name, version, kind, source, installed?
bx grinder spm-segment              # options, stages, inputs, outputs, environment
bx grinder spm-segment --install    # docker pull / apptainer build / pixi install, into the cache
bx grinder spm-segment --dial-in    # runtime, image, licences, GPU; runs a tiny job
bx grinder ghcr.io/<org>/bx-n4:0.1.0 --install   # register from an image
```

A profile can swap in another environment for a site, guarded by a
version probe:

```toml
[profiles.mycluster.environments.fs-long]
host = { setup = ["module load freesurfer/7.4.1"],
         probe = ["recon-all", "--version"], expect = "7.4.1" }
```
