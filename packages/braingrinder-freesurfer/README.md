# braingrinder-freesurfer

Grinders of [FreeSurfer](https://surfer.nmr.mgh.harvard.edu), for
braingrinder and brainspresso. It lives here until it moves to a
repository of its own.

| grinder | program | unit | outputs | releases |
|---|---|---|---|---|
| `freesurfer` | `recon-all -all` | session | the FreeSurfer subject, `sub-01_ses-1/` (needs the licence file) | 6.0 and later |
| `samseg` | `run_samseg` | session | `sourcedata/samseg/sub-01_ses-1/`, and its segmentation as `desc-samseg_dseg` | 7.1.1 and later |
| `synthstrip` | `mri_synthstrip` | T1w image | `desc-brain_T1w`, `desc-brain_mask` | SynthStrip's own images (1.8), or FreeSurfer 7.3.0 and later (`freesurfer="8.2.0"`) |
| `synthseg` | `mri_synthseg` | T1w image | `desc-synthseg_dseg`, `_volumes.tsv`, `_qc.tsv` | FreeSurfer 7.3.2 and later |

`freesurfer` averages the T1w images of a session, and can refine the
pial surface with its T2w or FLAIR (`t2pial`, `flairpial`); `samseg`
segments one or several contrasts together (`contrasts=("T1w",
"FLAIR")`). The longitudinal stream of recon-all is to come.

```python
from braingrinder_freesurfer import SynthSeg

SynthSeg(version="8.2.0", parc=True).grind("/data/ds")
# -> /data/ds/derivatives/synthseg-8.2.0/sub-*/anat/*_desc-synthseg_dseg.nii.gz
```

## Layout

* `tool.py`: `FreeSurfer`, everything its releases share (the licence
  file, `SUBJECTS_DIR`, finding `$FREESURFER_HOME`, the helpers of its
  commands), and `SynthStripRelease` for SynthStrip's own images;
* `versions.py`: one small class per release (its version and image),
  and the tables of releases. **Adding a release is adding a class
  there.**
* `config.py`, `grinder.py`: the options and the base every FreeSurfer
  grinder shares (the release is an option; the derivative folder is
  named after it, so outputs of two releases never mix);
* one module per family of commands: `recon.py` (recon-all), `samseg.py`
  (SAMSEG), `synth.py` (SynthStrip, SynthSeg); later `long.py`.

What a release can do follows from its version: `FreeSurfer.FEATURES`
gives the release each command or option appeared in, helpers leave out
options a release lacks, and grinders refuse an option a release cannot
honour (`SynthSeg(version="7.4.1", keepgeom=True)`).

## Licence

The code is MIT. FreeSurfer is not part of the package: it runs from
FreeSurfer's images, or from the user's own install, under FreeSurfer's
licence. recon-all needs a licence file (`$FS_LICENSE`, else
`~/.freesurfer/license.txt`, or the tool's installation: `files =
{FS_LICENSE = ...}`): without one, its task fails at once and says where
to get it. SynthStrip, SynthSeg and SAMSEG do not need it.

## Known issues

* SynthSeg of FreeSurfer 7.3.2 with `threads` of 2 or more died of
  `std::bad_alloc` on a machine with 15 GB of memory (one thread works,
  in about 6 minutes on a CPU). Other releases are not checked yet.

## Tests

Stand-ins for FreeSurfer's programs (`tests/fake/`) check the command
lines and outputs. SynthStrip also runs for real in its image (docker,
0.4 GB; in CI), and SynthSeg in FreeSurfer 7.3.2's image where it has
been pulled (`docker pull freesurfer/freesurfer:7.3.2`: 22.5 GB).
