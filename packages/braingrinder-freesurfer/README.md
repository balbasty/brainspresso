# braingrinder-freesurfer

Grinders of [FreeSurfer](https://surfer.nmr.mgh.harvard.edu), for
braingrinder and brainspresso. It lives here until it moves to a
repository of its own.

| grinder | program | outputs | releases |
|---|---|---|---|
| `synthstrip` | `mri_synthstrip` | `desc-brain_T1w`, `desc-brain_mask` | SynthStrip's own images (1.8), or FreeSurfer 7.3.0 and later (`freesurfer="8.2.0"`) |
| `synthseg` | `mri_synthseg` | `desc-synthseg_dseg`, `_volumes.tsv`, `_qc.tsv` | FreeSurfer 7.3.2 and later |

Both run on each T1w image (one unit per image). recon-all
(cross-sectional and longitudinal) and SAMSEG are to come.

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
* one module per family of commands: `synth.py` (SynthStrip, SynthSeg);
  later `recon.py`, `long.py`, `samseg.py`.

What a release can do follows from its version: `FreeSurfer.FEATURES`
gives the release each command or option appeared in, helpers leave out
options a release lacks, and grinders refuse an option a release cannot
honour (`SynthSeg(version="7.4.1", keepgeom=True)`).

## Licence

The code is MIT. FreeSurfer is not part of the package: it runs from
FreeSurfer's images, or from the user's own install, under FreeSurfer's
licence. recon-all needs a licence file (`$FS_LICENSE`, else
`~/.freesurfer/license.txt`); SynthStrip and SynthSeg do not.
