# PRIME-DE: East China Normal University (Kwok)

Anatomical, resting-state functional and diffusion MRI of four rhesus macaques,
scanned under anaesthesia at the Shanghai Key Laboratory of Magnetic Resonance
of East China Normal University (Sze Chai Kwok, Yong-di Zhou).

<div class="glance" markdown>

| | |
|---|---|
| Command | `bx prime-ecnu` |
| Folder | `PRIME-DE/ecnu/` |
| Species | *Macaca mulatta* |
| Sample | 4 monkeys, 32–45 months, 3.70–4.68 kg, all male |
| Modalities | T1w, T2w, resting-state fMRI, DWI |
| Scanner | Siemens Trio 3 T, surface coil |
| Access | Open (S3) |
| Archive | `ecnu.tar.gz` (189 MB) |
| License | CC BY-NC-SA 4.0, non-commercial use |
| Website | <https://fcon_1000.projects.nitrc.org/indi/PRIME/ecnu.html> |

</div>

## Contents

| Key | BIDS files |
|-----|------------|
| `T1w` | `sub-<label>/ses-001/anat/sub-<label>_ses-001_run-<n>_T1w.nii.gz` |
| `T2w` | `sub-<label>/ses-001/anat/sub-<label>_ses-001_run-<n>_T2w.nii.gz` |
| `bold` | `sub-<label>/ses-001/func/sub-<label>_ses-001_task-resting_[acq-motioncorrection_]run-<n>_bold.nii.gz` |
| `dwi` | `sub-<label>/ses-001/dwi/sub-<label>_ses-001_run-<n>_dwi.{nii.gz,bval,bvec}` |
| `meta` | `participants.tsv`: species, sex, age, weight |

Subject labels have six digits (`sub-032209`). The `acq-motioncorrection`
runs are the scanner's motion-corrected series of the resting-state runs. The
INDI page also lists MR spectroscopy, which the archive does not hold.

## Conversion

See [PRIME-DE](index.md#conversion). The sidecars of the archive (dcm2niix)
lack `TaskName`, which is added (`resting`). The participants table is the
table of the INDI page (`ecnu-kwok.csv`).

## How to cite

Cite the [PRIME-DE data descriptor](index.md#how-to-cite), and acknowledge the
collection as its page asks:

> Data were acquired at the Shanghai Key Laboratory of Magnetic Resonance at
> ECNU. Data were collected and deposited by Qun Ye, Lei Wang, Yudian Cai, and
> Shuzhen Zuo.
