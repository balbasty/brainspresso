# PRIME-DE: East China Normal University (Chen)

Anatomical MRI of ten rhesus macaques, scanned under anaesthesia at the
Shanghai Key Laboratory of Magnetic Resonance of East China Normal University
(Aihua Chen). Other animals than those of the Kwok collection
([`prime-ecnu`](ecnu.md)).

<div class="glance" markdown>

| | |
|---|---|
| Command | `bx prime-ecnu-chen` |
| Folder | `PRIME-DE/ecnu-chen/` |
| Species | *Macaca mulatta* |
| Sample | 10 monkeys, 53–96 months, 5.5–10 kg, all male |
| Modalities | T1w |
| Scanner | Siemens 3 T, surface coil |
| Access | Open (S3) |
| Archive | `ecnu-chen.tar.gz` (97 MB) |
| License | CC BY-NC-SA 4.0, non-commercial use |
| Website | <https://fcon_1000.projects.nitrc.org/indi/PRIME/ecnu2.html> |

</div>

## Contents

| Key | BIDS files |
|-----|------------|
| `T1w` | `sub-<label>/ses-001/anat/sub-<label>_ses-001_run-<n>_T1w.nii.gz` |
| `meta` | `participants.tsv`: species, sex |

Subject labels have six digits (`sub-032279`).

## Conversion

See [PRIME-DE](index.md#conversion). The INDI page has no participants table:
the curated one (the `prime-data` extra) lists the subjects of the archive and
their species. Every subject is male: the page says "Sex distribution: All
male", which `participants.json` quotes as the source of the `sex` column.
Ages and weights are only given as ranges, so they are `n/a`.

## How to cite

Cite the [PRIME-DE data descriptor](index.md#how-to-cite), and acknowledge the
collection as its page asks:

> Data acquired at the Shanghai Key Laboratory of Magnetic Resonance at ECNU.
> Data collected and deposited by Yingying Zhang, Mengmeng Shao, Ziqi Wu, Bin
> Zhao, Jing Jia, Fu Zeng, Zhen Puyang.
