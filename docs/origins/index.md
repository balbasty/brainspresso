# Origins

An *origin* is a public dataset that brainspresso can download and, in
most cases, convert to BIDS. Each origin is a command of `bx`
(`bx ixi`, `bx abide1`, ...), and its page describes the original study, the
data it contains, how to obtain access, and what to cite.

Origins are grouped by collection: OpenNeuro, INDI, OASIS, and datasets that
belong to no collection.

**Status** says how far brainspresso goes with each dataset:

* *converted*: downloaded, then converted to BIDS by brainspresso;
* *hosted*: already in BIDS on its host; harvest places it directly, and roast
  curates the metadata;
* *download only*: not yet converted.

## OpenNeuro

| Command | Dataset | Status | Access |
|---------|---------|--------|--------|
| [`openneuro`](openneuro.md) | Any dataset of the OpenNeuro archive | hosted | Open |

## INDI

The [International Neuroimaging Data-sharing Initiative](indi/index.md).

| Command | Dataset | Population | Status | Access |
|---------|---------|------------|--------|--------|
| [`abide1`](indi/abide1.md) | Autism Brain Imaging Data Exchange I | ASD and controls | converted | Open (S3), NITRC |
| [`abide2`](indi/abide2.md) | Autism Brain Imaging Data Exchange II | ASD and controls | converted | NITRC |
| [`acpi`](indi/acpi.md) | Addiction Connectome Preprocessed Initiative | Substance use | hosted | Open |
| [`adhd200`](indi/adhd200.md) | ADHD-200 | ADHD and controls | download only | Open |
| [`cobre`](indi/cobre.md) | COBRE | Schizophrenia and controls | converted | NITRC |
| [`corr`](indi/corr.md) | Consortium for Reliability and Reproducibility | Healthy, test-retest | download only | Open (S3), NITRC |
| [`fcon1000`](indi/fcon1000.md) | 1000 Functional Connectomes Project | Mostly healthy | hosted | Open |
| [`hbn`](indi/hbn.md) | Healthy Brain Network | Children and adolescents | hosted | Open |
| [`mpi-lemon`](indi/mpi-lemon.md) | MPI-Leipzig Mind-Brain-Body: LEMON | Healthy, young and old | hosted | Open |
| [`natview`](indi/natview.md) | Naturalistic viewing, simultaneous EEG-fMRI | Healthy | hosted | Open |
| [`nki-rs`](indi/nki-rs.md) | NKI Rockland Sample | Community lifespan sample | hosted | Open |
| [`sald`](indi/sald.md) | Southwest University Adult Lifespan Dataset | Healthy, lifespan | hosted | Open |
| [`simon`](indi/simon.md) | SIMON: one individual, ~70 sessions | Healthy, single subject | hosted | Open |
| [`slim`](indi/slim.md) | Southwest University Longitudinal Imaging Multimodal | Healthy young adults | hosted | Open |

### PRIME-DE

The [PRIMatE Data Exchange](indi/prime/index.md).

| Command | Dataset | Population | Status | Access |
|---------|---------|------------|--------|--------|
| [`prime`](indi/prime/index.md#all-collections-bx-prime) | PRIME-DE: every collection, as one multi-site dataset | Non-human primates | converted | Open |
| [`prime-amu`](indi/prime/amu.md) | PRIME-DE: Aix-Marseille Université | Rhesus macaques | converted | Open |
| [`prime-caltech`](indi/prime/caltech.md) | PRIME-DE: California Institute of Technology | Rhesus macaques | converted | Open |
| [`prime-carmen-lyon`](indi/prime/carmen-lyon.md) | PRIME-DE: Université de Lyon - CarMeN Laboratory | Cynomolgus macaques | converted (once decrypted) | Encrypted, data usage agreement |
| [`prime-ecnu`](indi/prime/ecnu.md) | PRIME-DE: East China Normal University (Kwok) | Rhesus macaques | converted | Open |
| [`prime-ecnu-chen`](indi/prime/ecnu-chen.md) | PRIME-DE: East China Normal University (Chen) | Rhesus macaques | converted | Open |
| [`prime-georgetown`](indi/prime/georgetown.md) | PRIME-DE: Georgetown University | Rhesus macaques (derivatives) | converted | Open |
| [`prime-ion`](indi/prime/ion.md) | PRIME-DE: Institute of Neuroscience | Rhesus and cynomolgus macaques | converted | Open |
| [`prime-iscmj`](indi/prime/iscmj.md) | PRIME-DE: Institut des Sciences Cognitives Marc Jeannerod | Rhesus and cynomolgus macaques | converted | Open |
| [`prime-lyon`](indi/prime/lyon.md) | PRIME-DE: Lyon Neuroscience Research Center | Rhesus macaques | converted | Open |
| [`prime-madi700`](indi/prime/madi700.md) | PRIME-DE: MADI@700 (University of Bordeaux) | Cynomolgus macaques | converted | Open |
| [`prime-mcgill`](indi/prime/mcgill.md) | PRIME-DE: McGill University | Rhesus and cynomolgus macaques | converted | Open |
| [`prime-mountsinai-p`](indi/prime/mountsinai-p.md) | PRIME-DE: Mount Sinai School of Medicine (Philips) | Rhesus and cynomolgus macaques | converted | Open |
| [`prime-mountsinai-s`](indi/prime/mountsinai-s.md) | PRIME-DE: Mount Sinai School of Medicine (Siemens) | Rhesus macaques | converted | Open |
| [`prime-neurospin`](indi/prime/neurospin.md) | PRIME-DE: NeuroSpin | Rhesus macaques | converted | Open |
| [`prime-newcastle`](indi/prime/newcastle.md) | PRIME-DE: Newcastle University | Rhesus macaques | converted | Open |
| [`prime-nimh`](indi/prime/nimh.md) | PRIME-DE: National Institute of Mental Health (Leopold & Russ) | Rhesus macaques | converted (once decrypted) | Encrypted, data usage agreement |
| [`prime-nimh-ct`](indi/prime/nimh-ct.md) | PRIME-DE: National Institute of Mental Health (Messinger) | Rhesus macaques | converted (once decrypted) | Encrypted, data usage agreement |
| [`prime-nin`](indi/prime/nin.md) | PRIME-DE: Netherlands Institute for Neuroscience | Rhesus macaques | converted | Open |
| [`prime-nki`](indi/prime/nki.md) | PRIME-DE: Nathan Kline Institute | Rhesus macaques | converted | Open |
| [`prime-ohsu`](indi/prime/ohsu.md) | PRIME-DE: Oregon National Primate Research Center, Oregon Health and Science University | Rhesus macaques | converted | Open |
| [`prime-oxford`](indi/prime/oxford.md) | PRIME-DE: University of Oxford | Rhesus macaques | converted (once decrypted) | Encrypted, agreement |
| [`prime-oxford-pm`](indi/prime/oxford-pm.md) | PRIME-DE: University of Oxford (post-mortem) | Rhesus macaques (post-mortem) | converted | Open |
| [`prime-princeton`](indi/prime/princeton.md) | PRIME-DE: Princeton NA&P Lab | Rhesus macaques | converted | Open |
| [`prime-rochester`](indi/prime/rochester.md) | PRIME-DE: University of Rochester Medical Center | Cynomolgus macaques | converted | Open |
| [`prime-rockefeller`](indi/prime/rockefeller.md) | PRIME-DE: Rockefeller University | Rhesus and cynomolgus macaques | converted | Open |
| [`prime-sbri`](indi/prime/sbri.md) | PRIME-DE: Stem Cell and Brain Research Institute | Rhesus and cynomolgus macaques | converted | Open |
| [`prime-ucdavis`](indi/prime/ucdavis.md) | PRIME-DE: University of California, Davis | Rhesus macaques | converted | Open |
| [`prime-ucdavis-amaral`](indi/prime/ucdavis-amaral.md) | PRIME-DE: University of California, Davis (Amaral and Bennett) | Rhesus macaques | converted (once decrypted) | Encrypted, ask the investigators |
| [`prime-uminn`](indi/prime/uminn.md) | PRIME-DE: University of Minnesota | Rhesus macaques | converted | Open |
| [`prime-utrecht`](indi/prime/utrecht.md) | PRIME-DE: NIN Primate Brain Bank / Utrecht University | 40 primate species (post-mortem) | converted | Open |
| [`prime-uwmadison`](indi/prime/uwmadison.md) | PRIME-DE: University of Wisconsin–Madison | Rhesus macaques | converted | Open |
| [`prime-uwo`](indi/prime/uwo.md) | PRIME-DE: University of Western Ontario | Rhesus macaques | converted | Open |

## OASIS

The [Open Access Series of Imaging Studies](oasis/index.md).

| Command | Dataset | Population | Status | Access |
|---------|---------|------------|--------|--------|
| [`oasis1`](oasis/oasis1.md) | OASIS-1, cross-sectional | Adult lifespan, dementia | converted | Open |
| [`oasis2`](oasis/oasis2.md) | OASIS-2, longitudinal | Older adults, dementia | converted | Open |
| [`oasis3`](oasis/oasis3.md) | OASIS-3, longitudinal, MRI and PET | Normal ageing, Alzheimer's disease | converted | Application, NITRC |

## Other datasets

| Command | Dataset | Population | Status | Access |
|---------|---------|------------|--------|--------|
| [`bullitt`](other/bullitt.md) | Designed Database of MR Brain Images of Healthy Volunteers | Healthy adults | converted | Open |
| [`gsp`](other/gsp.md) | Brain Genomics Superstruct Project | Healthy young adults | download only | Dataverse account |
| [`ixi`](other/ixi.md) | Information eXtraction from Images | Healthy adults | converted | Open |
| [`unc-wisconsin`](other/unc-wisconsin.md) | UNC-Wisconsin Rhesus Macaque Neurodevelopment Database | Rhesus macaques | converted | Open |

## Using a dataset

The data remains under the license and terms of use of its provider.
brainspresso does not change them. Before publishing results, check the
terms on the provider's website and cite the references given on the dataset's
page.
