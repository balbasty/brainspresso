# brainspresso-data-nc

Third-party tables used by [brainspresso](https://github.com/balbasty/brainspresso)
whose licences **do not allow commercial use** (or whose terms are not
verified, and are treated as if they did not). They are not part of the
brainspresso package itself (MIT): `pip install "brainspresso[data-nc]"`
installs them (from a checkout: `pip install ./packages/brainspresso-data-nc`).
Without them, brainspresso still runs, with a note where a table is missing
(participants tables then list the subjects on disk only).

This package replaces `brainspresso-prime-data` (0.5.0 and earlier), whose
tables it holds (its numbering continues: 0.6.0); `brainspresso-prime-data`
0.6.0 is an empty package that installs this one and
`brainspresso-data-open` (which holds the MADI@700 table, CC BY-SA 4.0),
once both are on PyPI (from a checkout: `pip install
./packages/brainspresso-data-nc ./packages/brainspresso-data-open`).

| Folder | Contents | Licence | Used by |
|--------|----------|---------|---------|
| `fcon1000/` | `participants.tsv`: the site tables of FCON1000 merged | Creative Commons Attribution-NonCommercial, version as stated by INDI (`LicenseRef-INDI-FCP-CC-BY-NC`) | `bx fcon1000` |
| `bullitt/` | `participants.tsv`: transcribed from the PDF of the dataset | terms of the CASILab database, not verified (`LicenseRef-Bullitt-CASILab`) | `bx bullitt roast` |
| `abide/i/phenotype/`, `abide/ii/phenotype/` | data dictionaries (`*.json`) of the phenotype tables | CC BY-NC-SA 3.0 | `bx abide1`, `bx abide2 roast` |
| `prime/<site>/` | curated `participants.tsv` (and `sessions.tsv`) | CC BY-NC-SA 4.0, or the data usage agreement of the collection | `bx prime-<site> roast` |

The code of the package (`__init__.py`) is under the MIT licence of
brainspresso. The licence texts are in `LICENSES/` (and in the
`.dist-info/licenses/` folder of the installed package). `pages/` (in the
repository, not installed) holds the participants tables of the INDI pages of
the PRIME-DE collections as they were fetched (2026-11-29, unchanged): the
test fixtures of brainspresso, each under the licence of its collection
(`MADI@700.csv`: CC BY-SA 4.0).

## What "non-commercial" means for you

You may use, share and adapt these tables for non-commercial purposes only,
with attribution (below), and (ShareAlike licences) share your adaptations
under the same licence. Commercial use needs the permission of the data
providers. Install brainspresso without this package (`brainspresso` or
`brainspresso[data-open]`) to stay clear of these terms.

## Provenance and attribution

### FCON1000 (`fcon1000/participants.tsv`)

The participants tables of the 33 sites of the 1000 Functional Connectomes
Project (s3://fcp-indi/data/Projects/FCON1000/<site>/participants.tsv),
merged by `brainspresso/datasets/indi/fcon1000/make_templates.py` (columns
renamed: `handed` -> `handedness`, sex as M/F, `9999` -> n/a; site and
original label added). Licence: Creative Commons Attribution-NonCommercial, as
stated by INDI (https://fcon_1000.projects.nitrc.org/); its version is not
stated (the INDI pages of that era use CC 3.0 Unported licences). Cite Biswal
BB, Mennes M, Zuo X-N, et al. Toward discovery science of human brain
function. PNAS 107(10):4734-4739, 2010, doi:10.1073/pnas.0911855107, and
acknowledge the contributing sites.

### Bullitt (`bullitt/participants.tsv`)

Transcribed from the PDF distributed with the Designed Database of MR Brain
Images of Healthy Volunteers (Elizabeth Bullitt, J Keith Smith, Weili Lin;
CASILab, Department of Surgery, The University of North Carolina at Chapel
Hill), `Administration/Adjunct information/NormalDatabase2.pdf`, hosted on
https://data.kitware.com (collection "ITKTubeTK - Bullitt - Healthy MR
Database"): age, sex, race, handedness, vessel tree quality and remarks. The
terms of the database have not been verified; until they are, the table is
treated as non-commercial (`LicenseRef-Bullitt-CASILab`).

### ABIDE (`abide/i/phenotype/`, `abide/ii/phenotype/`)

Data dictionaries of the phenotype tables of the Autism Brain Imaging Data
Exchange (ABIDE I and II, INDI), written from the ABIDE phenotypic data
legends (https://fcon_1000.projects.nitrc.org/indi/abide/). Licence: Creative
Commons Attribution-NonCommercial-ShareAlike 3.0 Unported (the ABIDE pages,
https://creativecommons.org/licenses/by-nc-sa/3.0/). Cite Di Martino A, et
al. The autism brain imaging data exchange: towards a large-scale evaluation
of the intrinsic brain architecture in autism. Mol Psychiatry 19:659-667,
2014, doi:10.1038/mp.2013.78 (ABIDE I), and Di Martino A, et al. Enhancing
studies of the connectome in autism using the autism brain imaging data
exchange II. Sci Data 4:170010, 2017, doi:10.1038/sdata.2017.10 (ABIDE II).

### PRIME-DE (`prime/<site>/`)

Curated participants (and sessions) tables of the collections of the PRIMatE
Data Exchange (PRIME-DE), a resource of the International Neuroimaging
Data-sharing Initiative (INDI),
https://fcon_1000.projects.nitrc.org/indi/indiPRIME.html, derived from the
pages and participants tables of the collections
(`scripts/make_prime_phenotypes.py`, or by hand from the page). Each table is
under the licence of its collection. Cite the collection and Milham MP, Ai L,
Koo B, et al. An Open Resource for Non-human Primate Imaging. Neuron
100(1):61-74.e2, 2018, doi:10.1016/j.neuron.2018.08.039. Changes: columns
renamed and normalised (species as NCBI binomial names, sex as M/F, age in
years, weight in kg), subject labels in the form of the archives.

| Folder | Collection (contributors) | Licence |
|--------|---------------------------|---------|
| `prime/amu/` | [Aix-Marseille Université](https://fcon_1000.projects.nitrc.org/indi/PRIME/amu.html): Thomas Brochier, Pascal Belin, Frédéric Chavanne, Lionel Velly, Clémentine Bodin, Luc Renaud, Marc Martin, Laurence Boes, Julien Sein, Bruno Nazarian, Jean-Luc Anton | CC BY-NC-SA 4.0 |
| `prime/caltech/` | [California Institute of Technology](https://fcon_1000.projects.nitrc.org/indi/PRIME/caltech.html): Reza Rajimehr, Doris Tsao | CC BY-NC-SA 4.0 |
| `prime/carmen-lyon/` | [Université de Lyon - CarMeN Laboratory](https://fcon_1000.projects.nitrc.org/indi/PRIME/carmen-lyon.html): Emmanuelle Canet-Soulas, Justine Debatisse, Oceane Wateau, Nicolas Costes, Inés Mérida, Sophie Lancelot, Jean-Baptiste Langlois, Christelle Léon, Omer Faruk Eker, Tae-Hee Cho, Lucie Chalet, Guillaume Becker | data usage agreement of the collection (`LicenseRef-PRIME-DE-DUA`) |
| `prime/ecnu/` | [East China Normal University (Kwok)](https://fcon_1000.projects.nitrc.org/indi/PRIME/ecnu.html): Sze Chai Kwok, Yong-di Zhou | CC BY-NC-SA 4.0 |
| `prime/ecnu-chen/` | [East China Normal University (Chen)](https://fcon_1000.projects.nitrc.org/indi/PRIME/ecnu2.html): Aihua Chen | CC BY-NC-SA 4.0 |
| `prime/georgetown/` | [Georgetown University](https://fcon_1000.projects.nitrc.org/indi/PRIME/georgetown.html): Denis Archakov, Iain DeWitt, Paweł Kuśmierek, Michael Ortiz-Rios, John W. VanMeter, Mikko Sams, Iiro P. Jääskeläinen, Josef P. Rauschecker | CC BY-NC-SA 4.0 |
| `prime/ion/` | [Institute of Neuroscience](https://fcon_1000.projects.nitrc.org/indi/PRIME/ion.html): Zheng Wang | CC BY-NC-SA 4.0 |
| `prime/iscmj/` | [Institut des Sciences Cognitives Marc Jeannerod](https://fcon_1000.projects.nitrc.org/indi/PRIME/iscmj.html): Suliann Ben Hamed, Bassem Hiba | CC BY-NC-SA 4.0 |
| `prime/lyon/` | [Lyon Neuroscience Research Center](https://fcon_1000.projects.nitrc.org/indi/PRIME/crnl.html): Fadila Hadj-Bouziane, Martine Meunier, Carole Guedj | CC BY-NC-SA 4.0 |
| `prime/mcgill/` | [McGill University](https://fcon_1000.projects.nitrc.org/indi/PRIME/mcgill.html): Kelvin Mok, David Rudko, Amir Shmuel | CC BY-NC-SA 4.0 |
| `prime/mountsinai-p/` | [Mount Sinai School of Medicine (Philips)](https://fcon_1000.projects.nitrc.org/indi/PRIME/mssm1.html): Paula L. Croxson, Lazar Fleysher, Sean Froudist-Walsh | CC BY-NC-SA 4.0 |
| `prime/mountsinai-s/` | [Mount Sinai School of Medicine (Siemens)](https://fcon_1000.projects.nitrc.org/indi/PRIME/mssm2.html): Paula L. Croxson, Lazar Fleysher, Sean Froudist-Walsh, Christienne G. Damatac, Jamie Nagy | CC BY-NC-SA 4.0 |
| `prime/neurospin/` | [NeuroSpin](https://fcon_1000.projects.nitrc.org/indi/PRIME/neurospin.html): Bechir Jarraya, Stanislas Dehaene | CC BY-NC-SA 4.0 |
| `prime/newcastle/` | [Newcastle University](https://fcon_1000.projects.nitrc.org/indi/PRIME/newcastle.html): Christopher I. Petkov, Jennifer Nacef, Alexander Thiele, Colline Poirier, Fabien Balezeau, Timothy D. Griffiths, Michael Schmid, Michael Ortiz | CC BY-NC-SA 4.0 |
| `prime/nimh/` | [National Institute of Mental Health (Leopold & Russ)](https://fcon_1000.projects.nitrc.org/indi/PRIME/nimh1.html): David Leopold, Brian Russ | data usage agreement of the collection (`LicenseRef-PRIME-DE-DUA`) |
| `prime/nimh-ct/` | [National Institute of Mental Health (Messinger)](https://fcon_1000.projects.nitrc.org/indi/PRIME/nimh2.html): Adam Messinger, Benjamin Jung, Jakob Seidlitz, Leslie Ungerleider | data usage agreement of the collection (`LicenseRef-PRIME-DE-DUA`) |
| `prime/nin/` | [Netherlands Institute for Neuroscience](https://fcon_1000.projects.nitrc.org/indi/PRIME/nin.html): P. Christiaan Klink, Pieter R. Roelfsema | CC BY-NC-SA 4.0 |
| `prime/nki/` + `sessions.tsv` | [Nathan Kline Institute](https://fcon_1000.projects.nitrc.org/indi/PRIME/nki.html): Charles Schroeder, Michael P. Milham, Arnaud Falchier, Stan Colcombe, Gary Linn, Deborah Ross, Ting Xu, R. Cameron Craddock | CC BY-NC-SA 4.0 |
| `prime/ohsu/` | [Oregon National Primate Research Center, Oregon Health and Science University](https://fcon_1000.projects.nitrc.org/indi/PRIME/ohsu.html): Elinor L. Sullivan, Julian Ramirez, Eric Feczko, Jennifer Bagley, Eric Earl, Oscar Miranda-Domingue, Damien Fair | CC BY-NC-SA 4.0 |
| `prime/oxford/` | [University of Oxford](https://fcon_1000.projects.nitrc.org/indi/PRIME/oxford.html): Jerome Sallet, Rogier B. Mars, Matthew F.S. Rushworth | CC BY-NC-SA 4.0 |
| `prime/oxford-pm/` | [University of Oxford (post-mortem)](https://fcon_1000.projects.nitrc.org/indi/PRIME/oxford2.html): Rogier B. Mars, Jerome Sallet | CC BY-NC-SA 4.0 |
| `prime/princeton/` | [Princeton NA&P Lab](https://fcon_1000.projects.nitrc.org/indi/PRIME/princeton.html): Mark Pinsk, Sabine Kastner | CC BY-NC-SA 4.0 |
| `prime/rochester/` | [University of Rochester Medical Center](https://fcon_1000.projects.nitrc.org/indi/PRIME/rochester.html): Julie L. Fudge, Edmund Kwok, Keshov K. Sharma | CC BY-NC-SA 4.0 |
| `prime/rockefeller/` | [Rockefeller University](https://fcon_1000.projects.nitrc.org/indi/PRIME/rockefeller.html): Caspar M. Schwiedrzik, Winrich Freiwald, Wilbert Zarco | CC BY-NC-SA 4.0 |
| `prime/sbri/` | [Stem Cell and Brain Research Institute](https://fcon_1000.projects.nitrc.org/indi/PRIME/sbri.html): Emmanuel Procyk, Charles R.E. Wilson, Céline Amiez | CC BY-NC-SA 4.0 |
| `prime/ucdavis/` | [University of California, Davis](https://fcon_1000.projects.nitrc.org/indi/PRIME/ucdavis.html): Mark G. Baxter, Paula L. Croxson, John H. Morrison | CC BY-NC-SA 4.0 |
| `prime/ucdavis-amaral/` | [University of California, Davis (Amaral and Bennett)](https://fcon_1000.projects.nitrc.org/indi/PRIME/ucdavis-2.html): David G. Amaral, Julia Scott, Jeffrey Bennett | CC BY-NC-SA 4.0 |
| `prime/uminn/` | [University of Minnesota](https://fcon_1000.projects.nitrc.org/indi/PRIME/uminn.html): Essa Yacoub, Noam Harel | CC BY-NC-SA 4.0 |
| `prime/utrecht/` | [NIN Primate Brain Bank / Utrecht University](https://fcon_1000.projects.nitrc.org/indi/PRIME/NINPBBUtrecht.html): Ana F. Navarrete, Erwin L.A. Blezer, Orlin S. Todorov, Patrik Lindenfors, Kevin N. Laland, Simon M. Reader | CC BY-NC-SA 4.0 |
| `prime/uwmadison/` | [University of Wisconsin–Madison](https://fcon_1000.projects.nitrc.org/indi/PRIME/uwmadison.html): Ned Kalin, Drew Fox, Jonathan Oler, Rasmus Birn, Do Tromp, Andy Alexander | CC BY-NC-SA 4.0 |
| `prime/uwo/` | [University of Western Ontario](https://fcon_1000.projects.nitrc.org/indi/PRIME/uwo.html): Stefan Everling, Ravi Menon | CC BY-NC-SA 4.0 |

The MADI@700 table (CC BY-SA 4.0) is in `brainspresso-data-open`.

## Use

```python
from brainspresso_data_nc import LICENCES, path
path("prime/ecnu/participants.tsv")     # Traversable, or None
```
