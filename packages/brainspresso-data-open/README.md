# brainspresso-data-open

Third-party tables used by [brainspresso](https://github.com/brainspresso/brainspresso)
whose licences allow commercial use. They are not part of the brainspresso
package itself (MIT): `pip install "brainspresso[data-open]"` installs them
(from a checkout: `pip install ./packages/brainspresso-data-open`). Without
them, brainspresso still runs, with a note where a table is missing.

| Folder | Contents | Licence | Used by |
|--------|----------|---------|---------|
| `ixi/` | `IXI.xls` (demographics), `bvals.txt`, `bvecs.txt` (diffusion gradients) | CC BY-SA 3.0 | `bx ixi roast` |
| `freesurfer/lut/` | `FreeSurferColorLUT.txt`, `colortable_desikan_killiany.txt`, `Simple_surface_labels2005.txt`, `Simple_surface_labels2009.txt` | FreeSurfer Software License 1.0 | FreeSurfer derivatives of `bx abide1`, `bx oasis1`, `bx oasis3 roast` |
| `prime/madi700/` | `participants.tsv` | CC BY-SA 4.0 | `bx prime-madi700 roast` |

The code of the package (`__init__.py`) is under the MIT licence of
brainspresso. The licence texts are in `LICENSES/` (and in the
`.dist-info/licenses/` folder of the installed package).

## Provenance and attribution

### IXI (`ixi/`)

Copies, unchanged, of files of the original release of the IXI dataset
(IXI – Information eXtraction from Images, EPSRC GR/S21533/02), which is no
longer online (https://brain-development.org/ixi-dataset/). NITRC-IR, which
hosts the images today, does not host them: `bx ixi roast` uses them when
`sourcedata/` has none. Licence: Creative Commons Attribution-ShareAlike 3.0
Unported (CC BY-SA 3.0), https://creativecommons.org/licenses/by-sa/3.0/
(see `ixi/DATA_LICENSE.md`).

### FreeSurfer lookup tables (`freesurfer/lut/`)

Colour lookup tables of FreeSurfer (https://surfer.nmr.mgh.harvard.edu/),
unchanged, used to write the `atlas-*_dseg.tsv` tables of FreeSurfer
derivatives. FreeSurfer is maintained by The General Hospital Corporation
(MGH), Boston MA, USA.

All or portions of this licensed product (such portions are the "Software")
have been obtained under license from The General Hospital Corporation "MGH"
and are subject to the following terms and conditions: the FreeSurfer
Software License Agreement, Version 1.0 (February 2011), whose full text is
in `freesurfer/LICENSE.txt` (installed with the tables) and
`LICENSES/LicenseRef-FreeSurfer.txt`
(https://raw.githubusercontent.com/freesurfer/freesurfer/dev/LICENSE.txt).

### PRIME-DE: MADI@700 (`prime/madi700/`)

Participants table of the MADI@700 collection (University of Bordeaux: Alex
Valcourt Caron, Nadège Corbin, Adrien Boissenin, Ankur Gupta, Tho-Hai Nguyen,
Serge Anandra, Sylvain Miraux, Maxime Descoteaux, Laurent Petit, Fabien B
Wagner) of the PRIMatE Data Exchange (PRIME-DE), a resource of the
International Neuroimaging Data-sharing Initiative (INDI),
https://fcon_1000.projects.nitrc.org/indi/PRIME/MADI@700.html. Licence:
Creative Commons Attribution-ShareAlike 4.0 (CC BY-SA 4.0, the description
of the archive; its INDI page says CC BY 4.0),
https://creativecommons.org/licenses/by-sa/4.0/. Cite the collection and
Milham et al., An Open Resource for Non-human Primate Imaging, Neuron
100(1):61-74.e2, 2018, doi:10.1016/j.neuron.2018.08.039. Changes: columns
renamed and normalised (species as NCBI binomial names, sex as M/F, age in
years, weight in kg), subject labels in the form of the archive.

## Use

```python
from brainspresso_data_open import LICENCES, path
path("ixi/IXI.xls")     # Traversable, or None if there is no such file
LICENCES["ixi"]         # "CC-BY-SA-3.0"
```
