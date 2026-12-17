"""
Third-party tables of brainspresso whose licences allow commercial use.

Each folder is under the licence of its source (`LICENCES`; README.md):

* `ixi/`: `IXI.xls`, `bvals.txt`, `bvecs.txt` of the IXI release
  (CC BY-SA 3.0);
* `freesurfer/lut/`: lookup tables of FreeSurfer (FreeSurfer Software
  License, `freesurfer/LICENSE.txt`);
* `prime/<site>/participants.tsv`: curated participants tables of the
  PRIME-DE collections under an open licence (MADI@700: CC BY-SA 4.0).

The code of this module is under the MIT licence of brainspresso.

```python
from brainspresso_data_open import path
path("ixi/IXI.xls")         # Traversable, or None if there is no such file
```
"""

from __future__ import annotations

from importlib.resources import files

__all__ = ["LICENCES", "ROOT", "__version__", "path"]

#: Version of the package (that of `pyproject.toml`)
__version__ = "0.1.0"

#: Folder of the data
ROOT = files(__name__)

#: Folder of data -> SPDX licence of its files
LICENCES = {
    "ixi": "CC-BY-SA-3.0",
    "freesurfer": "LicenseRef-FreeSurfer",
    "prime/madi700": "CC-BY-SA-4.0",
}


def path(name: str):
    """
    Return a file of the package.

    Parameters
    ----------
    name : str
        Its path in the package (`ixi/IXI.xls`)

    Returns
    -------
    Traversable | None
        None if the package has no such file
    """
    out = ROOT
    for part in name.split("/"):
        out = out / part
    return out if out.is_file() else None
