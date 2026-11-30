# Templates of the PRIME-DE collections

One folder per collection (`<site>/`, the `site` of its declaration in
`../collections.py`), for the sidecar templates named in
`Collection.sidecars` (none yet), written as top-level sidecars of the raw
dataset.

The curated participants tables of the collections are **not** here: they
are under the licence of their collections (CC BY-NC-SA 4.0 for most), not
under that of brainspresso, and live in the data packages of the repository
(`datasets/bundled.py`): `packages/brainspresso-data-nc/`
(`brainspresso_data_nc`, the `data-nc` extra: non-commercial licences and
data usage agreements) and `packages/brainspresso-data-open/`
(`brainspresso_data_open`, the `data-open` extra: MADI@700, CC BY-SA 4.0),
in `prime/<site>/`. Without them, `bx prime-<site> roast` lists the subjects
on disk with their species only when the table of the INDI page cannot be
read.
