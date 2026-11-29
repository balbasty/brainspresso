# Templates of the PRIME-DE collections

One folder per collection (`<site>/`, the `site` of its declaration in
`../collections.py`), for the sidecar templates named in
`Collection.sidecars` (none yet), written as top-level sidecars of the raw
dataset.

The curated participants tables of the collections are **not** here: they
are under the licence of their collections (CC BY-NC-SA 4.0), not under that
of brainspresso, and live in a data package of their own,
`packages/brainspresso-prime-data/` (`brainspresso_prime_data`, the
`prime-data` extra). Without it, `bx prime-<site> roast` lists the subjects
on disk with their species only when the table of the INDI page cannot be
read.
