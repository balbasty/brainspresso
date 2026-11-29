# Templates of the PRIME-DE collections

One folder per collection (`<site>/`, the `site` of its declaration in
`../collections.py`):

* `participants.tsv`: the participants table that `bx prime-<site> roast`
  uses when the table of the collection's INDI page is not in
  `sourcedata/phenotype/` (not harvested, not fetched) or is no longer read
  by the column map of the collection. Columns: `participant_id`, `species`
  (NCBI binomial name), `sex`, `age` (years), `weight` (kg), then the extra
  columns of the map.
  * Collections whose INDI page has a table: written from it by
    `scripts/make_prime_phenotypes.py <site> <table.csv>` (the table whose
    digest is in the map).
  * Collections whose INDI page has none: written by hand from the page
    (`ecnu-chen`: the subjects of the archive, the species and "Sex
    distribution: All male" of the page; ages and weights are not given
    per subject).
* sidecar templates named in `Collection.sidecars` (none yet), written as
  top-level sidecars of the raw dataset.

The content of these tables comes from the INDI pages of PRIME-DE
(https://fcon_1000.projects.nitrc.org/indi/indiPRIME.html) and is under the
licence of its collection (CC BY-NC-SA 4.0 for both collections here), not
under the licence of brainspresso.
