# brainspresso-prime-data

Curated participants tables of the PRIME-DE collections, used by
[brainspresso](https://github.com/balbasty/brainspresso) (`bx prime-<site>
roast`) when the table of a collection's INDI page is missing, no longer reads
as expected, or does not exist.

`pages/` (not installed) holds the participants tables of the INDI pages as
they were fetched, byte for byte: the tests of brainspresso check the column
maps of the collections against them (their digests are in the declarations).

The tables are under the licence of their collection (CC BY-NC-SA 4.0 for most
collections here, CC BY-SA 4.0 for MADI@700; see `LICENSE`), which is why they are not part of the
brainspresso package itself (MIT).

```shell
pip install ./packages/brainspresso-prime-data     # from a brainspresso checkout
pip install "brainspresso[prime-data]"              # once published
```

```python
from brainspresso_prime_data import table
table("ecnu")       # Traversable of tables/ecnu/participants.tsv, or None
```
