# brainspresso-prime-data (deprecated)

The curated participants tables of the PRIME-DE collections, used by
[brainspresso](https://github.com/balbasty/brainspresso), moved to two
packages split by licence class:

* [`brainspresso-data-nc`](../brainspresso-data-nc) (0.6.0, which continues the
  numbering of this package): every collection under CC BY-NC-SA 4.0 or a
  data usage agreement (non-commercial use only);
* [`brainspresso-data-open`](../brainspresso-data-open): MADI@700 (CC BY-SA
  4.0).

This package (0.6.0) is empty: it only installs both, so that
`pip install -U brainspresso-prime-data` keeps every table. It holds no
module (`brainspresso_prime_data` 0.5.0 is removed by the upgrade): brainspresso
reads the tables from `brainspresso_data_nc` and `brainspresso_data_open`.
Install them instead:

```shell
pip install "brainspresso[data]"                  # both (or data-nc, data-open)
pip install ./packages/brainspresso-data-nc ./packages/brainspresso-data-open   # from a checkout
```

The `prime-data` extra of brainspresso is kept as an alias of `data`.
