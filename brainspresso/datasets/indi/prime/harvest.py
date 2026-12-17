"""
Harvest of a PRIME-DE collection.

Sources:

* **s3** (`raw`): the archives of the collection on the public INDI
  bucket (`s3://fcp-indi/data/Projects/INDI/PRIME/<key>`), downloaded
  whole to `sourcedata/<key>` (no login). Downloads resume from a
  partial file, and `--if-exists refresh` compares sizes and dates
  (the ETags of these multipart uploads are no checksums). This is what
  `roast` reads (`roaster.roast_prime`).
* **nitrc** (`meta`): the tables of the collection's INDI page
  (`<INDI_PAGES>/files/<name>.csv`, no login), saved in
  `sourcedata/phenotype/`. A collection whose page has none lists
  nothing; a table that cannot be fetched is a failed download of the
  harvest, and `roast` uses the curated copy of its data package
  (brainspresso-data-nc, `data-nc` extra, or brainspresso-data-open;
  `phenotype.page_tables`, a note).

With bundled archive indexes (`index/<name>/`), `--sub` skips the
archives that hold no selected subject, and refuses subjects that none
holds (`Source.select_archives`; `subjects_in_archives`).
"""

from brainspresso.datasets.indi.prime.collection import (
    BUCKET_PREFIX,
    Collection,
)
from brainspresso.datasets.indi.prime.phenotype import PHENOTYPE_DIR
from brainspresso.datasets.indi.prime.roaster import roast_prime
from brainspresso.sources.base import RemoteEntry, SourceUnavailable
from brainspresso.sources.fcp import FCP, PROJECTS
from brainspresso.sources.nitrc import NITRC

__all__ = ["DEFAULTS", "PrimeS3", "sources"]


class PrimeS3(FCP):
    """
    The archives of a collection on `s3://fcp-indi` (whole files).

    Parameters
    ----------
    collection : Collection
        The collection (its `archives`: keys under `INDI/PRIME/`)
    **kwargs
        Options of `Source`
    """

    name = "s3"
    provides = frozenset({"raw"})
    jobs = 2

    def __init__(self, collection: Collection, **kwargs):
        super().__init__(BUCKET_PREFIX, **kwargs)
        self._collection = collection

    def subjects_in_archives(self) -> bool:
        """Return True: every subject of a collection is in its archives."""
        return True

    def archives(self) -> list[RemoteEntry]:
        """The archives of the collection, without a listing (`info`)."""
        bucket = self.bucket
        return [
            RemoteEntry(
                key,
                bucket.url(f"{PROJECTS}/{BUCKET_PREFIX}/{key}"),
                meta={"keys": ("raw",)},
            )
            for key in self._collection.archives
        ]

    def list(self, selection=None, keys=None) -> list[RemoteEntry]:
        """
        List the archives of the collection.

        One listing per archive at the top of `INDI/PRIME/`, one per
        folder of parts (`UWMadison/`: its 30 parts in one listing).

        Raises
        ------
        SourceUnavailable
            If the bucket cannot be listed, or an archive is not there
        """
        listed: dict[str, dict[str, RemoteEntry]] = {}
        out = []
        for key in self._collection.archives:
            folder, _, _ = key.rpartition("/")
            prefix = f"{folder}/" if folder else key
            if prefix not in listed:
                listed[prefix] = {e.path: e for e in self.entries(prefix)}
            found = listed[prefix].get(key)
            if found is None:
                raise SourceUnavailable(
                    f"s3://fcp-indi/{self.prefix}{key}: not found"
                )
            out.append(found)
        return out


def sources(collection: Collection) -> dict:
    """
    Return the sources of a collection.

    Parameters
    ----------
    collection : Collection

    Returns
    -------
    dict[str, Source]
        `s3` (archives, roasted by `roast_prime`) and `nitrc` (the table
        of the INDI page, no login)
    """
    urls = [p.url for p in collection.phenotypes]
    return {
        "s3": PrimeS3(collection, roaster=roast_prime),
        "nitrc": NITRC(
            {
                "meta": [
                    NITRC.entry(
                        url, f"{PHENOTYPE_DIR}/{url.rsplit('/', 1)[1]}"
                    )
                    for url in urls
                ]
            },
            login=False,
            jobs=1,
        ),
    }


#: Default sources of each key
DEFAULTS = {"raw": ["s3"], "meta": ["nitrc"]}
