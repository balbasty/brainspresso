# P8 (brainspresso/brainspresso#9): file selection on the redesigned brainfilter

The plan below was made by Fable (plan only) and accepted by the maintainer on 2026-12-01. Where Fable's plan and the
maintainer's decisions differ, the maintainer's decisions win. They are marked **[DECIDED]**.

Fable prototyped the plan against brainfilter `origin/main` at `bbf34d5`. With `Selection.select` and `Selection.keeps`
monkeypatched, 717 tests passed and 3 failed, across:

- the selection and roast tests;
- `test_golden`;
- `test_roast_scope_fuzz`.

All 3 failures were in `test_bids_select_modalities`, and each one is an intended change from §4.

## Maintainer decisions (2026-12-01)

1. **Dependency.** Pin brainfilter by full git SHA, in both `setup.cfg` and `conda.yaml`. Use the current
   `origin/main` of brainspresso/brainfilter. Take openneurofs from PyPI (`openneurofs>=0.1.0rc1`), or pin it by git SHA
   if its listing-cache fix (neuroscales/openneurofs#4) is needed and has not been released.
2. **OpenNeuro.** Replace brainspresso's GraphQL client with openneurofs. Keep brainspresso's S3 fallback for the
   latest snapshot, and its download manager, locks and manifests.
3. **Roast.** `bx roast` gains `--datatype`, `--suffix` and `--task`.
4. **`Selection`** stays brainspresso's record, with the same fields. Fingerprints and scope records must stay
   byte-identical.
5. **Listing route [DECIDED, amends Fable §0].** Use a *pruned listing*, then `Selection.select`.
   - **OpenNeuro, through openneurofs:**
     1. Resolve the tag.
     2. `fs.ls(root, detail=True)`.
     3. Run `fs.find(folder, detail=True)` only on each top-level entry that brainspresso keeps: a `sub-*` folder for
        which `Selection.could_keep(folder)` is not `False`, or an optional folder its policy wants. Top-level files
        come from the `ls`.
     4. Run `Selection.select` on the combined listing.
     - **Cost:** 1 (tag) + 1 (root) + 1 per kept folder. A filter on few subjects of a large dataset avoids one huge
       recursive listing; that was the maintainer's original goal. When nothing can be pruned (no `sub`/`ses`/
       participants condition), use one recursive `fs.find(root)`, which costs 2 requests, as today. Choose this
       automatically.
     - **Infos** (size, URLs, digest from `id`) come from the `ls`/`find` details. Never call `info()` per file.
   - **INDI and other S3:** keep the `S3Bucket`/`S3Prefix` listings (no s3fs dependency), then `Selection.select`.
     If those listers can list per prefix cheaply, apply the same pruning per subject prefix; otherwise keep one
     listing.
6. **Association [DECIDED, amends Fable §1].** brainspresso does not need to reproduce its old results. Harvest,
   compost and keys all use `associated=True` (every kind, including `data`), so sbref, m0scan, magnitudes and mrsref
   come along. Whether such files are both data and associations is open in brainspresso/brainfilter#100.
   - Compost must use the same kinds as harvest.
7. **PET blood [DECIDED].** Accept the change: `*_blood.tsv` is data, so `--suffix pet` no longer brings it. Document
   this. A blood/pet grouping is under discussion in brainspresso/brainfilter#100.
8. **Globs [DECIDED, amends Fable Q5].** Accept globs wherever brainfilter accepts them.
   - `--sub`, `--exclude-sub`, `--ses` (and `--task`, `--datatype`, `--suffix`, entity filters) may hold globs
     (`--sub "0*"`).
   - So `keeps_subject`, the `sub`/`exclude_sub` combination, and the participants/`--where` subject restriction must
     support globs with `fnmatch.fnmatchcase` on labels, after `sub-` prefix stripping. Labels with no glob
     characters keep exact and numeric matching.
   - Build the filter as `BidsFilter(sub=sub) & BidsFilter(sub=Not(exclude_sub))`. Do not use the set difference
     when any glob is present.
   - The fields are unchanged, so fingerprints are unchanged.
9. **`snapshots()`** (`bx openneuro info`) stays in brainspresso.

## 1. Mapping `Selection` → `BidsFilter`

- **The builder.** Add a private builder in `bids/select.py`: `_filter_for(key) -> BidsFilter`.
  - It is a module-level `functools.lru_cache`, keyed on a frozen snapshot of the fields.
  - `import brainfilter` happens inside the builder, with the comment `# noqa: PLC0415 (startup time of bx --help)`.
  - No state is kept on the instance, so `asdict`, `replace`, `copy`, pickle and field mutation are untouched.
- **Field by field:**
  - `ses`, `task`, `entities` → `entities={key: values}`, never as keywords, so that unknown keys pass.
  - `sub`, `exclude_sub` → see decision 8.
  - `datatype`, `suffix` → a sorted list, or `None`.
  - `include` → `include=`.
  - `exclude` → a separate `BidsFilter(exclude=...)`, applied last by brainspresso to everything kept except
    `dataset_description.json`. The reason is that brainfilter's `exclude` does not apply to associated files, while
    the old rule 5 did.
  - `folders` → never passed. Optional folders stay brainspresso policy.
  - Always pass `bidsignore=False`. Never pass `kind=`, so that `--suffix events` and orphan metadata keep working.
- **What stays in `select.py` as policy:**
  - the `Selection` dataclass and its `__post_init__`;
  - `keeps_subject`, with globs per decision 8;
  - `OPTIONAL_FOLDERS` (six, including `docs` and `logs`) and `_keeps_folder_file`;
  - `TOP_LEVEL_FILES`, and the rule that root files which are not inheritable metadata, and `phenotype/`, are always
    kept;
  - other top-level folders (`models/`) are skipped;
  - `FORMER_NAMES` and `check_former_names`.
- **What is deleted:** `BidsName`, `_parse_filename`, `_classify` and its kind constants, `_check`, `_verdicts`,
  `_fold`, `_inherits`, `_applies`, `applies`, `_hidden`, `_norm`, `COMPANIONS`, `SESSION_COMPANIONS`,
  `SIDECAR_EXTENSIONS`, `DATATYPES` and `INDEX_ENTITIES`.

## 2. Call sites

- **`Selection.select(paths)`.** Called in `bids/harvest.py:267`, `bids/compost.py:277,391`,
  `indi/harvest.py:174,202`, `roast/hosted.py:596` and `bids/keys.py:226`. Keep the same signature. The body
  partitions the listing:
  1. dataset files are kept;
  2. optional folders go through folder policy;
  3. `sub-*/…` and root sidecars go to `_filter_for(...).select(rest, associated=True)`;
  4. then `exclude` is applied.
- **`keeps(rel)`.** Called in `roast/context.py:316,322`, `roast/policy.py:174,367`, `keys.py:190`,
  `ixi/roaster.py:283`, and the prime and afni roasters. Keep the same signature; see §3.
- **`keeps(rel, partial=True)`.** Called in `policy.py:160` and `keys.py:200-219`. Replace with
  `Selection.could_keep(prefix) -> bool`, which is `could_match(prefix)` on the filter without `include`.
  - A trailing suffix token is stripped and checked against `self.suffix` in brainspresso, because `could_match`
    ignores it.
  - Optional folders go through folder policy.
  - Production code only tests `is False`.
- **`keeps_subject`.** Unchanged, apart from globs (decision 8).
- **`BidsName.parse(p)`.** Called in `harvest.py:150`, `compost.py:213`, `hosted.py:143,240`, `indi/engine.py:564`,
  `composite.py:1525` and `bids/__init__.py`. Replace with `PureBidsPath(p)`:
  - `.unit` becomes `p.recording`, when that differs from `p`;
  - `.is_metadata` becomes `kind in {"sidecar","companion","table"}`;
  - use `p.subject` for the subject.
- **`applies(m, d)`, `keys._applies`, `prime/roaster.py:839`.** Replace with
  `PureBidsPath(m).applies_to(PureBidsPath(d))`.
- **`_classify`, `_DATA`, `_META` in `keys.py`.** Replace with `.kind`: `data` and `other` map to data; `sidecar`,
  `companion` and `table` map to metadata.
- **`key.bare._check(name, missing=False)`.** Replace with `key.bare.matches(path)`, a thin new method over
  `f.matches`.
- **`_check(missing=True)`.** Replace with `Selection.may_apply(path)`; see §3.
- **`INDEX_ENTITIES` in `hosted.py:365`.** Replace with a local constant of six entries, equal to brainfilter's.
- **`keys._restrict`.** It must intersect a base `suffix`/`datatype`/`task` with the key's value, where today
  `replace` overwrites it.

## 3. Roast

`Selection.keeps(rel)` applies the dataset-file, hidden and folder policy first, then:

- **data and other files:** `f.matches(rel)`;
- **a sidecar, `.bval` or `.bvec` in a datatype folder that names an image**
  (`p.with_extension(".nii.gz").kind == "data"`): `f_without_include.matches(rel)`. It takes its image's verdict,
  which fixes the `task=` bug: under `task=rest`, `sub-01/anat/sub-01_T1w.json` is now `False`;
- **other metadata** (companions, tables, sidecars above the datatype folder): `may_apply(rel)`.
  - `may_apply` is `matches` on a filter built from only the entity filters the name has, minus `recording` and
    `space`.
  - The datatype counts only if the name has one.
  - The suffix counts only if the name is an image's sidecar.

**New options.**

- `datasets/options.py` gains `RoastFilterOptions(datatype, suffix, task)` in the Filters panel. Register it in
  `STANDARD` and in the roast groups (`datasets/base.py`, around line 925).
- `Dataset.roast` passes the options to `make_context(**filters)`, and `hosted_selection` includes them.
- Config and env support come from `OptionGroup`.
- Docs to update: `docs/guide/selection.md`, the roast guide, and the option table in the architecture doc.

## 4. Intended behaviour changes (document them)

1. **PET blood:** `--suffix pet` no longer brings `*_blood.tsv` (decision 7).
2. **`--include`** tests every kind of file, so `--include "*.json"` selects the JSON files.
3. **A companion asked for by suffix** no longer drags in the other companions of its folder. A kept companion brings
   `sessions.tsv`, not `scans.tsv`.
4. **Roast sidecars** in a datatype folder follow their image.
5. **MEG calibration and crosstalk files** are data, and are judged strictly.
6. **Claims** are two-valued: tests asserting `is True`/`is None` become `is not False`.
7. **The token:** without `--token`, openneurofs also reads `OPENNEURO_API_KEY` and the keyring.
8. **Grouped images:** with `associated=True`, sbref, m0scan, magnitudes and mrsref come with their recordings
   (decision 6).
9. **Globs:** glob labels are accepted in every selection option (decision 8).
10. **Top-level sidecars under `--exclude-sub` [review of #9, DECIDED]:** `exclude_sub` is a plain `Not(exclude_sub)`,
    so a top-level sidecar, of no subject, is kept when the other filters match it, whatever the listing holds (the
    former selection dropped one that applied to excluded subjects only). Pruned and whole listings then select
    alike. Harness class `exclude-sub-top`.
11. **Hosted roasts follow their listing [review of #9, DECIDED]:** their context judges `sub`, `exclude_sub` and
    `ses`; which metadata `--datatype`, `--suffix` and `--task` keep, the selection of the listing tells (a sidecar
    inherited by the images kept, the sidecars of an sbref or of the blood that come along), as on harvest. Source
    roasters judge each output without a listing (`keeps`): a sidecar inherited in the folder of its images
    (`sub-01_bold.json`) gets the verdict of the file it names (`--task rest`: dropped).

**Follow-up of the review (implemented).** A sidecar stands for a data file the listing lacks only if the filters
match that file (`include` brings nothing else); the sidecar of a data file follows it in keys too, and
`*_blood.json` follows `*_blood.tsv`; `could_keep` rules out by suffix only claims of data files; key metadata is
judged with the base filters. The parity harness runs the former selection (`tests/legacy_select.py`) instead of
`tests/data/select_parity.json` (dropped); `legacy_select.py` is to be deleted one release after the merge, replaced
by a small golden of the new selection. OpenNeuro lists the subject folders kept one by one only when at most 8 are
kept, or at most a quarter of them (else one recursive request), never for `--ses` alone, retries 429, and keeps
its own timeouts (`openneurofs < 0.2`). An optional folder asked for is listed whole.

## 5. OpenNeuro (`sources/openneuro.py`)

- **Deleted:** `OpenNeuroAPI.query`, `latest_tag` and `files`.
- **Kept:** `Snapshot`, `check_dataset_id`, `digests_from_annex_key`, `list_s3`, `_read_tag`, the `OpenNeuro` source,
  and the error classes.
- **New: `_list_api(dataset, tag, url, token, selection) -> Snapshot`.** It is sync, run through `asyncio.to_thread`,
  so that `list_snapshot` stays async.
  - The filesystem is `fsspec.filesystem("openneuro", url=url, token=token, skip_instance_cache=True)`, with the
    import done lazily.
  - The tag is resolved as `tag or fs.info(dataset)["name"].partition("@")[2]`.
  - The listing is the pruned listing of decision 5.
- **One `RemoteEntry` per info:**
  - `path`: relative to the root;
  - `size`;
  - `url`: `info["urls"][0]`, else the existing `crn/.../files/a:b` URL;
  - `digests`: from `info["id"]` when `annexed`.
- **Errors and retries stay brainspresso's.** Wrap the calls in 4 attempts with backoff.
  - `aiohttp.ClientError`, timeouts and 5xx responses raise `APIUnavailable`, which falls back to S3 when no tag was
    given.
  - `FileNotFoundError` raises `OpenNeuroError`.
- **`--tag draft`** becomes `ds@draft`. It needs a token, and has no S3 fallback.
- **`--insecure` and proxy settings:** check that openneurofs honours them (it uses `trust_env=True`). If it does
  not, note it for an upstream issue.
- **Tests.** The fake GraphQL server serves recorded JSON from `tests/data/openneuro/`, covering the latest tag, the
  tree/recursive files, an unknown snapshot, and a 503. Assert:
  - the request counts of decision 5;
  - size, url and digest per entry;
  - the S3 fallback;
  - the token header.

  Add one live test, skipped by default. openneuro.org is reachable from this machine, with
  `SSL_CERT_FILE=/root/.ccr/ca-bundle.crt`.

## 6. Parity and safety

- **Harness.** Rewrite `tests/test_brainfilter_parity.py` in commit 1. It compares the old and the new `select`,
  `keeps` and claims on `FLAT`, `MODALITIES`, and a seeded fuzz of 4000 filter × listing draws. The fuzz pool adds
  sbref, BrainVision, asl/m0scan, fmap, bval, phenotype, non-BIDS files and glob labels.
  - Each difference must fall into a named class from §4.
  - Anything unclassified fails.
- **Before the old code is deleted,** dump its results to `tests/data/select_parity.json`. After deletion, compare
  against that file.
- **Invariants to test:**
  - `select(select(L)) == select(L)`;
  - every path of `select(L)` has `keeps(p) is not False`;
  - `could_keep(dir) is False` means nothing below it is selected;
  - a sidecar and its image get equal `keeps`.
- **Records.** Add `tests/test_selection_record.py`, written on the old code. It pins literal strings for:
  - `KeySelection.fingerprint()`;
  - `RoastPolicy.scope`;
  - the manifest `filters`;
  - a pickle round trip;
  - `replace`;
  - `copy` followed by mutation.
- **Goldens.** `test_golden.py` and `test_roast_scope_fuzz.py` must pass unchanged.

## 7. Startup time and CI

- **Imports.** `import brainfilter` costs about 110 ms, and fsspec about 75 ms. Import brainfilter, openneurofs and
  fsspec only inside functions.
- **Startup tests.** Extend `test_root_help_imports_no_dataset` to assert that `brainfilter`, `fsspec` and
  `openneurofs` are absent after `bx --help`. Add the same check for `bx openneuro --help`.
- **Platforms.** Windows and macOS are already in the CI matrix. Pass only `/`-separated relative strings to
  brainfilter.
- **Speed.** Add a slow-marked test capping `select` on 130k paths at 2.5× the old time.

## 8. Commits

Each commit keeps the suite green.

1. **deps:** bump the brainfilter pin and add openneurofs. Rewrite the parity harness against a new, unused
   `bids/_bf.py` (the builder, `select`, `keeps`, `could_keep`).
2. **test:** the record pins and the startup import assertions.
3. **`Selection.select` on brainfilter.** Keep the old body as `_select_legacy` for the harness. Update the blood
   test.
4. **`keeps`, `could_keep`, `may_apply` and `KeySelection`** (`kind`, `applies_to`, the `_restrict` intersection).
   Add the bug test: `roast(keys={"T1w","func"}, task="rest")`.
5. **Globs** in `keeps_subject`, `sub`/`exclude_sub` and the participants restriction (decision 8).
6. **`BidsName` and `applies` call sites** move to `PureBidsPath`.
7. **Delete the legacy code.** Freeze `select_parity.json`, and move `bids/_bf.py` into `select.py`.
8. **`bx roast --datatype/--suffix/--task`,** with docs and config tests.
9. **OpenNeuro on openneurofs,** with the pruned listing and recorded tests.
10. **docs:** `architecture.md` §3, the selection guide, and the change list from §4.

## Risks

- **brainfilter's private `_ignores`.** Use `bool(f.select([p]))` instead, if it stays private.
- **openneurofs has no retry.** brainspresso retries around it.
- **Association drift** in later brainfilter versions. The frozen parity file fails on a pin bump.
- **`may_apply`** hard-codes `recording` and `space`. Pin this with the harness.
- **Roast filters reaching hosted roasts.** Covered by the tests of commit 8.
