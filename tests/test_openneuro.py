"""
Tests for the S3 lister and the OpenNeuro client, against local mock
servers (no network access needed).
"""

import asyncio
import json
import os
import re
import socket
import threading
from pathlib import Path
from xml.sax.saxutils import escape

import fsspec
import pytest
from aiohttp import web
from cli_utils import bx
from openneurofs import _auth

from brainspresso.bids.harvest import check_selected_subjects
from brainspresso.bids.select import Selection
from brainspresso.errors import SubjectsNotFound
from brainspresso.sources import openneuro as openneuro_mod
from brainspresso.sources.openneuro import (
    APIUnavailable,
    OpenNeuro,
    OpenNeuroAPI,
    OpenNeuroError,
    _entry,
    digests_from_annex_key,
    list_snapshot,
)
from brainspresso.sources.s3 import S3Bucket, S3Object, parse_s3_url

#: Answers of the OpenNeuro GraphQL API for ds000001 1.0.0, recorded
#: from openneuro.org (the queries of openneurofs)
RECORDED = Path(__file__).parent / "data" / "openneuro"

# ----------------------------------------------------------------------
#   Mock servers
# ----------------------------------------------------------------------


def serve(app):
    """Run an aiohttp app in a thread; return (base_url, stop)"""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    loop = asyncio.new_event_loop()
    runner = web.AppRunner(app)
    started = threading.Event()

    def run():
        asyncio.set_event_loop(loop)
        loop.run_until_complete(runner.setup())
        loop.run_until_complete(web.SockSite(runner, sock).start())
        started.set()
        loop.run_forever()

    threading.Thread(target=run, daemon=True).start()
    started.wait(10)

    def stop():
        loop.call_soon_threadsafe(loop.stop)

    return f"http://127.0.0.1:{port}", stop


KEYS = {
    "ds000001/CHANGES": b"1.0.2 2024-01-01\n  - fix\n1.0.1 2023-01-01\n",
    "ds000001/dataset_description.json": b'{"Name": "x"}',
    "ds000001/participants.tsv": b"participant_id\tage\nsub-01\t30\n",
    "ds000001/sub-01/anat/sub-01_T1w.nii.gz": b"\x00" * 100,
    "ds000001/sub-01/anat/sub-01_T1w.json": b"{}",
}


@pytest.fixture(scope="module")
def s3():
    """Fake S3: ListObjectsV2 with pagination (2 keys per page)"""
    state = {"requests": 0}

    async def list_objects(request):
        state["requests"] += 1
        bucket = request.match_info["bucket"]
        if bucket == "elsewhere" and not request.path.startswith("/eu/"):
            return web.Response(
                status=301, headers={"x-amz-bucket-region": "eu-west-1"}
            )
        if bucket == "private":
            return web.Response(status=403)
        prefix = request.query.get("prefix", "")
        keys = sorted(k for k in KEYS if k.startswith(prefix))
        start = int(request.query.get("continuation-token", 0))
        page = keys[start : start + 2]
        truncated = start + 2 < len(keys)
        contents = "".join(
            f"<Contents><Key>{escape(k)}</Key>"
            f"<LastModified>2024-01-19T03:59:10.000Z</LastModified>"
            f"<ETag>&quot;{'a' * 32 if i % 2 == 0 else 'b' * 32 + '-3'}"
            f"&quot;</ETag><Size>{len(KEYS[k])}</Size></Contents>"
            for i, k in enumerate(page)
        )
        token = (
            f"<NextContinuationToken>{start + 2}</NextContinuationToken>"
            if truncated
            else ""
        )
        xml = (
            '<?xml version="1.0" encoding="UTF-8"?>'
            '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/'
            '2006-03-01/">'
            f"<Name>{bucket}</Name><IsTruncated>{str(truncated).lower()}"
            f"</IsTruncated>{token}{contents}</ListBucketResult>"
        )
        return web.Response(text=xml, content_type="application/xml")

    async def get_object(request):
        key = request.match_info["key"]
        if key not in KEYS:
            raise web.HTTPNotFound()
        return web.Response(body=KEYS[key])

    app = web.Application()
    app.router.add_get("/eu/{bucket}", list_objects)
    app.router.add_get("/{bucket}", list_objects)
    app.router.add_get("/{bucket}/{key:.+}", get_object)
    url, stop = serve(app)
    yield url, state
    stop()


def recorded(name: str) -> dict:
    return json.loads((RECORDED / f"{name}.json").read_text())


def subtree(tree: str) -> dict:
    """The recursive listing of a subject folder (names below it)."""
    root = recorded("root")["data"]["snapshot"]["files"]
    folder = next(f["filename"] for f in root if f["id"] == tree)
    files = recorded("recursive")["data"]["snapshot"]["files"]
    return {
        "data": {
            "snapshot": {
                "files": [
                    {**f, "filename": f["filename"][len(folder) + 1 :]}
                    for f in files
                    if f["filename"].startswith(folder + "/")
                ]
            }
        }
    }


@pytest.fixture(scope="module")
def graphql_server():
    """
    Fake OpenNeuro GraphQL API, serving the recorded answers.

    It counts the requests by kind (`latest`, `snapshots`, `ls` of the
    top level, `find` of the snapshot, `tree` of a folder), records the
    `Authorization` headers, and answers `state["status"]` (503) to the
    next `state["fail"]`
    requests.
    """
    state = {
        "queries": [],
        "auth": [],
        "requests": {},
        "fail": 0,
        "status": 503,
    }

    async def handler(request):
        query = (await request.json())["query"]
        state["queries"].append(query)
        state["auth"].append(request.headers.get("Authorization"))
        if state["fail"]:
            state["fail"] -= 1
            return web.Response(status=state["status"])
        if "snapshots" in query:
            kind, body = "snapshots", recorded("snapshots")
        elif "latestSnapshot" in query:
            kind, body = (
                "latest",
                recorded(
                    "unknown-dataset" if "ds999999" in query else "latest"
                ),
            )
        elif '"1.0.0"' not in query:
            kind, body = "find", recorded("unknown")
        elif "tree:" in query:
            tree = re.search(r'tree: "([^"]+)"', query)[1]
            kind, body = "tree", subtree(tree)
        elif "recursive: true" in query:
            kind, body = "find", recorded("recursive")
        else:
            kind, body = "ls", recorded("root")
        state["requests"][kind] = state["requests"].get(kind, 0) + 1
        return web.json_response(body)

    app = web.Application()
    app.router.add_post("/crn/graphql", handler)
    url, stop = serve(app)
    yield f"{url}/crn/graphql", state
    stop()


@pytest.fixture
def graphql(graphql_server, monkeypatch):
    """The fake API, its counters cleared; no retry waits, no token."""
    url, state = graphql_server
    state.update(queries=[], auth=[], requests={}, fail=0, status=503)
    monkeypatch.setattr(openneuro_mod, "BACKOFF", 0)
    monkeypatch.delenv("OPENNEURO_API_KEY", raising=False)
    monkeypatch.setattr(
        "openneurofs._auth.resolve_token", lambda token=None: token
    )
    monkeypatch.setattr(
        "openneurofs._fs.resolve_token", lambda token=None: token
    )
    return url, state


# ----------------------------------------------------------------------
#   S3
# ----------------------------------------------------------------------


def test_parse_s3_url():
    assert parse_s3_url("s3://fcp-indi/data/Projects/ABIDE/") == (
        "fcp-indi",
        "data/Projects/ABIDE/",
    )
    assert parse_s3_url("https://s3.amazonaws.com/openneuro.org/ds1/x") == (
        "openneuro.org",
        "ds1/x",
    )
    with pytest.raises(ValueError):
        parse_s3_url("ftp://x/y")


def test_s3_object_md5():
    assert S3Object("k", 1, etag='"' + "a" * 32 + '"').md5 == "a" * 32
    assert S3Object("k", 1, etag='"' + "a" * 32 + '-4"').md5 is None
    assert S3Object("k", 1).md5 is None


def test_s3_list_paginates(s3):
    url, state = s3
    state["requests"] = 0
    bucket = S3Bucket("openneuro.org", endpoint=url)
    objs = bucket.list_all("ds000001/")
    assert [o.key for o in objs] == sorted(KEYS)
    assert state["requests"] == 3  # 5 keys, 2 per page
    assert objs[0].size == len(KEYS[objs[0].key])
    assert objs[0].mtime.year == 2024
    assert bucket.url("ds000001/a b.nii") == (
        f"{url}/openneuro.org/ds000001/a%20b.nii"
    )


def test_s3_region_redirect(s3):
    url, _ = s3
    # emulate AWS: redirect, then the regional endpoint answers
    seen = []

    class Regional(S3Bucket):
        @property
        def base_url(self):
            seen.append(self.region)
            prefix = "/eu" if self.region == "eu-west-1" else ""
            return f"{url}{prefix}/{self.bucket}"

    bucket = Regional("elsewhere")
    objs = bucket.list_all("ds000001/")
    assert len(objs) == len(KEYS)
    assert bucket.region == "eu-west-1"
    assert seen[0] is None and seen[-1] == "eu-west-1"


def test_s3_private_bucket(s3):
    url, _ = s3
    with pytest.raises(PermissionError):
        S3Bucket("private", endpoint=url).list_all("")


# ----------------------------------------------------------------------
#   OpenNeuro
# ----------------------------------------------------------------------


def test_digests_from_annex_key():
    sha = "c" * 64
    assert digests_from_annex_key(f"SHA256E-s100--{sha}.nii.gz") == {
        "sha256": sha
    }
    assert digests_from_annex_key(f"SHA256-s100--{sha}") == {"sha256": sha}
    assert digests_from_annex_key("MD5E-s5--" + "D" * 32 + ".json") == {
        "md5": "d" * 32
    }
    assert digests_from_annex_key("not-a-key") == {}
    assert digests_from_annex_key(None) == {}


def listed(name: str = "recursive") -> dict:
    return {
        f["filename"]: f
        for f in recorded(name)["data"]["snapshot"]["files"]
        if not f["directory"]
    }


def test_recorded_subtree():
    # the recursive listing of a folder is the snapshot's, below it
    root = recorded("root")["data"]["snapshot"]["files"]
    tree = next(f["id"] for f in root if f["filename"] == "sub-01")
    assert subtree(tree)["data"] == recorded("tree-sub-01")["data"]


def test_graphql_snapshot_files(graphql):
    url, state = graphql
    snap = asyncio.run(list_snapshot("ds000001", "1.0.0", url=url))
    assert snap.source == "graphql" and snap.tag == "1.0.0"
    assert state["requests"] == {"find": 1}  # one recursive listing
    files = {f.path: f for f in snap.files}
    assert set(files) == set(listed())
    # sizes, URLs and checksums from the listing
    for path, record in listed().items():
        entry = files[path]
        assert entry.size == int(record["size"])
        assert entry.url == record["urls"][0]
        assert entry.digests == (
            digests_from_annex_key(record["id"]) if record["annexed"] else {}
        )
    t1 = files["sub-01/anat/sub-01_T1w.nii.gz"]
    assert t1.size == 5663237
    assert t1.digests == {"md5": "4608ffbd6b78ce3a325eb338fa556589"}
    assert files["dataset_description.json"].digests == {}


def test_graphql_url_of_a_file_without_one():
    # no URL: the snapshot file endpoint (the draft's has no snapshot)
    info = {
        "name": "ds000001@1.0.1/sub-01/anat/sub-01_T1w.json",
        "size": "5",
        "type": "file",
        "annexed": True,
        "urls": [],
        "id": "MD5E-s5--" + "d" * 32 + ".json",
    }
    url = "https://openneuro.org/crn/graphql"
    entry = _entry("ds000001", "1.0.1", url, "ds000001@1.0.1", info)
    assert entry.url == (
        "https://openneuro.org/crn/datasets/ds000001/snapshots/1.0.1/"
        "files/sub-01%3Aanat%3Asub-01_T1w.json"
    )
    assert entry.size == 5 and entry.digests == {"md5": "d" * 32}
    info["name"] = "ds000001@draft/sub-01/anat/sub-01_T1w.json"
    entry = _entry("ds000001", "draft", url, "ds000001@draft", info)
    assert entry.url == (
        "https://openneuro.org/crn/datasets/ds000001/"
        "files/sub-01%3Aanat%3Asub-01_T1w.json"
    )


def test_graphql_latest_tag(graphql):
    url, state = graphql
    snap = asyncio.run(list_snapshot("ds000001", url=url))
    assert snap.tag == "1.0.0"  # resolved, then files listed
    assert state["requests"] == {"latest": 1, "find": 1}
    tags = [
        s["tag"]
        for s in asyncio.run(OpenNeuroAPI(url=url).snapshots("ds000001"))
    ]
    assert tags == [
        s["tag"] for s in recorded("snapshots")["data"]["dataset"]["snapshots"]
    ]
    assert "1.0.0" in tags


def test_pruned_listing(graphql):
    url, state = graphql
    full = asyncio.run(list_snapshot("ds000001", url=url)).files
    for sub, trees in ((["01"], 1), (["01", "02"], 2), (["0[12]"], 2)):
        state["requests"] = {}
        selection = Selection(sub=sub)
        snap = asyncio.run(
            list_snapshot("ds000001", url=url, selection=selection)
        )
        # the tag, the top level, one per subject kept
        assert state["requests"] == {"latest": 1, "ls": 1, "tree": trees}
        paths = [f.path for f in snap.files]
        assert not any(p.startswith(("sub-03/", ".datalad/")) for p in paths)
        # the same files as from the whole snapshot, with their details
        assert selection.select(paths) == selection.select(
            [f.path for f in full]
        )
        details = {f.path: f for f in full}
        assert all(f == details[f.path] for f in snap.files)


def test_pruned_listing_without_pruning(graphql):
    url, state = graphql
    # no subject filter: one recursive listing
    asyncio.run(
        list_snapshot(
            "ds000001", url=url, selection=Selection(datatype=["anat"])
        )
    )
    assert state["requests"] == {"latest": 1, "find": 1}
    # `--ses` alone rules no subject folder out: the same
    state["requests"] = {}
    asyncio.run(
        list_snapshot("ds000001", url=url, selection=Selection(ses=["1"]))
    )
    assert state["requests"] == {"latest": 1, "find": 1}


@pytest.mark.parametrize(
    "kwargs, requests",
    [
        # few subjects kept: one request each
        ({"sub": ["01"]}, {"latest": 1, "ls": 1, "tree": 1}),
        ({"sub": ["0[1-4]"]}, {"latest": 1, "ls": 1, "tree": 4}),
        (
            {"sub": [f"{i:02d}" for i in range(1, 9)]},
            {"latest": 1, "ls": 1, "tree": 8},
        ),
        # more than 8 and more than a quarter of the 16: one recursive listing
        ({"sub": ["0*"]}, {"latest": 1, "ls": 1, "find": 1}),
        ({"exclude_sub": ["01"]}, {"latest": 1, "ls": 1, "find": 1}),
        # none ruled out
        ({"exclude_sub": ["99"]}, {"latest": 1, "ls": 1, "find": 1}),
    ],
)
def test_pruned_listing_threshold(graphql, kwargs, requests):
    url, state = graphql
    selection = Selection(**kwargs)
    snap = asyncio.run(list_snapshot("ds000001", url=url, selection=selection))
    assert state["requests"] == requests
    full = [
        f["filename"]
        for f in recorded("recursive")["data"]["snapshot"]["files"]
        if not f["directory"]
    ]
    assert selection.select([f.path for f in snap.files]) == selection.select(
        full
    )


def test_session_timeouts():
    # no limit on a whole request (a long recursive listing), on the
    # connection and on each read, as before openneurofs
    fs = fsspec.filesystem("openneuro", skip_instance_cache=True)
    openneuro_mod._open(fs)
    try:
        assert fs._session.timeout == openneuro_mod.TIMEOUT
        assert fs._session.timeout.total is None
    finally:
        openneuro_mod._close(fs)
    assert fs._session.closed


def test_pruned_listing_by_participants(graphql, monkeypatch):
    url, state = graphql
    seen = []

    def resolve(entries, selection, where):
        seen.append(([e.path for e in entries], list(where)))
        selection.sub = {"02"}
        return selection

    monkeypatch.setattr(openneuro_mod, "resolve_participants", resolve)
    selection = Selection(exclude_sub=["01"])
    snap = asyncio.run(
        list_snapshot(
            "ds000001", url=url, selection=selection, where=["age>20"]
        )
    )
    assert seen == [(["participants.tsv"], ["age>20"])]
    assert state["requests"] == {"latest": 1, "ls": 1, "tree": 1}
    assert {f.path.split("/")[0] for f in snap.files if "/" in f.path} == {
        "sub-02"
    }
    assert selection.sub == set()  # (not changed)


def test_graphql_errors(graphql):
    url, _ = graphql
    with pytest.raises(OpenNeuroError, match="9.9.9"):
        asyncio.run(list_snapshot("ds000001", "9.9.9", url=url))
    with pytest.raises(OpenNeuroError, match="ds999999"):
        asyncio.run(list_snapshot("ds999999", url=url))
    with pytest.raises(ValueError):
        asyncio.run(list_snapshot("ds1", url=url))


def test_graphql_retries(graphql):
    url, state = graphql
    state["fail"] = 2  # two 503, then the answers
    snap = asyncio.run(list_snapshot("ds000001", "1.0.0", url=url))
    assert snap.tag == "1.0.0" and len(state["queries"]) == 3
    state["fail"] = openneuro_mod.MAX_ATTEMPTS
    with pytest.raises(APIUnavailable, match="503"):
        asyncio.run(list_snapshot("ds000001", url=url, source="graphql"))
    # a rate limit (429) is retried too, not a fallback to S3 at once
    state.update(fail=2, status=429, queries=[])
    snap = asyncio.run(list_snapshot("ds000001", "1.0.0", url=url))
    assert snap.source == "graphql" and len(state["queries"]) == 3


def test_graphql_token(graphql, monkeypatch):
    url, state = graphql
    asyncio.run(
        list_snapshot(
            "ds000001",
            url=url,
            token="secret",
            selection=Selection(sub=["01"]),
        )
    )
    assert state["auth"] == ["Bearer secret"] * 3
    # without --token: OPENNEURO_API_KEY (openneurofs), then the keyring
    monkeypatch.undo()
    monkeypatch.setattr(openneuro_mod, "BACKOFF", 0)
    monkeypatch.setattr(_auth, "KEYRING_SERVICE", "no-such-service")
    monkeypatch.setenv("OPENNEURO_API_KEY", "from-env")
    state["auth"] = []
    asyncio.run(list_snapshot("ds000001", "1.0.0", url=url))
    assert state["auth"] == ["Bearer from-env"]


def test_graphql_query_is_escaped(graphql):
    url, state = graphql
    with pytest.raises(OpenNeuroError):
        asyncio.run(list_snapshot("ds000001", '1" } evil { "', url=url))
    assert 'tag: "1\\" } evil { \\""' in state["queries"][-1]


def test_source_lists_once_per_selection(graphql):
    url, state = graphql
    remote = OpenNeuro("ds000001", url=url)
    selection = Selection(sub=["01"])
    first = remote.list(selection)
    assert remote.list(selection) == first
    assert remote.provenance() == {
        "source": "openneuro",
        "dataset": "ds000001",
        "tag": "1.0.0",
        "listing": "graphql",
    }
    assert state["requests"] == {"latest": 1, "ls": 1, "tree": 1}


def test_harvest_lists_the_subjects_it_selects(graphql, tmp_path, monkeypatch):
    url, state = graphql
    monkeypatch.setattr(openneuro_mod, "GRAPHQL_URL", url)
    bx(
        "openneuro",
        "harvest",
        "ds000001",
        tmp_path,
        "--sub",
        "01",
        "02",
        "--dry-run",
    )
    assert state["requests"] == {"latest": 1, "ls": 1, "tree": 2}


def test_harvest_glob_subjects(graphql, tmp_path, monkeypatch):
    # `--sub "0*"`: the subjects it matches are in the dataset
    url, state = graphql
    monkeypatch.setattr(openneuro_mod, "GRAPHQL_URL", url)
    bx(
        "openneuro",
        "harvest",
        "ds000001",
        tmp_path,
        "--sub",
        "0[12]",
        "--dry-run",
    )
    assert state["requests"] == {"latest": 1, "ls": 1, "tree": 2}
    bx(
        "openneuro",
        "harvest",
        "ds000001",
        tmp_path / "all",
        "--sub",
        "0*",
        "--dry-run",
    )


def test_check_selected_subjects_with_globs(caplog):
    found = {"01", "02", "11"}
    check_selected_subjects(Selection(sub=["0*", "1?"]), (), found)
    assert "not in" not in caplog.text
    check_selected_subjects(Selection(sub=["0*", "9*"]), (), found)
    assert "Selected subjects not in the dataset: 9*" in caplog.text
    with pytest.raises(SubjectsNotFound, match="9"):
        check_selected_subjects(Selection(sub=["9*"]), (), found)


def unreachable_url():
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()  # nothing listens on this port
    return f"http://127.0.0.1:{port}/crn/graphql"


@pytest.fixture
def no_wait(monkeypatch):
    monkeypatch.setattr(openneuro_mod, "BACKOFF", 0)


def test_fallback_to_s3(s3, no_wait):
    url, _ = s3
    bucket = S3Bucket("openneuro.org", endpoint=url)
    snap = asyncio.run(
        list_snapshot("ds000001", url=unreachable_url(), bucket=bucket)
    )
    assert snap.source == "s3"
    assert snap.tag == "1.0.2"  # read from CHANGES
    assert {f.path for f in snap.files} == {
        k[len("ds000001/") :] for k in KEYS
    }
    md5s = [f.digests for f in snap.files]
    assert {"md5": "a" * 32} in md5s and {} in md5s  # multipart: none


def test_no_fallback_for_specific_tag(s3, no_wait):
    url, _ = s3
    bucket = S3Bucket("openneuro.org", endpoint=url)
    with pytest.raises(OpenNeuroError, match="only be listed"):
        asyncio.run(
            list_snapshot(
                "ds000001", "1.0.1", url=unreachable_url(), bucket=bucket
            )
        )
    with pytest.raises(OpenNeuroError, match="only be listed"):
        asyncio.run(
            list_snapshot(
                "ds000001", "draft", url=unreachable_url(), bucket=bucket
            )
        )
    with pytest.raises(APIUnavailable):
        asyncio.run(
            list_snapshot("ds000001", source="graphql", url=unreachable_url())
        )
    # S3 explicitly, with the tag it holds: fine; with another: error
    snap = asyncio.run(
        list_snapshot("ds000001", "1.0.2", source="s3", bucket=bucket)
    )
    assert snap.tag == "1.0.2"
    with pytest.raises(OpenNeuroError, match="holds snapshot 1.0.2"):
        asyncio.run(
            list_snapshot("ds000001", "1.0.1", source="s3", bucket=bucket)
        )


@pytest.mark.skipif(
    not os.environ.get("BRAINSPRESSO_LIVE"),
    reason="live OpenNeuro test (BRAINSPRESSO_LIVE=1)",
)
def test_live_openneuro():
    # the live API (openneuro.org): the pruned listing of ds000001
    full = asyncio.run(list_snapshot("ds000001", "1.0.0", source="graphql"))
    assert full.source == "graphql" and len(full.files) > 100
    selection = Selection(sub=["01"])
    pruned = asyncio.run(
        list_snapshot(
            "ds000001", "1.0.0", source="graphql", selection=selection
        )
    )
    assert selection.select(
        [f.path for f in pruned.files]
    ) == selection.select([f.path for f in full.files])
    t1 = next(
        f for f in pruned.files if f.path == "sub-01/anat/sub-01_T1w.nii.gz"
    )
    assert t1.size == 5663237 and "versionId=" in t1.url
    assert t1.digests == {"md5": "4608ffbd6b78ce3a325eb338fa556589"}
