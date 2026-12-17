"""
`scripts/make_archive_index.py` on a fake archive host: tar, tar.gz and
zip (by range requests), a cut stream restarting its archive,
resumability per archive, `--check`, `--local`, the archives of a
dataset's sources and their credentials.
"""

import gzip
import importlib.util
import io
import os
import shutil
import subprocess
import tarfile
from pathlib import Path

import pytest
from fake_archive_host import ArchiveHost, tar_bytes, zip_bytes

from brainspresso.datasets.base import Dataset
from brainspresso.sources.base import CompositeSource, StaticURLs
from brainspresso.sources.index import ArchiveIndex

ROOT = Path(__file__).resolve().parent.parent


def _load_script():
    spec = importlib.util.spec_from_file_location(
        "make_archive_index", ROOT / "scripts" / "make_archive_index.py"
    )
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


mai = _load_script()

FILES = {
    "top/0001/anat.nii.gz": os.urandom(40_000),
    "top/0002/anat.nii.gz": os.urandom(30_000),
    "top/README": b"readme",
}


def expected(data: bytes) -> list[list]:
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:*") as tar:
        return [[m.name, m.size, m.offset] for m in tar if m.isreg()]


@pytest.fixture
def host():
    server = ArchiveHost().start()
    yield server
    server.stop()


def run(*args) -> int:
    return mai.main([str(a) for a in args])


def files(folder: Path) -> list[str]:
    return sorted(p.name for p in folder.iterdir())


def test_tar_and_tgz(host, tmp_path, capsys):
    tgz, tar = tar_bytes(FILES), tar_bytes(FILES, "w")
    urls = [host.put("a.tar.gz", tgz), host.put("b.tar", tar)]
    out = tmp_path / "index"
    assert run("--url", *urls, "--out", out) == 0
    printed = capsys.readouterr().out
    assert "indexed     a.tar.gz: 3 members, 70006 bytes" in printed
    # only the indexes are written (never the archives)
    assert files(out) == ["a.tar.gz.json.gz", "b.tar.json.gz"]
    assert not any(
        p for p in tmp_path.rglob("*") if p.is_file() and p.parent != out
    )
    a = ArchiveIndex.load(out / "a.tar.gz.json.gz")
    assert [list(m) for m in a.members] == expected(tgz)
    assert (a.name, a.size, a.url, a.format) == (
        "a.tar.gz",
        len(tgz),
        urls[0],
        "tar.gz",
    )
    assert a.etag == host.files["a.tar.gz"]["etag"]
    assert a.last_modified.year == 2020
    assert a.built["by"] == "scripts/make_archive_index.py"
    b = ArchiveIndex.load(out / "b.tar.json.gz")
    assert [list(m) for m in b.members] == expected(tar)
    assert b.format == "tar"


def test_zip_by_range(host, tmp_path):
    data = zip_bytes(
        {"top/big.bin": os.urandom(1_000_000), "top/small.txt": b"s"}
    )
    url = host.put("c.zip", data)
    out = tmp_path / "index"
    assert run("--url", url, "--out", out) == 0
    index = ArchiveIndex.load(out / "c.zip.json.gz")
    assert [(m.path, m.size) for m in index.members] == [
        ("top/big.bin", 1_000_000),
        ("top/small.txt", 1),
    ]
    assert index.size == len(data) and index.format == "zip"
    # the central directory only: a few small ranges, no full GET
    gets = [r for m, n, r in host.requests if m == "GET"]
    assert gets and all(r is not None for r in gets) and len(gets) <= 4
    assert host.sent < 10_000
    # a host without ranges: the zip is not downloaded whole
    host.ranges = False
    host.put("d.zip", data)
    assert run("--url", f"{host.url}/files/d.zip", "--out", out) == 1
    assert not (out / "d.zip.json.gz").exists()


def test_cut_stream_restarts_the_archive(host, tmp_path, capsys):
    data = tar_bytes(FILES)
    url = host.put("a.tar.gz", data)
    host.cut["a.tar.gz"] = 2
    out = tmp_path / "index"
    assert run("--url", url, "--out", out, "--retries", "2") == 0
    assert host.gets("a.tar.gz") == 3  # cut, cut, whole
    index = ArchiveIndex.load(out / "a.tar.gz.json.gz")
    assert [list(m) for m in index.members] == expected(data)
    # no retry left: no index (no partial one either)
    host.put("b.tar.gz", data)
    host.cut["b.tar.gz"] = 1
    capsys.readouterr()
    assert (
        run(
            "--url",
            f"{host.url}/files/b.tar.gz",
            "--out",
            out,
            "--retries",
            "0",
        )
        == 1
    )
    assert "FAILED      b.tar.gz" in capsys.readouterr().out
    assert files(out) == ["a.tar.gz.json.gz"]


def test_resumable_per_archive(host, tmp_path, capsys):
    data = tar_bytes(FILES)
    urls = [host.put("a.tar.gz", data), host.put("b.tar.gz", data[::-1])]
    host.files["b.tar.gz"]["data"] = data  # (another ETag, same data)
    host.cut["b.tar.gz"] = 5
    out = tmp_path / "index"
    assert run("--url", *urls, "--out", out, "--retries", "1") == 1
    assert files(out) == ["a.tar.gz.json.gz"]
    before = (out / "a.tar.gz.json.gz").stat().st_mtime_ns
    # the next run: a is up to date (one HEAD, no GET), b is indexed
    host.cut.clear()
    host.requests.clear()
    capsys.readouterr()
    assert run("--url", *urls, "--out", out) == 0
    printed = capsys.readouterr().out
    assert "up to date  a.tar.gz" in printed
    assert "indexed     b.tar.gz" in printed
    assert [m for m, n, _ in host.requests if n == "a.tar.gz"] == ["HEAD"]
    assert (out / "a.tar.gz.json.gz").stat().st_mtime_ns == before
    # replaced on the host: rebuilt
    host.put("a.tar.gz", tar_bytes({"x/1": b"1"}))
    assert run("--url", urls[0], "--out", out) == 0
    assert len(ArchiveIndex.load(out / "a.tar.gz.json.gz").members) == 1
    # --force rebuilds an index that is up to date
    host.requests.clear()
    assert run("--url", urls[0], "--out", out, "--force") == 0
    assert host.gets("a.tar.gz") == 1


def test_check(host, tmp_path, capsys):
    data = tar_bytes(FILES)
    urls = [host.put("a.tar.gz", data), host.put("b.tar.gz", data)]
    out = tmp_path / "index"
    assert run("--url", urls[0], "--out", out) == 0
    host.requests.clear()
    capsys.readouterr()
    assert run("--url", *urls, "--out", out, "--check") == 0
    printed = capsys.readouterr().out.splitlines()
    assert printed == [
        "ok          a.tar.gz (size and ETag)",
        "missing     b.tar.gz",
    ]
    assert {m for m, *_ in host.requests} == {"HEAD"}  # HEAD only
    # replaced in place (same size, another ETag): stale
    host.put("a.tar.gz", bytes(reversed(data)))
    assert run("--url", urls[0], "--out", out, "--check") == 1
    assert capsys.readouterr().out.startswith("stale       a.tar.gz (ETag")


def test_local(tmp_path, capsys):
    data = tar_bytes(FILES, "w")
    path = tmp_path / "IXI-T1.tar"
    path.write_bytes(data)
    out = tmp_path / "index"
    assert run("--local", path, "--out", out) == 0
    index = ArchiveIndex.load(out / "IXI-T1.tar.json.gz")
    assert [list(m) for m in index.members] == expected(data)
    assert (index.url, index.etag, index.size) == (None, None, len(data))
    capsys.readouterr()
    assert run("--local", path, "--out", out) == 0
    assert "up to date  IXI-T1.tar" in capsys.readouterr().out
    assert run("--local", path, "--out", out, "--check") == 0
    assert "ok          IXI-T1.tar (local copy)" in capsys.readouterr().out


class LoginSource(StaticURLs):
    """Files behind a login (like NITRC), asked for only on a 401."""

    name = "web"
    made = 0
    login_url = ""

    def auth(self):
        type(self).made += 1
        login_url = self.login_url

        async def hook(session):
            async with session.post(login_url) as r:
                await r.read()

        return hook


def toy_dataset(host, folder):
    class Toy(Dataset):
        name = "toy-archives"

        def index_folder(self):
            return folder

        def sources(self, args=None):
            web = LoginSource(
                {
                    "raw": [
                        f"{host.url}/files/a.tar.gz",
                        f"{host.url}/files/b.tar.gz",
                    ],
                    "meta": [f"{host.url}/files/p.csv"],
                },
                login_url=f"{host.url}/login",
            )
            other = StaticURLs({"raw": [f"{host.url}/files/c.tar.gz"]})
            return {"web": web, "both": CompositeSource(other, web)}

    return Toy()


def test_dataset_archives(host, tmp_path, monkeypatch, capsys):
    data = tar_bytes(FILES)
    for name in ("a.tar.gz", "b.tar.gz", "c.tar.gz"):
        host.put(name, data)
    host.put("p.csv", b"a,b\n")
    folder = tmp_path / "index"
    monkeypatch.setattr(
        mai, "load_dataset", lambda name: toy_dataset(host, folder)
    )
    # one archive, of one source; anonymous host: no login made
    LoginSource.made = 0
    assert run("--dataset", "toy", "--archive", "b.tar.gz") == 0
    assert files(folder) == ["b.tar.gz.json.gz"]
    assert LoginSource.made == 0
    # every archive of every source (not the CSV), each once
    host.login = {"a.tar.gz", "b.tar.gz"}
    host.requests.clear()
    assert run("--dataset", "toy") == 0
    assert files(folder) == [
        "a.tar.gz.json.gz",
        "b.tar.gz.json.gz",
        "c.tar.gz.json.gz",
    ]
    assert "p.csv" not in {n for _, n, _ in host.requests}
    assert LoginSource.made == 1 and host.logins >= 1
    # --check: an index of no archive of the dataset is an orphan
    ArchiveIndex("gone.tar", 1).dump(folder)
    capsys.readouterr()
    assert run("--dataset", "toy", "--check") == 1
    lines = capsys.readouterr().out.splitlines()
    assert lines[-1].startswith("orphan      gone.tar")
    assert sum(line.startswith("ok ") for line in lines) == 3
    # unknown names
    with pytest.raises(SystemExit, match="Not archives"):
        run("--dataset", "toy", "--archive", "z.tar")
    with pytest.raises(SystemExit, match="Unknown sources"):
        run("--dataset", "toy", "--source", "nope")


def test_tarfile_stops_before_the_end(host, tmp_path, capsys):
    """Valid tarballs whose tar data ends before the stream does."""
    out = tmp_path / "index"
    raw = tar_bytes(FILES, "w")
    # `tar -b 2048`: records of 1 MiB, zero padded
    padded = raw + bytes(5 * 1024 * 1024)
    # a gzipped one followed by zeros
    zeros = tar_bytes(FILES) + bytes(4096)
    urls = [host.put("b.tar", padded), host.put("z.tar.gz", zeros)]
    sources = {"b.tar": padded, "z.tar.gz": zeros}
    # a GNU sparse member (`tar -S`), if GNU tar is here
    if shutil.which("tar"):
        folder = tmp_path / "s"
        folder.mkdir()
        with open(folder / "sparse.bin", "wb") as f:
            f.seek(20000)
            f.write(b"x")
        sparse = tmp_path / "sp.tar"
        done = subprocess.run(
            ["tar", "-S", "-cf", str(sparse), "-C", str(tmp_path), "s"],
            capture_output=True,
        )
        if done.returncode == 0:
            sources["sp.tar"] = sparse.read_bytes()
            urls.append(host.put("sp.tar", sources["sp.tar"]))
    assert run("--url", *urls, "--out", out) == 0, capsys.readouterr()
    for name in sources:
        assert host.gets(name) == 1  # (no restart)
        index = ArchiveIndex.load(out / f"{name}.json.gz")
        assert index.size == len(sources[name])
    assert [
        list(m) for m in ArchiveIndex.load(out / "b.tar.json.gz").members
    ] == expected(raw)
    if "sp.tar" in sources:
        members = ArchiveIndex.load(out / "sp.tar.json.gz").members
        assert [(m.path, m.size) for m in members] == [("s/sparse.bin", 20001)]


def test_truncated_and_multi_member(host, tmp_path, capsys):
    out = tmp_path / "index"
    raw = tar_bytes(FILES, "w")
    # cut after its first member, served with an honest length
    first = expected(raw)[1][2]  # (header of the second one)
    url = host.put("cut.tar", raw[:first])
    assert run("--url", url, "--out", out) == 1
    printed = capsys.readouterr().out
    assert "FAILED      cut.tar: TruncatedArchive" in printed
    assert host.gets("cut.tar") == 1  # (not retried)
    assert not out.exists() or not any(out.iterdir())
    # `cat a.gz b.gz`: one stream, as a roast reads it
    multi = gzip.compress(raw[:30_000]) + gzip.compress(raw[30_000:])
    url = host.put("multi.tar.gz", multi)
    assert run("--url", url, "--out", out) == 0
    index = ArchiveIndex.load(out / "multi.tar.gz.json.gz")
    assert [list(m) for m in index.members] == expected(raw)
    with tarfile.open(fileobj=io.BytesIO(multi)) as tar:  # (roast)
        assert [m.name for m in tar] == list(FILES)


def test_unsafe_names_reported(host, tmp_path, capsys):
    url = host.put("u.tar", tar_bytes({"../evil": b"x", "ok/a": b"a"}, "w"))
    assert run("--url", url, "--out", tmp_path) == 0
    assert (
        "(1 of unsafe names, which a roast skips)" in capsys.readouterr().out
    )
    index = ArchiveIndex.load(tmp_path / "u.tar.json.gz")
    assert [m.path for m in index.unsafe] == ["../evil"]


def test_check_exit_status(host, tmp_path, capsys):
    data = tar_bytes(FILES)
    url = host.put("a.tar.gz", data)
    out = tmp_path / "index"
    assert run("--url", url, "--out", out) == 0
    capsys.readouterr()
    # missing: 0, unless --strict
    other = host.put("m.tar.gz", data)
    assert run("--url", url, other, "--out", out, "--check") == 0
    assert run("--url", url, other, "--out", out, "--check", "--strict") == 1
    capsys.readouterr()
    # a host that answers without a size: unknown, 0
    host.no_length.add("a.tar.gz")
    assert run("--url", url, "--out", out, "--check") == 0
    assert capsys.readouterr().out.startswith("unknown     a.tar.gz")
    host.no_length.clear()
    # a request that fails: 404, a dead host, a refused login: 2
    ArchiveIndex("gone.tar.gz", 1).dump(out)
    ArchiveIndex("dead.tar.gz", 1).dump(out)
    for target in (
        f"{host.url}/files/gone.tar.gz",
        "http://127.0.0.1:9/files/dead.tar.gz",
    ):
        assert run("--url", target, "--out", out, "--check") == 2
        assert capsys.readouterr().out.startswith("error       ")
    host.login = {"a.tar.gz"}
    assert run("--url", url, "--out", out, "--check") == 2
    assert "401" in capsys.readouterr().out
