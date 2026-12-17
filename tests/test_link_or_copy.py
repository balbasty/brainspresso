"""
`actions.LinkOrCopy`: hard links of large files, copies of text files,
the copy where a link fails, and `IfExists` (a rewrite never writes into
the source of a link).
"""

import hashlib
import os
from pathlib import Path

import pytest

from brainspresso.actions import LinkOrCopy, WriteText, writers
from brainspresso.actions.writers import is_text_file


def write(path: Path, data: bytes) -> Path:
    """A new file renamed over `path` (never written in place)."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".new")
    tmp.write_bytes(data)
    os.replace(tmp, path)
    return path


def run(action) -> list[str]:
    """Run an action; its statuses."""
    return [s["status"] for s in action if "status" in s]


def fail(src, dst, *args, **kwargs):
    """`os.link` where links fail (another filesystem, FAT/exFAT...)."""
    raise OSError(18, "Invalid cross-device link")


@pytest.fixture(autouse=True)
def _links_unknown(monkeypatch):
    """What `LinkOrCopy` learnt of links: nothing (each test)."""
    monkeypatch.setattr(writers, "_LINKS", {})


@pytest.fixture
def no_links(monkeypatch):
    """`os.link` fails."""
    monkeypatch.setattr(os, "link", fail)


def test_text_files():
    for name in (
        "x.json",
        "sub-1_dwi.bval",
        "sub-1_dwi.bvec",
        "README",
        "README.md",
        "participants.tsv",
        ".bidsignore",
        "CHANGES",
        "x.TSV",
    ):
        assert is_text_file(name), name
    for name in (
        "x.nii.gz",
        "x.nii",
        "x_physio.tsv.gz",
        "x.mgz",
        "x.tar",
        "readmesh.nii.gz",
    ):
        assert not is_text_file(name), name


def test_links_images_copies_text(tmp_path):
    src = tmp_path / "member"
    image = write(src / "sub-1_T1w.nii.gz", b"image")
    sidecar = write(src / "sub-1_T1w.json", b"{}\n")
    mtime = image.stat().st_mtime_ns
    out = tmp_path / "merged"
    a = LinkOrCopy(image, out / "sub-1_T1w.nii.gz")
    b = LinkOrCopy(sidecar, out / "sub-1_T1w.json")
    assert run(a)[-1] == "done" and run(b)[-1] == "done"
    assert a.linked and (out / "sub-1_T1w.nii.gz").samefile(image)
    assert b.linked is False
    assert not (out / "sub-1_T1w.json").samefile(sidecar)
    assert (out / "sub-1_T1w.json").read_bytes() == b"{}\n"
    # (the times of the source are left alone: a link shares them)
    assert image.stat().st_mtime_ns == mtime
    assert not list(out.glob("*.tmp"))
    # `link=False`: a copy
    c = LinkOrCopy(image, out / "copy.nii.gz", link=False)
    c()
    assert c.linked is False and not (out / "copy.nii.gz").samefile(image)


def test_copy_where_links_fail(tmp_path, no_links):
    image = write(tmp_path / "a" / "x.nii.gz", b"image")
    dst = tmp_path / "b" / "x.nii.gz"
    action = LinkOrCopy(image, dst)
    assert run(action)[-1] == "done"
    assert action.linked is False and not dst.samefile(image)
    assert dst.read_bytes() == b"image"
    # (a copy has the time of its source)
    assert int(dst.stat().st_mtime) == int(image.stat().st_mtime)
    # nothing to do once it exists
    again = LinkOrCopy(image, dst, ifexists="different")
    assert run(again) == ["skipped"] and again.linked is None


@pytest.mark.parametrize("mode", ["skip", "different", "update", "refresh"])
def test_an_existing_link_is_kept(tmp_path, mode):
    image = write(tmp_path / "a" / "x.nii.gz", b"image")
    dst = tmp_path / "b" / "x.nii.gz"
    LinkOrCopy(image, dst)()
    inode = dst.stat().st_ino
    action = LinkOrCopy(image, dst, ifexists=mode)
    assert run(action) == ["skipped"]
    assert dst.stat().st_ino == inode and dst.samefile(image)


def test_error_mode(tmp_path):
    image = write(tmp_path / "a" / "x.nii.gz", b"image")
    dst = tmp_path / "b" / "x.nii.gz"
    LinkOrCopy(image, dst)()
    assert run(LinkOrCopy(image, dst, ifexists="error")) == ["error"]
    assert image.read_bytes() == b"image"


def test_rewrites_never_write_into_the_source(tmp_path):
    """A rewrite of a linked output is a new file renamed over it: the
    link is broken, its source keeps its content"""
    image = write(tmp_path / "a" / "x.nii.gz", b"image")
    dst = tmp_path / "b" / "x.nii.gz"
    LinkOrCopy(image, dst)()
    # another action writes the output
    WriteText("rewritten", dst, ifexists="overwrite")()
    assert dst.read_text() == "rewritten"
    assert image.read_bytes() == b"image" and not dst.samefile(image)
    # overwrite: a link to the source again
    LinkOrCopy(image, dst, ifexists="overwrite")()
    assert dst.samefile(image)
    # the source replaced (its old file kept by another link): overwrite
    # links the new one, the old file is unchanged
    old = tmp_path / "old.nii.gz"
    os.link(image, old)
    write(image, b"new image")
    assert dst.read_bytes() == b"image"  # (still the old file)
    LinkOrCopy(image, dst, ifexists="overwrite")()
    assert dst.samefile(image) and dst.read_bytes() == b"new image"
    assert old.read_bytes() == b"image"


@pytest.mark.parametrize("links", [True, False])
def test_overwrite_with_a_backup(tmp_path, monkeypatch, links):
    if not links:
        monkeypatch.setattr(os, "link", fail)
    one = write(tmp_path / "a" / "1.nii.gz", b"one")
    two = write(tmp_path / "a" / "2.nii.gz", b"two")
    dst = tmp_path / "b" / "x.nii.gz"
    LinkOrCopy(one, dst)()
    action = LinkOrCopy(two, dst, ifexists="overwrite")
    action.backup = tmp_path / "replaced" / "x.nii.gz"
    assert run(action)[-1] == "done"
    assert action.backup.read_bytes() == b"one"
    assert not action.backup.samefile(one)
    assert dst.read_bytes() == b"two" and dst.samefile(two) == links
    assert one.read_bytes() == b"one"


def test_compare_and_digests(tmp_path):
    image = write(tmp_path / "a" / "x.nii.gz", b"image")
    dst = tmp_path / "b" / "x.nii.gz"
    LinkOrCopy(image, dst)()
    # an identical compare: the output stays as it is
    action = LinkOrCopy(image, dst, compare=True)
    assert run(action) == ["skipped"] and action.rendered
    assert dst.samefile(image)
    # digests: checked on the output
    digest = hashlib.sha256(b"image").hexdigest()
    dst.unlink()
    good = LinkOrCopy(image, dst, digests={"sha256": digest})
    assert run(good)[-1] == "done" and dst.samefile(image)
    dst.unlink()
    bad = LinkOrCopy(image, dst, digests={"sha256": "0" * 64})
    assert "error" in run(bad)
    assert image.read_bytes() == b"image"
    # (checked before the rename: nothing is left in place of the output)
    assert not dst.exists() and not list(dst.parent.glob("*.tmp"))
    # ... and an existing output is kept
    other = write(tmp_path / "a" / "y.nii.gz", b"other")
    LinkOrCopy(other, dst)()
    bad = LinkOrCopy(
        image, dst, ifexists="overwrite", digests={"sha256": "0" * 64}
    )
    assert "error" in run(bad)
    assert dst.read_bytes() == b"other" and dst.samefile(other)
    assert image.read_bytes() == b"image"


def test_missing_source(tmp_path):
    action = LinkOrCopy(tmp_path / "nowhere.nii.gz", tmp_path / "x.nii.gz")
    assert run(action) == ["error"]
    assert not (tmp_path / "x.nii.gz").exists()


def test_a_stale_link_is_linked_again(tmp_path):
    """The source rewritten (a new file renamed over its name, as a
    member roasted again): the output is linked to the new file, under
    `different` and `update` too, not kept as a second copy"""
    image = write(tmp_path / "a" / "x.nii.gz", b"image")
    dst = tmp_path / "b" / "x.nii.gz"
    LinkOrCopy(image, dst)()
    for mode, data in (("different", b"image"), ("update", b"new")):
        write(image, data)
        assert not dst.samefile(image)
        action = LinkOrCopy(image, dst, ifexists=mode)
        assert run(action)[-1] == "done" and action.linked
        assert dst.samefile(image) and dst.read_bytes() == data
    # skip: another content is left alone...
    write(image, b"newer")
    assert run(LinkOrCopy(image, dst, ifexists="skip")) == ["skipped"]
    assert dst.read_bytes() == b"new"
    # ... a copy of the source (size and time) is linked again
    write(image, b"new")
    stat = dst.stat()
    os.utime(image, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    action = LinkOrCopy(image, dst, ifexists="skip")
    assert run(action)[-1] == "done" and dst.samefile(image)


def test_a_stale_copy_is_copied_again(tmp_path, no_links):
    image = write(tmp_path / "a" / "x.nii.gz", b"image")
    dst = tmp_path / "b" / "x.nii.gz"
    LinkOrCopy(image, dst)()
    # the same size and time: a copy made earlier (nothing to do)
    write(image, b"IMAGE")
    stat = dst.stat()
    os.utime(image, ns=(stat.st_atime_ns, stat.st_mtime_ns))
    assert run(LinkOrCopy(image, dst)) == ["skipped"]
    assert dst.read_bytes() == b"image"
    # another time, or size: copied again
    os.utime(image, (stat.st_atime + 60, stat.st_mtime + 60))
    assert run(LinkOrCopy(image, dst))[-1] == "done"
    assert dst.read_bytes() == b"IMAGE"
    write(image, b"longer image")
    assert run(LinkOrCopy(image, dst))[-1] == "done"
    assert dst.read_bytes() == b"longer image"
    assert not dst.samefile(image)


def test_only_link_errors_fall_back(tmp_path, monkeypatch):
    """A link that fails for another reason than "no links here" is an
    error of the action (not a silent copy)"""
    image = write(tmp_path / "a" / "x.nii.gz", b"image")

    def broken(src, dst, *args, **kwargs):
        raise OSError(5, "Input/output error")

    monkeypatch.setattr(os, "link", broken)
    dst = tmp_path / "b" / "x.nii.gz"
    assert run(LinkOrCopy(image, dst)) == ["error"]
    assert not dst.exists()
    # (a missing file is never "no links here")
    assert not writers._no_link(FileNotFoundError(2, "No such file"))
    assert writers._no_link(OSError(18, "Invalid cross-device link"))
    monkeypatch.undo()
    gone = LinkOrCopy(tmp_path / "a" / "gone.nii.gz", dst)
    assert run(gone) == ["error"] and not dst.exists()
