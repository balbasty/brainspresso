"""
A common read-only interface for tarballs and folders of files.

Datasets that used to be distributed as tarballs (e.g. `IXI-T1.tar`) are
now often served file by file. Harvesting them into a folder named like
the tarball (e.g. `IXI-T1/`) and reading it through `FolderArchive`
lets the same conversion code handle both.

`member_parts` normalises a member name (`roast.archives` reads members
by it); `is_unsafe` tells the names that `actions.archive.ExtractMembers`
drops, and `member_path` the name it gives to `rename`.
"""

from __future__ import annotations

import gzip
import shutil
import tarfile
import tempfile
import zipfile
import zlib
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import IO


def member_parts(name: str) -> tuple[str, ...] | None:
    r"""
    Normalised parts of an archive member name.

    Parameters
    ----------
    name : str
        Member name (`./ABIDEII-NYU_1/...`, `/ABIDEII-NYU_1/...`,
        `a\b`)

    Returns
    -------
    tuple[str] | None
        Its parts, `\` read as `/`, without `.`, empty parts or a
        leading `/` (a member never names an absolute path); None if a
        part is `..` (a member outside the archive)
    """
    parts = tuple(
        p
        for p in PurePosixPath(name.replace("\\", "/")).parts
        if p not in ("/", ".")
    )
    if ".." in parts:
        return None
    return parts


def is_unsafe(name: str) -> bool:
    r"""
    Whether a member name may point outside the folder it is unpacked to.

    The name is split on `/` (as `tarfile` stores it) and judged on every
    platform as Windows would read it too, since the parts are joined to
    an output folder.

    Parameters
    ----------
    name : str
        Member name, as stored

    Returns
    -------
    bool
        True if it is absolute (`/a`), or if a part is `..`, empty or
        blank (`a//b`; `.` is allowed), made only of dots and spaces
        (`...`, `.. `: Windows strips trailing dots and spaces), holds a
        `\` (`a\..`, `\Windows`) or is anchored for Windows (a drive:
        `C:`, `C:x`)
    """
    if name.startswith("/"):
        return True
    for part in name.split("/"):
        if part == ".":
            continue
        if not part.strip(" ."):
            return True
        if "\\" in part:
            return True
        windows = PureWindowsPath(part)
        if windows.drive or windows.root:
            return True
    return False


def member_path(name: str) -> str | None:
    """
    Normalised name of a member that may be extracted.

    Parameters
    ----------
    name : str
        Member name, as stored

    Returns
    -------
    str | None
        Its parts joined by `/` (no `.` part: `./a/b` is `a/b`); None if
        it is unsafe (`is_unsafe`) or has no part (`.`)
    """
    parts = None if is_unsafe(name) else member_parts(name)
    return "/".join(parts) if parts else None


class FolderArchive:
    """Minimal `tarfile.TarFile`-like view of a flat folder of files"""

    class Member:
        def __init__(self, name: str) -> None:
            self.name = name

    def __init__(self, path: str | Path, suffixes=(".nii.gz", ".nii")):
        self.path = Path(path)
        self.name = str(self.path)
        self.suffixes = tuple(suffixes)

    def getnames(self) -> list[str]:
        return sorted(
            p.name
            for p in self.path.iterdir()
            if p.is_file() and p.name.endswith(self.suffixes)
        )

    def getmembers(self) -> list["FolderArchive.Member"]:
        return [self.Member(name) for name in self.getnames()]

    def __iter__(self):
        return iter(self.getmembers())

    def getmember(self, name: str) -> "FolderArchive.Member":
        if not (self.path / name).is_file():
            raise KeyError(name)
        return self.Member(name)

    def extractfile(self, member) -> IO[bytes]:
        return open(self.path / getattr(member, "name", member), "rb")

    def sources(self, *names: str) -> list[Path]:
        """Files on disk that hold these members"""
        return [self.path / name for name in names]

    def __enter__(self) -> "FolderArchive":
        return self

    def __exit__(self, *args) -> None:
        pass


#: What reading a corrupt or truncated archive raises
READ_ERRORS = (
    tarfile.TarError,
    EOFError,
    zlib.error,
    gzip.BadGzipFile,
    zipfile.BadZipFile,
)


class ArchiveReadError(Exception):
    """A corrupt or truncated archive; the message names it"""

    def __init__(self, path: str | Path, cause: BaseException):
        self.path, self.cause = Path(path), cause
        super().__init__(path, cause)

    def __str__(self) -> str:
        message = " ".join(str(self.cause).split())
        return (
            f"{self.path.parent.name}/{self.path.name}: cannot be read "
            f"({type(self.cause).__name__}: {message})"
        )


class TarArchive:
    """`tarfile.TarFile` with the `sources` method of `FolderArchive`"""

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.tar = tarfile.open(self.path)
        self.name = self.tar.name

    def getnames(self) -> list[str]:
        return self.tar.getnames()

    def getmembers(self) -> list[tarfile.TarInfo]:
        return self.tar.getmembers()

    def __iter__(self):
        """Members in archive order, read lazily: extracting each member
        while iterating reads a compressed tarball only once"""
        return iter(self.tar)

    def getmember(self, name: str) -> tarfile.TarInfo:
        return self.tar.getmember(name)

    def extractfile(self, member) -> IO[bytes]:
        return self.tar.extractfile(member)

    def sources(self, *names: str) -> list[Path]:
        return [self.path]

    def __enter__(self) -> "TarArchive":
        return self

    def __exit__(self, *args) -> None:
        self.tar.close()


class NestedZipArchive(TarArchive):
    """
    The zip archive inside a tarball (ABIDE-I FreeSurfer assessors of
    NITRC-IR: `<label>/out/resources/fs/files/fs.zip`).

    The zip is copied to a temporary file (a zip needs seeking, which a
    gzip stream does not offer), removed when the archive is closed. Its
    members are those of the zip; the other members of the tarball (QA
    images, logs) are not. A tarball without a zip is read as it is.
    """

    class Member:
        """A member of the zip, as a `tarfile.TarInfo` is used."""

        def __init__(self, info: zipfile.ZipInfo) -> None:
            self.info = info
            self.name = info.filename
            self.size = info.file_size

        def isfile(self) -> bool:
            return not self.info.is_dir()

    def __init__(self, path: str | Path, suffix: str = ".zip"):
        super().__init__(path)
        self.zip = self.tmp = None
        try:
            for member in self.tar:
                if member.isfile() and member.name.endswith(suffix):
                    tmp = tempfile.NamedTemporaryFile(
                        suffix=suffix, delete=False
                    )
                    self.tmp = Path(tmp.name)
                    with tmp, self.tar.extractfile(member) as src:
                        shutil.copyfileobj(src, tmp, 1 << 20)
                    self.zip = zipfile.ZipFile(self.tmp)
                    break
        except BaseException:
            self.close()
            raise
        if self.zip is None:  # (read as a tarball)
            self.tar.close()
            self.tar = tarfile.open(self.path)

    def __iter__(self):
        if self.zip is None:
            return iter(self.tar)
        return iter(self.Member(info) for info in self.zip.infolist())

    def getnames(self) -> list[str]:
        return [m.name for m in self]

    def getmembers(self) -> list:
        return list(self)

    def extractfile(self, member) -> IO[bytes]:
        if self.zip is None:
            return self.tar.extractfile(member)
        return self.zip.open(getattr(member, "info", member))

    def sources(self, *names: str) -> list[Path]:
        return [self.path]

    def close(self) -> None:
        if self.zip is not None:
            self.zip.close()
        self.tar.close()
        if self.tmp is not None:
            self.tmp.unlink(missing_ok=True)

    def __enter__(self) -> "NestedZipArchive":
        return self

    def __exit__(self, *args) -> None:
        self.close()


def open_archive(
    tar: str | Path, folder: str | Path
) -> TarArchive | FolderArchive | None:
    """Open the tarball if it exists, else the folder, else None"""
    if Path(tar).exists():
        return TarArchive(tar)
    if Path(folder).is_dir():
        return FolderArchive(folder)
    return None
