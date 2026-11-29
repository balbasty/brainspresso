"""
A fake HTTP host of archives (archive index tests).

`ArchiveHost` serves `/files/<name>` (HEAD, GET, single ranges) with an
ETag and a Last-Modified time, logs every request, and can cut a GET
in the middle of its body (`cut[name] = n`: the next n GETs).
Files of `login` need a login (`/login` sets a cookie; the host is
`localhost`: aiohttp keeps no cookie of an IP address).
"""
import asyncio
import datetime
import hashlib
import io
import socket
import tarfile
import threading
import zipfile
from email.utils import format_datetime

from aiohttp import web


def tar_bytes(files: dict[str, bytes], mode: str = "w:gz",
              extra=()) -> bytes:
    """A tarball of `{name: content}` (plus folders/links in `extra`)."""
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode=mode) as tar:
        for info in extra:
            tar.addfile(info)
        for name, data in files.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    return buf.getvalue()


def zip_bytes(files: dict[str, bytes]) -> bytes:
    """A zip file of `{name: content}` (stored, with a folder entry)."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_STORED) as zf:
        zf.writestr("top/", b"")
        for name, data in files.items():
            zf.writestr(name, data)
    return buf.getvalue()


class ArchiveHost:
    """A fake archive host, served from a thread (`start`, `stop`)."""

    def __init__(self):
        self.files: dict[str, dict] = {}
        self.requests: list[tuple[str, str, str | None]] = []
        self.cut: dict[str, int] = {}
        self.ranges = True
        self.login: set[str] = set()      # files behind the login
        self.logins = 0
        self.sent = 0
        self.delay = 0                  # (seconds before each answer)
        self.no_length: set[str] = set()   # HEAD: no size, no ETag
        self.url = None

    def put(self, name: str, data: bytes, mtime=None):
        """Serve `data` as `/files/<name>` (a new ETag)."""
        mtime = mtime or datetime.datetime(2020, 6, 5, 14, 12, 48,
                                           tzinfo=datetime.timezone.utc)
        self.files[name] = {
            "data": data, "etag": f'"{hashlib.md5(data).hexdigest()}"',
            "last_modified": format_datetime(mtime, usegmt=True),
        }
        return f"{self.url}/files/{name}"

    def gets(self, name: str) -> int:
        """Number of GET requests of a file."""
        return sum(1 for m, n, _ in self.requests if m == "GET" and n == name)

    async def _login(self, request):
        self.logins += 1
        resp = web.Response(text="ok")
        resp.set_cookie("session", "ok")
        return resp

    async def _file(self, request):
        name = request.match_info["name"]
        self.requests.append((request.method, name,
                              request.headers.get("Range")))
        if self.delay:
            await asyncio.sleep(self.delay)
        if name in self.login and request.cookies.get("session") != "ok":
            return web.Response(status=401)
        f = self.files.get(name)
        if f is None:
            return web.Response(status=404)
        data = f["data"]
        headers = {"ETag": f["etag"], "Last-Modified": f["last_modified"],
                   "Accept-Ranges": "bytes"}
        status, body = 200, data
        rng = request.headers.get("Range")
        if rng and self.ranges:
            start, _, stop = rng.removeprefix("bytes=").partition("-")
            start = int(start)
            stop = int(stop) + 1 if stop else len(data)
            body = data[start:stop]
            status = 206
            headers["Content-Range"] = \
                f"bytes {start}-{start + len(body) - 1}/{len(data)}"
        if request.method == "HEAD" and name in self.no_length:
            # (nothing to key the index with: no size, no validator)
            resp = web.StreamResponse(status=status)
            resp.enable_chunked_encoding()
            await resp.prepare(request)
            return resp
        headers["Content-Length"] = str(len(body))
        if request.method == "HEAD":
            return web.Response(status=status, headers=headers)
        resp = web.StreamResponse(status=status, headers=headers)
        await resp.prepare(request)
        if self.cut.get(name):
            self.cut[name] -= 1
            half = len(body) // 2
            await resp.write(body[:half])
            self.sent += half
            await asyncio.sleep(0.05)
            request.transport.close()
            return resp
        await resp.write(body)
        self.sent += len(body)
        return resp

    def start(self) -> "ArchiveHost":
        """Serve on a free port of 127.0.0.1 (sets `url`)."""
        app = web.Application()
        app.router.add_post("/login", self._login)
        app.router.add_route("*", "/files/{name}", self._file)
        sock = socket.socket()
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        self.loop = asyncio.new_event_loop()
        runner = web.AppRunner(app)
        started = threading.Event()

        def run():
            asyncio.set_event_loop(self.loop)
            self.loop.run_until_complete(runner.setup())
            site = web.SockSite(runner, sock)
            self.loop.run_until_complete(site.start())
            started.set()
            self.loop.run_forever()

        threading.Thread(target=run, daemon=True).start()
        started.wait(10)
        self.url = f"http://localhost:{port}"
        return self

    def stop(self):
        """Stop serving."""
        self.loop.call_soon_threadsafe(self.loop.stop)
