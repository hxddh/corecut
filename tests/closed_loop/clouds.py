"""Stand-ins for Google Cloud Storage and Azure Blob Storage that keep deleted
files the way the services document it, with pages of a few entries each.

Not a full emulator: what `corecut` asks for, and what its restore scripts send.
"""

import base64
import datetime as dt
import hashlib
import json
import re
import threading
from email.utils import format_datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, quote, unquote, urlsplit
from xml.sax.saxutils import escape

PAGE = 7


def when(t):
    return dt.datetime.fromtimestamp(t, dt.timezone.utc)


class Version:
    def __init__(self, data, created, gen):
        self.data, self.created, self.gen = data, created, gen
        self.deleted = None
        self.soft = False


class Store:
    """One bucket. mode: soft (deleted objects are kept, unreadable),
    versions (they become earlier versions), directories (Azure with a
    hierarchical namespace) or none."""

    def __init__(self, mode):
        self.mode, self.live, self.old = mode, {}, {}
        self.gen, self.lock, self.writes = 1000, threading.Lock(), []
        # Prefixes no one may read, and what happens before the first read.
        self.denied, self.first = (), None

    def put(self, key, data, t):
        with self.lock:
            self.gen += 1
            if key in self.live:
                self._retire(key, t)
            self.live[key] = Version(data, t, self.gen)

    def _retire(self, key, t):
        v = self.live.pop(key)
        v.deleted, v.soft = t, self.mode != "versions"
        if self.mode != "none":
            self.old.setdefault(key, []).append(v)

    def delete(self, key, t):
        with self.lock:
            self._retire(key, t)

    def forget(self, key):
        """The retention of a deleted object runs out."""
        self.old.pop(key, None)


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    stores = {}

    def log_message(self, *_):
        pass

    def reply(self, status, body=b"", headers=()):
        body = body.encode() if isinstance(body, str) else body
        self.send_response(status)
        for k, v in headers:
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def parts(self):
        u = urlsplit(self.path)
        q = {k: v[0] for k, v in parse_qs(u.query, keep_blank_values=True).items()}
        return u.path, q

    def page(self, items, marker):
        at = int(marker or 0)
        nxt = at + PAGE
        return items[at:nxt], (str(nxt) if nxt < len(items) else "")

    def body(self, v, suffix):
        r = self.headers.get("Range")
        n = len(v.data)
        etag = [("ETag", f'"{v.gen}"')]
        if self.headers.get("If-Match", f'"{v.gen}"') != f'"{v.gen}"':
            return self.reply(412)
        if not r:
            return self.reply(200, v.data, etag)
        m = re.fullmatch(r"bytes=(\d*)-(\d*)", r)
        if not m[1]:
            if not suffix:
                return self.reply(400, "<Error><Code>InvalidHeaderValue</Code></Error>")
            a, b = max(0, n - int(m[2])), n - 1
        else:
            a, b = int(m[1]), min(n - 1, int(m[2] or n - 1))
        if a >= n:
            return self.reply(416, b"", [("Content-Range", f"bytes */{n}")])
        self.reply(206, v.data[a:b + 1], etag + [("Content-Range", f"bytes {a}-{b}/{n}")])

    # -- Google ------------------------------------------------------------

    def google_list(self, s, q):
        items = sorted((k, v) for k, v in s.live.items() if k.startswith(q.get("prefix", "")))
        items, nxt = self.page(items, q.get("continuation-token"))
        rows = "".join(
            f"<Contents><Key>{quote(k, safe='')}</Key><LastModified>{when(v.created).isoformat(timespec='milliseconds').replace('+00:00', 'Z')}"
            f"</LastModified><ETag>\"{hashlib.md5(v.data).hexdigest()}\"</ETag><Size>{len(v.data)}</Size></Contents>" for k, v in items)
        more = f"<IsTruncated>true</IsTruncated><NextContinuationToken>{nxt}</NextContinuationToken>" if nxt else "<IsTruncated>false</IsTruncated>"
        self.reply(200, f"<ListBucketResult><EncodingType>url</EncodingType>{more}{rows}</ListBucketResult>")

    def google_json(self, s, q):
        stamp = lambda t: when(t).isoformat(timespec="milliseconds").replace("+00:00", "Z")
        soft = q.get("softDeleted") == "true"
        if soft and q.get("versions"):
            return self.reply(400, "{}")
        if soft and s.mode != "soft":
            return self.reply(400, '{"error":{"code":400,"message":"no soft delete policy"}}')
        out = []
        for k in sorted(set(s.live) | set(s.old)):
            if not k.startswith(q.get("prefix", "")):
                continue
            for v in s.old.get(k, []) + ([s.live[k]] if k in s.live else []):
                if soft != v.soft or (not soft and v.deleted is None and not q.get("versions")):
                    continue
                j = {"name": k, "generation": str(v.gen), "size": str(len(v.data)), "timeCreated": stamp(v.created),
                     "md5Hash": base64.b64encode(hashlib.md5(v.data).digest()).decode()}
                if v.soft:
                    j["softDeleteTime"], j["hardDeleteTime"] = stamp(v.deleted), stamp(v.deleted + 7 * 86400)
                elif v.deleted:
                    j["timeDeleted"] = stamp(v.deleted)
                out.append(j)
        out, nxt = self.page(out, q.get("pageToken"))
        self.reply(200, json.dumps({"kind": "storage#objects", **({"items": out} if out else {}),
                                    **({"nextPageToken": nxt} if nxt else {})}))

    # -- Azure -------------------------------------------------------------

    def azure_list(self, s, q):
        inc, only = q.get("include", "").split(","), q.get("showonly")
        if s.mode == "directories" and "deleted" in inc:
            return self.reply(409, "<Error><Code>FeatureNotSupported</Code></Error>")
        gmt = lambda t: format_datetime(when(t), usegmt=True)
        rows = []
        for k in sorted(set(s.live) | set(s.old)):
            if not k.startswith(q.get("prefix", "")):
                continue
            versions = []
            if k in s.live and not only:
                versions.append((s.live[k], ""))
            for v in s.old.get(k, []):
                if v.soft and ("deleted" in inc or only == "deleted"):
                    versions.append((v, "<Deleted>true</Deleted>"))
                elif not v.soft and "versions" in inc:
                    versions.append((v, ""))
            for v, mark in versions:
                extra = ""
                if s.mode == "versions":
                    extra += f"<VersionId>{when(v.created).isoformat()}.{v.gen}</VersionId>"
                    extra += "<IsCurrentVersion>true</IsCurrentVersion>" if v.deleted is None else ""
                if s.mode == "directories" and v.soft:
                    extra += f"<DeletionId>{v.gen}</DeletionId>"
                kind = "<ResourceType>directory</ResourceType>" if v.data is None else ""
                gone = (f"<DeletedTime>{gmt(v.deleted)}</DeletedTime><RemainingRetentionDays>6</RemainingRetentionDays>" if v.soft else "")
                name = f"<Name>{escape(k)}</Name>"
                rows.append(f"<Blob>{name}{mark}{extra}<Properties><Creation-Time>{gmt(v.created)}</Creation-Time>"
                            f"<Last-Modified>{gmt(v.created)}</Last-Modified><Etag>0x{v.gen}</Etag>{kind}"
                            f"<Content-Length>{len(v.data or b'')}</Content-Length>{gone}</Properties></Blob>")
        rows, nxt = self.page(rows, q.get("marker"))
        self.reply(200, "\ufeff<?xml version=\"1.0\" encoding=\"utf-8\"?><EnumerationResults><Blobs>" + "".join(rows)
                   + f"</Blobs>{'<NextMarker>' + nxt + '</NextMarker>' if nxt else '<NextMarker />'}</EnumerationResults>")

    # ----------------------------------------------------------------------

    def do_GET(self):
        path, q = self.parts()
        m = re.fullmatch(r"/storage/v1/b/([^/]+)/o", path)
        if m:
            return self.google_json(self.stores[m[1]], q)
        bucket, _, key = path[1:].partition("/")
        s, key = self.stores[bucket], unquote(key)
        azure = "x-ms-version" in self.headers
        if not key:
            return self.azure_list(s, q) if azure else self.google_list(s, q)
        first, s.first = s.first, None
        if first:
            first()
        if key.startswith(tuple(s.denied)):
            return self.reply(403)
        which = q.get("generation") or q.get("versionid")
        if which:
            v = next((v for v in s.old.get(key, []) if not v.soft and str(v.gen) == which.rsplit(".")[-1]), None)
        else:
            v = s.live.get(key)
        if v is None or v.data is None:
            return self.reply(404)
        self.body(v, suffix=not azure)

    def signed(self):
        return self.headers.get("Authorization") == "Bearer tok&en"

    def do_POST(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        path, q = self.parts()
        if not self.signed():
            return self.reply(401)
        m = re.fullmatch(r"/storage/v1/b/([^/]+)/o/([^/]+)/(restore|copyTo/b/\1/o/\2)", path)
        if not m:
            return self.reply(404)
        s, key = self.stores[m[1]], unquote(m[2])
        restore = m[3] == "restore"
        gen = q.get("generation" if restore else "sourceGeneration")
        with s.lock:
            v = next((v for v in s.old.get(key, []) if v.soft == restore and str(v.gen) == gen), None)
            if v is None:
                return self.reply(404)
            if q.get("ifGenerationMatch") == "0" and key in s.live:
                return self.reply(412)
            s.gen += 1
            # A restored object is a new one, made now.
            s.live[key] = Version(v.data, NOW(), s.gen)
            s.writes.append(key)
        self.reply(200, "{}")

    def do_PUT(self):
        self.rfile.read(int(self.headers.get("Content-Length", 0)))
        path, q = self.parts()
        if not self.signed():
            return self.reply(401)
        bucket, _, key = path[1:].partition("/")
        s, key = self.stores[bucket], unquote(key)
        with s.lock:
            src = self.headers.get("x-ms-copy-source")
            if src:
                gen = unquote(urlsplit(src).query).split("&")[0].rsplit(".")[-1]
                v = next((v for v in s.old.get(key, []) if str(v.gen) == gen), None)
                if v is None:
                    return self.reply(404)
                if key in s.live and self.headers.get("If-None-Match") == "*":
                    return self.reply(409)
                s.gen += 1
                s.live[key] = Version(v.data, NOW(), s.gen)
                s.writes.append(key)
                return self.reply(202)
            if q.get("comp") != "undelete":
                return self.reply(400)
            if s.mode == "directories":
                m = re.fullmatch(r"(.*)\?deletionid=(\d+)", self.headers.get("x-ms-undelete-source", ""))
                if not m or unquote(m[1]) != key:
                    return self.reply(400)
                v = next((v for v in s.old.get(key, []) if str(v.gen) == m[2]), None)
                if v is None:
                    return self.reply(404)
                if key in s.live:
                    return self.reply(409)
                s.old[key].remove(v)
                for k, inner in (v.inside.items() if v.data is None else [(key, v)]):
                    inner.deleted, inner.soft = None, False
                    s.live[k] = inner
                    s.writes.append(k)
                return self.reply(200)
            soft = [v for v in s.old.get(key, []) if v.soft]
            if key not in s.live:
                if not soft:
                    return self.reply(404)
                v = soft[-1]
                s.old[key].remove(v)
                v.deleted, v.soft = None, False
                s.live[key] = v
                s.writes.append(key)
        self.reply(200)


NOW = None


def delete_directory(s, name, t):
    """What was in it can no longer be listed."""
    inside = {k: s.live.pop(k) for k in list(s.live) if k.startswith(name + "/")}
    s.gen += 1
    v = Version(None, min(x.created for x in inside.values()), s.gen)
    v.deleted, v.soft, v.inside = t, True, inside
    s.old.setdefault(name, []).append(v)


def serve(stores, now):
    global NOW
    NOW = now
    Handler.stores = stores
    ThreadingHTTPServer.request_queue_size = 256
    srv = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    srv.daemon_threads = True
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f"http://127.0.0.1:{srv.server_port}"
