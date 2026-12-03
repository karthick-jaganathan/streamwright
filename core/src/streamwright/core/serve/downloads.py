#!/usr/bin/env python
# /*************************************************************************
# * Copyright 2026 Karthick Jaganathan
# *
# * Licensed under the Apache License, Version 2.0 (the "License");
# * you may not use this file except in compliance with the License.
# * You may obtain a copy of the License at
# *
# * https://www.apache.org/licenses/LICENSE-2.0
# *
# * Unless required by applicable law or agreed to in writing, software
# * distributed under the License is distributed on an "AS IS" BASIS,
# * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# * See the License for the specific language governing permissions and
# * limitations under the License.
# **************************************************************************/
"""
Downloads (a job entry's `downloads` in serve.yaml): the files a run's file outputs wrote, offered to its caller.
A large result is a file the job writes (S3, or a local or NAS folder); the caller polls the run and fetches it.

    downloads:
      outputs: [keywords_export]   # file outputs of the job; each names its file with {run_id}: one per request
      via: stream                  # stream (default): serve sends the bytes (GET /v1/runs/{id}/downloads/OUTPUT/N);
                                   # url: a pre-signed S3 URL; location: the path alone (callers with their own access)
      expires: 15m                 # via url: how long each URL works; a new one is made on every GET /v1/runs/{id}
      available_for: 24h           # after the run ends; then 410. Keep the store's own retention at least this long

The caller never chooses a path: the job's connection roots, `path` and `{run_id}` do. serve reads the files with its
own read-only access, never the job's secrets: S3 credentials from the AWS default chain (AWS_ACCESS_KEY_ID and
AWS_SECRET_ACCESS_KEY, or botocore's chain - profiles, instance and pod roles - when it is installed), a local or NAS
folder mounted at the same path as on the workers. URLs are made when a run is shown and never stored or logged.
"""

import datetime
import hashlib
import hmac
import importlib
import os
import threading
import urllib.parse
import urllib.request
from dataclasses import dataclass
from types import MappingProxyType

from streamwright.core.jobs.duckdb.adapter import check_location
from streamwright.core.jobs.fields import Field
from streamwright.core.validation.vocabulary import DURATION_PATTERN

__all__ = ["DOWNLOADS_FIELD", "AwsCredentials", "Downloads", "Target", "download_targets", "media_type",
           "open_download", "presign_s3", "summary_files"]

VIA = ("stream", "url", "location")
DEFAULT_EXPIRES = "15m"
DEFAULT_AVAILABLE_FOR = "24h"
MAX_URL_SECONDS = 7 * 86400                       # a SigV4 pre-signed URL works at most 7 days
CHUNK = 1024 * 1024
DOWNLOADS_FIELD = Field("object", fields={
    "outputs": Field("array", required=True, min_items=1, items=Field("string"),
                     description="file outputs of the job whose files the run's caller may download"),
    "via": Field("string", enum=VIA, description="stream (default): serve sends the bytes; url: a pre-signed S3 URL; "
                                                 "location: the file's path only"),
    "expires": Field("string", pattern=DURATION_PATTERN,
                     description="via url: how long each URL works (default %s, at most 7d)" % DEFAULT_EXPIRES),
    "available_for": Field("string", pattern=DURATION_PATTERN,
                           description="how long after the run ends its files are offered (default %s); then 410" %
                                       DEFAULT_AVAILABLE_FOR),
}, description="the files of the job's file outputs a caller may download")
_FOLDER_OPTIONS = frozenset(("file_size_bytes", "per_thread_output", "partition_by"))
_MEDIA = MappingProxyType({"csv": "text/csv", "tsv": "text/tab-separated-values", "json": "application/x-ndjson",
                           "jsonl": "application/x-ndjson", "parquet": "application/vnd.apache.parquet"})
_COMPRESSED = MappingProxyType({".gz": "gzip", ".zst": "zstd"})
_LITERAL_S3 = ("region", "endpoint", "url_style", "use_ssl")


@dataclass(frozen=True)
class Downloads:
    """A job entry's `downloads`."""
    outputs: tuple
    via: str
    expires_seconds: int
    available_seconds: int


@dataclass(frozen=True)
class Target:
    """One download output: its format and where its files are (a local or NAS folder, or S3)."""
    output: str
    format: str
    compression: str | None                      # from options.compression (else from each file's extension)
    roots: tuple                                 # the connection's roots (local ones absolute)
    s3: object = None                            # S3: {region, endpoint, url_style, use_ssl}; None: local files

    def compression_of(self, location):
        if self.compression:
            return None if self.compression in ("none", "uncompressed") else self.compression
        return next((kind for suffix, kind in _COMPRESSED.items() if location.endswith(suffix)), None)


def download_targets(downloads, job, folder, where):
    """
    ({output: Target}, problems) of a job entry's `downloads` over its manifest `job` (as written; `folder`: the
    manifest's folder, which local roots are relative to).
    """
    if downloads is None:
        return {}, []
    outputs = {item.get("name"): item for item in job.get("outputs") or () if isinstance(item, dict)}
    connections = job.get("connections") or {}
    found, problems = {}, []
    for name in downloads.outputs:
        here = "%s.downloads.outputs: %s" % (where, name)
        item = outputs.get(name)
        connection = connections.get((item or {}).get("connection")) if item else None
        roots = (connection or {}).get("roots")
        if item is None:
            problems.append("%s: the job has no output %r" % (here, name))
            continue
        if not isinstance(roots, list) or not item.get("path") or not item.get("format"):
            problems.append("%s: not a file output (a connection with roots, a path and a format)" % here)
            continue
        names = "%s %s" % (item.get("file_name") or "", item.get("layout") or "")
        if "{run_id}" not in names:
            problems.append("%s: its file_name or layout needs {run_id}: two requests would write the same file" %
                            here)
        if (job.get("runtime") or {}).get("fan_out") and "{batch_id}" not in names:
            problems.append("%s: with runtime.fan_out, its file_name or layout also needs {batch_id}: the passes of a "
                            "request would write the same file" % here)
        if any("{{" in str(root) for root in roots) and downloads.via != "location":
            problems.append("%s: serve reads the files itself: the connection's roots must be fixed values (or `via: "
                            "location`)" % here)
        folders = sorted(_FOLDER_OPTIONS & ({key.lower() for key in item.get("options") or {}} |
                                            ({"partition_by"} if item.get("partition_by") else set())))
        if folders:
            problems.append("%s: %s write a folder of files; use split_by for parts" % (here, ", ".join(folders)))
        remote = [root for root in roots if "://" in str(root)]
        if remote and not all(str(root).startswith("s3://") for root in remote) and downloads.via != "location":
            problems.append("%s: serve reads S3 and local files; give `via: location` for %s" % (
                here, remote[0].split("://")[0] + "://"))
        s3 = None
        if remote and all(str(root).startswith("s3://") for root in remote):
            templated = [key for key in _LITERAL_S3 if "{{" in str(connection.get(key, ""))]
            if templated and downloads.via != "location":
                problems.append("%s: serve reads the files itself: the connection's %s must be fixed values" % (
                    here, ", ".join(templated)))
            s3 = MappingProxyType({key: connection.get(key) for key in _LITERAL_S3})
        elif downloads.via == "url":
            problems.append("%s: `via: url` is for S3 files (a pre-signed URL); local files use `via: stream`" % here)
        compression = (item.get("options") or {}).get("compression")
        found[name] = Target(name, str(item["format"]).lower(), None if compression is None else str(compression),
                             tuple(str(root) if "://" in str(root) else os.path.normpath(os.path.join(folder, root))
                                   for root in roots), s3)
    if downloads.expires_seconds > MAX_URL_SECONDS:
        problems.append("%s.downloads.expires: at most 7d (a pre-signed URL's limit)" % where)
    return found, problems


def summary_files(result, outputs):
    """
    The run summary's `downloads`: {output: {rows, files: [{location, bytes}]}} of the download outputs the run
    wrote (bytes for local files only). Stored with the run; serve turns locations into what `via` says.
    """
    found = {}
    for name in outputs:
        locations = [location for location in result.locations.get(name) or () if location]
        if not locations:
            continue
        files = []
        for location in locations:
            entry = {"location": location}
            if "://" not in location and os.path.isfile(location):
                entry["bytes"] = os.path.getsize(location)
            files.append(entry)
        found[name] = {"rows": result.outputs.get(name), "files": files}
    return found


def media_type(target, location):
    """The Content-Type of a download: the compression's, else the format's."""
    return "application/gzip" if target.compression_of(location) == "gzip" else (
        "application/zstd" if target.compression_of(location) == "zstd" else
        _MEDIA.get(target.format, "application/octet-stream"))


# --- S3 ---------------------------------------------------------------------------------------------------------

class AwsCredentials:
    """
    Serve's own AWS access: the AWS_* variables, else botocore's credential chain, looked up once and asked on each
    request (credentials it found renew themselves: an instance role, SSO).
    """

    def __init__(self, environ=None):
        self.environ = os.environ if environ is None else environ
        self._chain, self._looked, self._lock = None, False, threading.Lock()

    def current(self):
        """(access key id, secret, session token or None), or None when there is none."""
        environ = self.environ
        if environ.get("AWS_ACCESS_KEY_ID") and environ.get("AWS_SECRET_ACCESS_KEY"):
            return environ["AWS_ACCESS_KEY_ID"], environ["AWS_SECRET_ACCESS_KEY"], environ.get("AWS_SESSION_TOKEN")
        with self._lock:
            if not self._looked:
                self._chain, self._looked = _credential_chain(), True
        if self._chain is None:
            return None
        frozen = self._chain.get_frozen_credentials()
        return frozen.access_key, frozen.secret_key, frozen.token


def _credential_chain():
    try:
        botocore = importlib.import_module("botocore.session")
    except ImportError:
        return None
    return botocore.get_session().get_credentials()


def _hmac(key, text):
    return hmac.new(key, text.encode("utf-8"), hashlib.sha256).digest()


def _s3_address(location, s3):
    """(scheme, host, path, region) of an s3://bucket/key location through the connection's S3 settings."""
    bucket, _, key = location[len("s3://"):].partition("/")
    region = (s3 or {}).get("region") or os.environ.get("AWS_REGION") or "us-east-1"
    endpoint = (s3 or {}).get("endpoint") or ("s3.%s.amazonaws.com" % region)
    scheme = "http" if (s3 or {}).get("use_ssl") is False else "https"
    if (s3 or {}).get("url_style") == "path":
        return scheme, endpoint, "/%s/%s" % (bucket, key), region
    return scheme, "%s.%s" % (bucket, endpoint), "/" + key, region


def presign_s3(location, s3, credentials, expires, now=None):
    """A pre-signed GET URL (AWS Signature Version 4, query string) of an s3:// location, valid `expires` seconds."""
    access_key, secret, token = credentials
    scheme, host, path, region = _s3_address(location, s3)
    now = now or datetime.datetime.now(datetime.UTC)
    stamp, day = now.strftime("%Y%m%dT%H%M%SZ"), now.strftime("%Y%m%d")
    scope = "%s/%s/s3/aws4_request" % (day, region)
    query = {"X-Amz-Algorithm": "AWS4-HMAC-SHA256", "X-Amz-Credential": "%s/%s" % (access_key, scope),
             "X-Amz-Date": stamp, "X-Amz-Expires": str(int(expires)), "X-Amz-SignedHeaders": "host"}
    if token:
        query["X-Amz-Security-Token"] = token
    canonical_query = "&".join("%s=%s" % (urllib.parse.quote(key, safe="-_.~"), urllib.parse.quote(value, safe="-_.~"))
                               for key, value in sorted(query.items()))
    canonical_path = urllib.parse.quote(path, safe="/-_.~")
    request = "\n".join(("GET", canonical_path, canonical_query, "host:%s\n" % host, "host", "UNSIGNED-PAYLOAD"))
    text = "\n".join(("AWS4-HMAC-SHA256", stamp, scope, hashlib.sha256(request.encode("utf-8")).hexdigest()))
    key = _hmac(_hmac(_hmac(_hmac(("AWS4" + secret).encode("utf-8"), day), region), "s3"), "aws4_request")
    signature = hmac.new(key, text.encode("utf-8"), hashlib.sha256).hexdigest()
    return "%s://%s%s?%s&X-Amz-Signature=%s" % (scheme, host, canonical_path, canonical_query, signature)


# --- streaming --------------------------------------------------------------------------------------------------

def open_download(target, location, credentials=None):
    """
    (chunks, size or None) of a download's bytes: a local file inside the target's roots, or an S3 object read with
    serve's own credentials. Raises OSError when it cannot be opened; AdapterError for a path outside the roots.
    """
    check_location(location, list(target.roots), what="download")
    if "://" not in location:
        return _file_chunks(location), os.path.getsize(location)      # FileNotFoundError: gone
    if credentials is None:
        raise OSError("serve has no AWS credentials to read %s" % location.split("/")[2])
    response = urllib.request.urlopen(presign_s3(location, target.s3, credentials, 60), timeout=30)
    size = response.headers.get("Content-Length")
    return _chunks(response), int(size) if size and size.isdigit() else None


def _file_chunks(path):
    with open(path, "rb") as stream:
        yield from _chunks(stream)


def _chunks(stream):
    try:
        while True:
            chunk = stream.read(CHUNK)
            if not chunk:
                return
            yield chunk
    finally:
        stream.close()

