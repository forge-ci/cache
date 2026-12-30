"""Optional S3 transport. Use the SDK credential chain and AWS_DEFAULT_REGION
(bucket region for B2, auto for R2). Clients are shared by transfer threads.
"""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from datetime import datetime
from importlib import import_module
from typing import BinaryIO, NamedTuple, TypedDict
from urllib.parse import urlsplit


class _Object(TypedDict):
    Body: BinaryIO
    ContentLength: int


class _Item(TypedDict):
    Key: str
    LastModified: datetime


class _Page(TypedDict, total=False):
    Contents: list[_Item]


class _Error(TypedDict, total=False):
    Code: str


class _Response(TypedDict, total=False):
    Error: _Error


class ObjectInfo(NamedTuple):
    key: str
    modified: float


@contextmanager
def _service(operation: str, *, lookup: bool = False) -> Iterator[None]:
    """Only an explicit object miss permits a cache fill."""
    try:
        yield
    except Exception as exc:
        response: _Response = getattr(exc, "response", _Response())
        error: _Error = response.get("Error", {})
        code = error.get("Code")
        if lookup and code in ("NoSuchKey", "NotFound", "404"):
            raise FileNotFoundError("missing S3 object") from exc
        raise OSError(f"S3 {operation} failed") from exc


class S3Store:
    def __init__(self, endpoint: str, bucket: str, prefix: str):
        url = urlsplit(endpoint)
        if (
            url.scheme != "https"
            or not url.hostname
            or url.username is not None
            or url.query
            or url.fragment
        ):
            raise ValueError(
                "S3 endpoint must be an HTTPS URL without credentials, query or fragment"
            )
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        if self.prefix:
            self.prefix += "/"
        try:
            boto3 = import_module("boto3")
            config = import_module("botocore.config").Config
        except ImportError as exc:
            raise OSError("S3 storage requires boto3") from exc
        with _service("setup"):
            self.client = boto3.client(
                "s3",
                endpoint_url=endpoint,
                config=config(
                    signature_version="s3v4",
                    retries={"mode": "standard", "total_max_attempts": 3},
                    connect_timeout=5,
                    read_timeout=60,
                ),
            )

    def get(self, key: str, limit: int) -> bytes:
        if limit < 0:
            raise ValueError("negative read limit")
        with _service("get", lookup=True):
            result: _Object = self.client.get_object(Bucket=self.bucket, Key=self.prefix + key)
            with closing(result["Body"]) as body:
                length = result["ContentLength"]
                if not 0 <= length <= limit:
                    raise OSError("S3 object exceeds read limit")
                data: bytes = body.read(length + 1)
                if len(data) != length:
                    raise OSError("S3 response length mismatch")
                return data

    def has(self, key: str) -> bool:
        try:
            with _service("head", lookup=True):
                self.client.head_object(Bucket=self.bucket, Key=self.prefix + key)
        except FileNotFoundError:
            return False
        return True

    def put(self, key: str, data: bytes) -> None:
        with _service("put"):
            self.client.put_object(Bucket=self.bucket, Key=self.prefix + key, Body=data)

    def keys(self) -> Iterator[ObjectInfo]:
        with _service("list"):
            paginator = self.client.get_paginator("list_objects_v2")
            page: _Page
            for page in paginator.paginate(Bucket=self.bucket, Prefix=self.prefix):
                for item in page.get("Contents", []):
                    yield ObjectInfo(
                        item["Key"].removeprefix(self.prefix), item["LastModified"].timestamp()
                    )

    def delete(self, key: str) -> None:
        with _service("delete"):
            self.client.delete_object(Bucket=self.bucket, Key=self.prefix + key)
