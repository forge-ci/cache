"""S3 transport contract without network calls or cloud credentials."""

import io
import unittest
from datetime import UTC, datetime
from unittest.mock import Mock, patch

from cachelib.object_store import S3Store

ENDPOINT = "https://s3.us-west-004.backblazeb2.com"


class ServiceError(Exception):
    def __init__(self, code: str):
        self.response = {"Error": {"Code": code}}


class S3StoreTests(unittest.TestCase):
    def setUp(self):
        self.sdk = Mock()
        with patch("cachelib.object_store.import_module", return_value=self.sdk):
            self.store = S3Store(ENDPOINT, "bucket", "ci/repo/")
        self.client = self.sdk.client.return_value

    def test_optional_dependency_and_tls(self):
        with patch("cachelib.object_store.import_module", side_effect=ImportError):
            with self.assertRaisesRegex(OSError, "boto3"):
                S3Store(ENDPOINT, "bucket", "ci")
            for endpoint in ["http://host", "https://", "https://user:secret@host"]:
                with self.assertRaises(ValueError):
                    S3Store(endpoint, "bucket", "ci")
        self.assertEqual(self.sdk.client.call_args.kwargs["endpoint_url"], ENDPOINT)
        self.assertEqual(self.sdk.Config.call_args.kwargs["retries"]["total_max_attempts"], 3)

    def test_bucket_scope(self):
        self.store.put("chunks/abc", b"data")
        self.assertTrue(self.store.has("chunks/abc"))
        self.store.delete("chunks/abc")
        self.client.put_object.assert_called_once_with(
            Bucket="bucket", Key="ci/repo/chunks/abc", Body=b"data"
        )
        self.client.head_object.assert_called_once_with(Bucket="bucket", Key="ci/repo/chunks/abc")
        self.client.delete_object.assert_called_once_with(Bucket="bucket", Key="ci/repo/chunks/abc")

    def test_bounded_read_closes_stream(self):
        for data, limit in [(b"data", 4), (b"data", 3), (b"", 0)]:
            stream = io.BytesIO(data)
            self.client.get_object.return_value = {"Body": stream, "ContentLength": len(data)}
            if len(data) > limit:
                with self.assertRaises(OSError):
                    self.store.get("a", limit)
            else:
                self.assertEqual(self.store.get("a", limit), data)
            self.assertTrue(stream.closed)
        for data in (b"xx", b"xxxx"):
            self.client.get_object.return_value = {"Body": io.BytesIO(data), "ContentLength": 3}
            with self.assertRaises(OSError):
                self.store.get("a", 3)

    def test_missing_is_distinct_from_access_denied(self):
        self.client.get_object.side_effect = ServiceError("NoSuchKey")
        self.client.head_object.side_effect = ServiceError("404")
        self.assertFalse(self.store.has("a"))
        with self.assertRaises(FileNotFoundError):
            self.store.get("a", 4)
        self.client.head_object.side_effect = ServiceError("AccessDenied")
        with self.assertRaises(OSError):
            self.store.has("a")
        self.client.put_object.side_effect = ServiceError("SlowDown")
        with self.assertRaises(OSError):
            self.store.put("a", b"test")

    def test_paginated_relative_keys(self):
        pages = self.client.get_paginator.return_value.paginate
        pages.return_value = [
            {},
            {"Contents": [{"Key": "ci/repo/a", "LastModified": datetime.fromtimestamp(23, UTC)}]},
        ]
        self.assertEqual(list(self.store.keys()), [("a", 23.0)])
        pages.assert_called_once_with(Bucket="bucket", Prefix="ci/repo/")
