"""Tests for cleanup_shim.py with a fake boto3 client (stdlib only)."""
import sys
import types
import unittest
from unittest import mock

from cleanup_shim import list_versions, pytest_collection_finish, unblocking


class FakeClient:
    """Pages uploads and objects `page` at a time, as S3 does with its markers and tokens."""

    def __init__(self, keys, uploads, page):
        self.keys, self.uploads, self.page = sorted(keys), sorted(uploads), page
        self.aborted = []
        self.unblocked = []

    def delete_public_access_block(self, Bucket):
        self.unblocked.append(Bucket)

    def list_multipart_uploads(self, Bucket, KeyMarker="", UploadIdMarker=""):
        rest = [u for u in self.uploads if (u[0], u[1]) > (KeyMarker, UploadIdMarker)]
        batch, more = rest[:self.page], len(rest) > self.page
        response = {"Uploads": [{"Key": k, "UploadId": i} for k, i in batch], "IsTruncated": more}
        if more:
            response["NextKeyMarker"], response["NextUploadIdMarker"] = batch[-1]
        return response

    def abort_multipart_upload(self, Bucket, Key, UploadId):
        self.aborted.append((Key, UploadId))

    def list_objects_v2(self, Bucket, MaxKeys, ContinuationToken=None):
        start = int(ContinuationToken or 0)
        batch = self.keys[start:start + MaxKeys]
        response = {"Contents": [{"Key": k} for k in batch], "IsTruncated": start + MaxKeys < len(self.keys)}
        if response["IsTruncated"]:
            response["NextContinuationToken"] = str(start + MaxKeys)
        return response


class CleanupShimTest(unittest.TestCase):

    def test_every_upload_is_aborted_across_pages(self):
        uploads = [(f"k{n % 3}", f"u{n:02d}") for n in range(7)]
        client = FakeClient([], uploads, page=2)
        self.assertEqual(list(list_versions(client, "b", 128)), [])
        self.assertEqual(sorted(client.aborted), sorted(uploads))

    def test_every_object_is_listed_in_batches(self):
        keys = [f"o{n:02d}" for n in range(5)]
        client = FakeClient(keys, [], page=2)
        self.assertEqual(list(list_versions(client, "b", 2)),
                         [[{"Key": "o00"}, {"Key": "o01"}], [{"Key": "o02"}, {"Key": "o03"}], [{"Key": "o04"}]])


def functional(client):
    """A stand-in for s3tests.functional, whose own client is `client`: its buckets are named after what was asked."""
    module = types.ModuleType("s3tests.functional")
    module.asked = []

    def get_new_bucket(client=None, name=None):
        module.asked.append((client, name))
        return name or "new"

    module.get_client = lambda: client
    module.get_new_bucket = get_new_bucket
    return module


class UnblockingTest(unittest.TestCase):

    def test_a_new_bucket_is_returned_and_unblocked_once(self):
        client = FakeClient([], [], page=2)
        module = functional(client)
        self.assertEqual(unblocking(module.get_new_bucket, module)(), "new")
        self.assertEqual(client.unblocked, ["new"])
        self.assertEqual(module.asked, [(None, None)])

    def test_the_client_given_makes_and_unblocks_the_bucket(self):
        default, given = FakeClient([], [], page=2), FakeClient([], [], page=2)
        module = functional(default)
        get_new_bucket = unblocking(module.get_new_bucket, module)
        self.assertEqual(get_new_bucket(given, "a"), "a")
        self.assertEqual(get_new_bucket(client=given, name="b"), "b")
        self.assertEqual((given.unblocked, default.unblocked), (["a", "b"], []))
        self.assertEqual(module.asked, [(given, "a"), (given, "b")])

    def test_it_replaces_the_original_wherever_it_was_imported(self):
        client = FakeClient([], [], page=2)
        module = functional(client)
        original = module.get_new_bucket
        importer = types.ModuleType("s3tests.functional.test_s3")
        importer.get_new_bucket = original
        own = types.ModuleType("s3tests.functional.own")
        own.get_new_bucket = lambda: "its own"
        outside = types.ModuleType("outside")
        outside.get_new_bucket = original
        modules = {m.__name__: m for m in (module, importer, own, outside)}
        with mock.patch.dict(sys.modules, modules):
            pytest_collection_finish(session=None)
        self.assertIs(module.list_versions, list_versions)
        self.assertEqual(importer.get_new_bucket(), "new")
        self.assertEqual(module.get_new_bucket(), "new")
        self.assertEqual(client.unblocked, ["new", "new"])
        self.assertEqual(own.get_new_bucket(), "its own")
        self.assertIs(outside.get_new_bucket, original)


if __name__ == "__main__":
    unittest.main()
