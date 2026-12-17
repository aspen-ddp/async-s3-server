"""Tests for cleanup_shim.py with a fake boto3 client (stdlib only)."""
import unittest

from cleanup_shim import list_versions


class FakeClient:
    """Pages uploads and objects `page` at a time, as S3 does with its markers and tokens."""

    def __init__(self, keys, uploads, page):
        self.keys, self.uploads, self.page = sorted(keys), sorted(uploads), page
        self.aborted = []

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


if __name__ == "__main__":
    unittest.main()
