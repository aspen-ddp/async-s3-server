"""Tests for cleanup_shim.py with a fake boto3 client (stdlib only)."""
import sys
import types
import unittest
from unittest import mock

from cleanup_shim import opened, pytest_configure


class BucketClient:
    """Records the calls made on it; `refuses` makes CreateBucket fail."""

    def __init__(self, refuses=None):
        self.calls = []
        self.refuses = refuses

    def create_bucket(self, **request):
        self.calls.append(("create_bucket", request))
        if self.refuses:
            raise self.refuses
        return {"Location": "/" + request["Bucket"]}

    def delete_public_access_block(self, **request):
        self.calls.append(("delete_public_access_block", request))

    def delete_bucket_ownership_controls(self, **request):
        self.calls.append(("delete_bucket_ownership_controls", request))

    def put_bucket_acl(self, **request):
        self.calls.append(("put_bucket_acl", request))


B = {"Bucket": "b"}
UNBLOCK = ("delete_public_access_block", B)
DISOWN = ("delete_bucket_ownership_controls", B)


class OpenedTest(unittest.TestCase):

    def test_a_new_bucket_is_unblocked_and_loses_its_ownership_setting(self):
        client = opened(BucketClient())
        self.assertEqual(client.create_bucket(Bucket="b"), {"Location": "/b"})
        self.assertEqual(client.calls, [("create_bucket", B), UNBLOCK, DISOWN])

    def test_a_public_acl_is_held_back_and_put_once_the_bucket_is_open(self):
        for acl in ("public-read", "public-read-write", "authenticated-read"):
            client = opened(BucketClient())
            self.assertEqual(client.create_bucket(Bucket="b", ACL=acl), {"Location": "/b"})
            self.assertEqual(client.calls,
                             [("create_bucket", B), UNBLOCK, DISOWN, ("put_bucket_acl", {"Bucket": "b", "ACL": acl})])

    def test_another_acl_goes_with_the_create(self):
        client = opened(BucketClient())
        client.create_bucket(Bucket="b", ACL="private")
        self.assertEqual(client.calls, [("create_bucket", {"Bucket": "b", "ACL": "private"}), UNBLOCK, DISOWN])

    def test_an_ownership_that_was_named_stays(self):
        client = opened(BucketClient())
        client.create_bucket(Bucket="b", ObjectOwnership="ObjectWriter", ACL="public-read")
        self.assertEqual(client.calls, [("create_bucket", {"Bucket": "b", "ObjectOwnership": "ObjectWriter"}), UNBLOCK,
                                        ("put_bucket_acl", {"Bucket": "b", "ACL": "public-read"})])

    def test_nothing_follows_a_create_that_fails(self):
        client = opened(BucketClient(refuses=RuntimeError("no")))
        with self.assertRaises(RuntimeError):
            client.create_bucket(Bucket="b", ACL="public-read")
        self.assertEqual(client.calls, [("create_bucket", B)])


class ConfigureTest(unittest.TestCase):

    def test_every_s3_client_and_resource_of_boto3_opens_its_buckets(self):
        def client(service_name, **kwargs):
            return BucketClient()

        def resource(service_name, **kwargs):
            return types.SimpleNamespace(meta=types.SimpleNamespace(client=BucketClient()))

        boto3 = types.ModuleType("boto3")
        boto3.client, boto3.resource = client, resource
        with mock.patch.dict(sys.modules, {"boto3": boto3}):
            pytest_configure(config=None)
        for s3 in (boto3.client("s3"), boto3.client(service_name="s3", region_name=""),
                   boto3.resource("s3").meta.client):
            s3.create_bucket(Bucket="b")
            self.assertEqual([name for name, _ in s3.calls],
                             ["create_bucket", "delete_public_access_block", "delete_bucket_ownership_controls"])
        for other in (boto3.client("iam"), boto3.client(service_name="sts"), boto3.resource("sqs").meta.client):
            other.create_bucket(Bucket="b")
            self.assertEqual([name for name, _ in other.calls], ["create_bucket"])


if __name__ == "__main__":
    unittest.main()
