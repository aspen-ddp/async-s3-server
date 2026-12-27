"""A pytest plugin for running ceph/s3-tests against async-s3-server (load with `-p cleanup_shim`).

s3-tests empties every test bucket before and after each test by listing object versions (`list_object_versions`,
`GET /bucket?versions`). ListObjectVersions belongs to versioning, outside Phase 1, so the server answers it with
NotImplemented and every test after the first would error in setup. This plugin replaces s3-tests' `list_versions`
helper with a ListObjectsV2 listing, and aborts the bucket's in-progress multipart uploads first.

It also lifts the public access block of each bucket that `get_new_bucket` makes: Ceph's buckets start unblocked, and
its tests of public policies rely on that, while a bucket here starts with all four settings on, as on AWS.

It changes how buckets are made and cleaned up, never a test body.
"""
import functools
import sys


def list_versions(client, bucket, batch_size):
    """Batches of `{'Key': key}` for every object in `bucket`, as `delete_objects` takes them."""
    markers = {}
    while True:
        uploads = client.list_multipart_uploads(Bucket=bucket, **markers)
        for upload in uploads.get("Uploads", []):
            client.abort_multipart_upload(Bucket=bucket, Key=upload["Key"], UploadId=upload["UploadId"])
        if not uploads.get("IsTruncated"):
            break
        markers = {"KeyMarker": uploads["NextKeyMarker"], "UploadIdMarker": uploads["NextUploadIdMarker"]}
    kwargs = {"Bucket": bucket, "MaxKeys": batch_size}
    while True:
        listing = client.list_objects_v2(**kwargs)
        objects = [{"Key": o["Key"]} for o in listing.get("Contents", [])]
        if objects:
            yield objects
        if not listing.get("IsTruncated"):
            return
        kwargs["ContinuationToken"] = listing["NextContinuationToken"]


def unblocking(get_new_bucket, module):
    """`get_new_bucket` of `module` (s3tests.functional), which also lifts the new bucket's public access block, with
    the client that made it: Ceph's buckets start unblocked.
    """
    @functools.wraps(get_new_bucket)
    def get_new_unblocked_bucket(client=None, name=None):
        bucket = get_new_bucket(client, name)
        (client or module.get_client()).delete_public_access_block(Bucket=bucket)
        return bucket
    return get_new_unblocked_bucket


def pytest_collection_finish(session):
    # Not pytest_configure: s3tests is importable only once collection has put the rootdir on sys.path.
    module = sys.modules.get("s3tests.functional")
    if module is None:
        raise RuntimeError("cleanup_shim: s3tests.functional was not imported by collection")
    module.list_versions = list_versions
    # Test modules import it by name, so each holds the original.
    original = module.get_new_bucket
    replacement = unblocking(original, module)
    for name, holder in list(sys.modules.items()):
        if (name + ".").startswith("s3tests.functional.") and getattr(holder, "get_new_bucket", None) is original:
            holder.get_new_bucket = replacement
