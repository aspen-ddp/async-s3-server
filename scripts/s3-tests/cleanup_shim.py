"""A pytest plugin for running ceph/s3-tests against async-s3-server (load with `-p cleanup_shim`).

s3-tests empties every test bucket before and after each test by listing object versions (`list_object_versions`,
`GET /bucket?versions`). ListObjectVersions belongs to versioning, outside Phase 1, so the server answers it with
NotImplemented and every test after the first would error in setup. This plugin replaces s3-tests' `list_versions`
helper with a ListObjectsV2 listing, and aborts the bucket's in-progress multipart uploads first. It changes cleanup
only, never a test body.
"""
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


def pytest_collection_finish(session):
    # Not pytest_configure: s3tests is importable only once collection has put the rootdir on sys.path.
    module = sys.modules.get("s3tests.functional")
    if module is None:
        raise RuntimeError("cleanup_shim: s3tests.functional was not imported by collection")
    module.list_versions = list_versions
