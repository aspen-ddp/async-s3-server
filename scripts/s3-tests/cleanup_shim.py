"""A pytest plugin for running ceph/s3-tests against async-s3-server (load with `-p cleanup_shim`).

s3-tests empties every test bucket before and after each test by listing object versions (`list_object_versions`,
`GET /bucket?versions`). ListObjectVersions belongs to versioning, outside Phase 1, so the server answers it with
NotImplemented and every test after the first would error in setup. This plugin replaces s3-tests' `list_versions`
helper with a ListObjectsV2 listing, and aborts the bucket's in-progress multipart uploads first.

It also opens every bucket that an S3 client of boto3 makes: Ceph's buckets start unblocked and with ACLs on, and its
tests make public ones in one call, while a bucket here starts blocked and with ACLs off, as on AWS. So CreateBucket is
followed by the calls that lift the block and remove the ownership setting (unless the test named one), and then by
PutBucketAcl for a public ACL, which CreateBucket refuses here.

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


# The canned ACLs that CreateBucket refuses for a new bucket, which is blocked.
PUBLIC_ACLS = ("public-read", "public-read-write", "authenticated-read")


def opened(client):
    """`client`, whose `create_bucket` also opens the new bucket, as above. It answers what CreateBucket did; if that
    fails, nothing follows it.
    """
    create = client.create_bucket

    @functools.wraps(create)
    def create_open_bucket(**request):
        acl = request.get("ACL")
        if acl in PUBLIC_ACLS:
            del request["ACL"]
        response = create(**request)
        bucket = request["Bucket"]
        client.delete_public_access_block(Bucket=bucket)
        if "ObjectOwnership" not in request:
            client.delete_bucket_ownership_controls(Bucket=bucket)
        if acl in PUBLIC_ACLS:
            client.put_bucket_acl(Bucket=bucket, ACL=acl)
        return response

    client.create_bucket = create_open_bucket
    return client


def opening(make, s3_client):
    """`make` (`boto3.client` or `boto3.resource`), whose clients for S3, `s3_client(made)`, open their buckets."""
    @functools.wraps(make)
    def make_opening(*args, **kwargs):
        made = make(*args, **kwargs)
        service = args[0] if args else kwargs.get("service_name")
        if service == "s3":
            opened(s3_client(made))
        return made
    return make_opening


def pytest_configure(config):
    # Before any client is made: s3-tests makes them all by `boto3.client` and `boto3.resource`, as its tests run.
    import boto3
    boto3.client = opening(boto3.client, lambda client: client)
    boto3.resource = opening(boto3.resource, lambda resource: resource.meta.client)


def pytest_collection_finish(session):
    # Not pytest_configure: s3tests is importable only once collection has put the rootdir on sys.path.
    module = sys.modules.get("s3tests.functional")
    if module is None:
        raise RuntimeError("cleanup_shim: s3tests.functional was not imported by collection")
    module.list_versions = list_versions
