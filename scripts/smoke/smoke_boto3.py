"""boto3 smoke test against the standalone server. Reads S3_ENDPOINT, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY."""
import hashlib
import os
import sys
import tempfile

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError

MIB = 1024 * 1024
BUCKET = "smoke-boto3"
COPIES = "smoke-boto3-copies"


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL boto3: {message}")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(MIB), b""):
            h.update(chunk)
    return h.hexdigest()


def refused(call, **request):
    """The call fails with 412 Precondition Failed."""
    try:
        call(**request)
    except ClientError as e:
        status = e.response["ResponseMetadata"]["HTTPStatusCode"]
        check(status == 412, f"{request}: status {status}")
    else:
        check(False, f"{request}: not refused")


def main():
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], region_name="us-east-1")
    s3.create_bucket(Bucket=BUCKET)

    s3.put_object(Bucket=BUCKET, Key="small", Body=b"abcdefgh")
    ranged = s3.get_object(Bucket=BUCKET, Key="small", Range="bytes=1-3")["Body"].read()
    check(ranged == b"bcd", f"ranged GET returned {ranged!r}")

    with tempfile.TemporaryDirectory() as work:
        source = os.path.join(work, "large")
        with open(source, "wb") as f:
            f.write(os.urandom(20 * MIB))
        config = TransferConfig(multipart_threshold=8 * MIB, multipart_chunksize=8 * MIB)
        s3.upload_file(source, BUCKET, "large", Config=config)
        etag = s3.head_object(Bucket=BUCKET, Key="large")["ETag"]
        check(etag.strip('"').endswith("-3"), f"multipart ETag {etag}")
        back = os.path.join(work, "large.back")
        s3.download_file(BUCKET, "large", back, Config=config)
        check(sha256(source) == sha256(back), "downloaded large object differs")

        # CopyObject, one request whatever the size: the multipart
        # object keeps its ETag, and the copy outlives its source.
        s3.create_bucket(Bucket=COPIES)
        small = {"Bucket": BUCKET, "Key": "small"}
        s3.copy_object(Bucket=COPIES, Key="small", CopySource=small, MetadataDirective="REPLACE",
                       Metadata={"colour": "blue"})
        head = s3.head_object(Bucket=COPIES, Key="small")
        check(head["Metadata"] == {"colour": "blue"}, f"metadata of the copy {head['Metadata']}")
        check(s3.get_object(Bucket=COPIES, Key="small")["Body"].read() == b"abcdefgh", "small copy differs")
        refused(s3.copy_object, Bucket=COPIES, Key="other", CopySource=small, CopySourceIfMatch='"bad"')
        copied = s3.copy_object(Bucket=COPIES, Key="large", CopySource={"Bucket": BUCKET, "Key": "large"})
        check(copied["CopyObjectResult"]["ETag"] == etag, f"ETag of the copy {copied['CopyObjectResult']['ETag']}")
        s3.delete_object(Bucket=BUCKET, Key="large")
        os.remove(back)
        s3.download_file(COPIES, "large", back, Config=config)
        check(sha256(source) == sha256(back), "the copy of the large object differs")

        # The managed copy sends UploadPartCopy over its threshold: the source's plain ETag becomes one of 3 parts.
        with open(source, "rb") as f:
            whole = s3.put_object(Bucket=BUCKET, Key="whole", Body=f)["ETag"]
        s3.copy({"Bucket": BUCKET, "Key": "whole"}, COPIES, "managed", Config=config)
        managed = s3.head_object(Bucket=COPIES, Key="managed")["ETag"]
        check("-" not in whole and managed.strip('"').endswith("-3"), f"managed copy ETag {managed} of {whole}")
        s3.delete_object(Bucket=BUCKET, Key="whole")
        os.remove(back)
        s3.download_file(COPIES, "managed", back, Config=config)
        check(sha256(source) == sha256(back), "the managed copy differs")
        s3.delete_objects(Bucket=COPIES, Delete={"Objects": [{"Key": k} for k in ("small", "large", "managed")]})
        s3.delete_bucket(Bucket=COPIES)

    keys = [f"p/{n:02d}" for n in range(25)]
    for key in keys:
        s3.put_object(Bucket=BUCKET, Key=key, Body=key.encode())
    pages = list(s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix="p/", PaginationConfig={"PageSize": 10}))
    listed = [o["Key"] for page in pages for o in page.get("Contents", [])]
    check(len(pages) == 3, f"{len(pages)} pages")
    check(listed == keys, f"listed {listed}")

    etag = s3.put_object(Bucket=BUCKET, Key="cond", Body=b"first", IfNoneMatch="*")["ETag"]
    refused(s3.put_object, Bucket=BUCKET, Key="cond", Body=b"second", IfNoneMatch="*")
    refused(s3.delete_object, Bucket=BUCKET, Key="cond", IfMatch='"bad"')
    s3.delete_object(Bucket=BUCKET, Key="cond", IfMatch=etag)
    left = s3.list_objects_v2(Bucket=BUCKET, Prefix="cond").get("KeyCount")
    check(left == 0, f"{left} objects left after the conditional delete")

    everything = keys + ["small"]
    deleted = s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in everything]})
    check(not deleted.get("Errors"), f"delete errors {deleted.get('Errors')}")
    s3.delete_bucket(Bucket=BUCKET)
    print("PASS boto3")


if __name__ == "__main__":
    main()
