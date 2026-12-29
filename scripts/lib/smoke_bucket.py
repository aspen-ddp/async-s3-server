"""A smoke script's bucket, for clients.sh. Reads S3_ENDPOINT and the AWS_ variables that clients_start exports.

  python -I smoke_bucket.py create|empty|delete NAME    # create: makes it, or empties it if it is there; delete:
                                                        # empties and removes it, if it is there
  python -I smoke_bucket.py keys|uploads NAME [PREFIX]  # one per line, sorted; uploads: the unfinished ones
"""
import os
import sys

import boto3

s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])


def keys(bucket, prefix=""):
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for found in page.get("Contents", []):
            yield found["Key"]


def uploads(bucket, prefix=""):
    for page in s3.get_paginator("list_multipart_uploads").paginate(Bucket=bucket, Prefix=prefix):
        yield from page.get("Uploads", [])


def create(bucket):
    s3.create_bucket(Bucket=bucket)
    empty(bucket)


def empty(bucket):
    for upload in list(uploads(bucket)):
        s3.abort_multipart_upload(Bucket=bucket, Key=upload["Key"], UploadId=upload["UploadId"])
    found = list(keys(bucket))
    for start in range(0, len(found), 1000):
        batch = [{"Key": key} for key in found[start:start + 1000]]
        errors = s3.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True}).get("Errors")
        if errors:
            sys.exit(f"smoke_bucket.py: cannot delete from {bucket}: {errors[:5]}")


def delete(bucket):
    try:
        empty(bucket)
        s3.delete_bucket(Bucket=bucket)
    except s3.exceptions.NoSuchBucket:
        pass


command, name, *prefix = sys.argv[1:]
if command in ("create", "empty", "delete"):
    {"create": create, "empty": empty, "delete": delete}[command](name)
elif command == "keys":
    for key in sorted(keys(name, *prefix)):
        print(key)
elif command == "uploads":
    for key in sorted(upload["Key"] for upload in uploads(name, *prefix)):
        print(key)
else:
    sys.exit(__doc__)
