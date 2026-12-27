"""boto3 smoke test against the standalone server. Reads S3_ENDPOINT, AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY."""
import hashlib
import json
import os
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import ClientError

MIB = 1024 * 1024
BUCKET = "smoke-boto3"
COPIES = "smoke-boto3-copies"
ACLS = "smoke-boto3-acls"


def check(condition, message):
    if not condition:
        sys.exit(f"FAIL boto3: {message}")


def sha256(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(MIB), b""):
            h.update(chunk)
    return h.hexdigest()


def error_of(call, **request):
    """The error code the call fails with."""
    try:
        call(**request)
    except ClientError as e:
        return e.response["Error"]["Code"]
    check(False, f"{request}: not refused")


def refused(call, **request):
    """The call fails with 412 Precondition Failed."""
    try:
        call(**request)
    except ClientError as e:
        status = e.response["ResponseMetadata"]["HTTPStatusCode"]
        check(status == 412, f"{request}: status {status}")
    else:
        check(False, f"{request}: not refused")


def answer(url, method="GET", body=None, headers=None):
    """The status, headers and body of the answer to `url`, fetched without boto3 and so without credentials."""
    request = urllib.request.Request(url, data=body, method=method, headers=headers or {})
    try:
        with urllib.request.urlopen(request, timeout=30) as response:
            return response.status, response.headers, response.read()
    except urllib.error.HTTPError as e:
        with e:
            return e.code, e.headers, e.read()


def fetch(url, method="GET", body=None, headers=None):
    """`answer` without the headers."""
    status, _, body = answer(url, method, body, headers)
    return status, body


def altered(url):
    """`url` with the last hex digit of its signature changed."""
    query = urllib.parse.urlsplit(url).query
    signature = urllib.parse.parse_qs(query)["X-Amz-Signature"][0]
    return url.replace(signature, signature[:-1] + ("0" if signature[-1] != "0" else "1"))


def presigned(s3, endpoint):
    """PUT and GET through URLs that `s3` signs, which must start with `endpoint`."""
    bucket = BUCKET
    key = "presigned"
    target = {"Bucket": bucket, "Key": key}
    put = s3.generate_presigned_url("put_object", ExpiresIn=60,
                                    Params={**target, "Metadata": {"colour": "blue"}, "ContentType": "text/plain"})
    check(put.startswith(endpoint), f"presigned URL {put} is not at {endpoint}")
    headers = {"Content-Type": "text/plain", "x-amz-meta-colour": "blue"}
    status, body = fetch(put, "PUT", b"presigned bytes", headers)
    check(status == 200, f"presigned PUT: {status} {body!r}")
    head = s3.head_object(**target)
    check(head["Metadata"] == {"colour": "blue"}, f"metadata of the presigned PUT {head['Metadata']}")
    check(head["ContentType"] == "text/plain", f"content type of the presigned PUT {head['ContentType']}")

    get = s3.generate_presigned_url("get_object", Params=target, ExpiresIn=60)
    check(get.startswith(endpoint), f"presigned URL {get} is not at {endpoint}")
    status, body = fetch(get)
    check((status, body) == (200, b"presigned bytes"), f"presigned GET: {status} {body!r}")
    # With the PUT's signed headers, so that only the method differs.
    status, body = fetch(put, headers=headers)
    check(status == 403 and b"SignatureDoesNotMatch" in body, f"a PUT's URL used for GET: {status} {body!r}")
    status, body = fetch(altered(get))
    check(status == 403, f"altered signature: {status} {body!r}")

    short = s3.generate_presigned_url("get_object", Params=target, ExpiresIn=1)
    time.sleep(3)
    status, body = fetch(short)
    check(status == 403 and b"Request has expired" in body, f"expired URL: {status} {body!r}")
    s3.delete_object(**target)


def presigned_both_ways():
    """`presigned` with the bucket in the path, then in the hostname (the server's base domain is localhost)."""
    endpoint = os.environ["S3_ENDPOINT"]
    port = urllib.parse.urlsplit(endpoint).port
    for style, url, start in (("path", endpoint, f"{endpoint}/{BUCKET}/"),
                              ("virtual", f"http://localhost:{port}", f"http://{BUCKET}.localhost:{port}/")):
        config = Config(signature_version="s3v4", s3={"addressing_style": style})
        presigned(boto3.client("s3", endpoint_url=url, region_name="us-east-1", config=config), start)


def cors(s3):
    """CORS rules for BUCKET, and what a browser on an allowed origin, or another, then gets through presigned URLs."""
    origin, other = "https://app.example", "https://evil.example"
    target = {"Bucket": BUCKET, "Key": "cors"}

    def rules_missing():
        try:
            s3.get_bucket_cors(Bucket=BUCKET)
        except ClientError as e:
            code = e.response["Error"]["Code"]
            check(code == "NoSuchCORSConfiguration", f"GetBucketCors without rules: {code}")
        else:
            check(False, "GetBucketCors without rules: not refused")

    def allowed(headers, what):
        check(headers["Access-Control-Allow-Origin"] == origin, f"{what}: headers {headers.items()}")
        check(headers["Access-Control-Expose-Headers"] == "ETag", f"{what}: headers {headers.items()}")

    rules_missing()
    rules = [{"AllowedMethods": ["GET", "PUT"], "AllowedOrigins": [origin], "AllowedHeaders": ["*"],
              "ExposeHeaders": ["ETag"], "MaxAgeSeconds": 60}]
    s3.put_bucket_cors(Bucket=BUCKET, CORSConfiguration={"CORSRules": rules})
    got = s3.get_bucket_cors(Bucket=BUCKET)["CORSRules"]
    check(got == rules, f"CORS rules {got}")

    signer = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"], region_name="us-east-1",
                          config=Config(signature_version="s3v4"))
    put = signer.generate_presigned_url("put_object", Params={**target, "ContentType": "text/plain"}, ExpiresIn=60)
    get = signer.generate_presigned_url("get_object", Params=target, ExpiresIn=60)

    def preflight(asking):
        return answer(put, "OPTIONS", headers={"Origin": asking, "Access-Control-Request-Method": "PUT",
                                               "Access-Control-Request-Headers": "content-type"})

    status, headers, body = preflight(origin)
    check(status == 200, f"preflight: {status} {body!r}")
    allowed(headers, "preflight")
    check(headers["Access-Control-Allow-Headers"] == "content-type", f"preflight: headers {headers.items()}")
    check("PUT" in headers["Access-Control-Allow-Methods"], f"preflight: headers {headers.items()}")
    check(headers["Access-Control-Max-Age"] == "60", f"preflight: headers {headers.items()}")

    status, headers, body = answer(put, "PUT", b"from a browser", {"Origin": origin, "Content-Type": "text/plain"})
    check(status == 200, f"cross-origin PUT: {status} {body!r}")
    allowed(headers, "cross-origin PUT")
    status, headers, body = answer(get, headers={"Origin": origin})
    check((status, body) == (200, b"from a browser"), f"cross-origin GET: {status} {body!r}")
    allowed(headers, "cross-origin GET")
    status, headers, body = answer(altered(get), headers={"Origin": origin})
    check(status == 403 and b"SignatureDoesNotMatch" in body, f"altered signature: {status} {body!r}")
    allowed(headers, "altered signature")

    status, headers, body = preflight(other)
    check(status == 403 and b"AccessForbidden" in body, f"preflight of another origin: {status} {body!r}")
    status, headers, body = answer(get, headers={"Origin": other})
    check(status == 200, f"GET of another origin: {status} {body!r}")
    check(headers["Access-Control-Allow-Origin"] is None, f"GET of another origin: headers {headers.items()}")

    s3.delete_bucket_cors(Bucket=BUCKET)
    rules_missing()
    status, headers, body = preflight(origin)
    check(status == 403 and b"AccessForbidden" in body, f"preflight without rules: {status} {body!r}")
    s3.delete_object(**target)


def public_reads(s3):
    """BUCKET's objects opened to everyone by a policy, read without a key, and closed again by the block."""
    target = {"Bucket": BUCKET, "Key": "public"}
    url = f"{os.environ['S3_ENDPOINT']}/{BUCKET}/public"
    policy = json.dumps({"Version": "2012-10-17", "Statement": [{
        "Effect": "Allow", "Principal": "*", "Action": "s3:GetObject", "Resource": f"arn:aws:s3:::{BUCKET}/*"}]})

    def denied(what, *request):
        status, body = fetch(*request)
        check(status == 403 and b"<Code>AccessDenied</Code>" in body, f"{what}: {status} {body!r}")

    s3.put_object(**target, Body=b"for everyone")
    denied("unsigned GET without a policy", url)
    try:
        s3.put_bucket_policy(Bucket=BUCKET, Policy=policy)
    except ClientError as e:
        code = e.response["Error"]["Code"]
        check(code == "AccessDenied", f"public policy while blocked: {code}")
    else:
        check(False, "public policy while blocked: not refused")

    s3.delete_public_access_block(Bucket=BUCKET)
    s3.put_bucket_policy(Bucket=BUCKET, Policy=policy)
    got = s3.get_bucket_policy(Bucket=BUCKET)["Policy"]
    check(got == policy, f"policy {got}")
    check(s3.get_bucket_policy_status(Bucket=BUCKET)["PolicyStatus"]["IsPublic"], "the policy is not public")
    status, body = fetch(url)
    check((status, body) == (200, b"for everyone"), f"unsigned GET: {status} {body!r}")
    # The policy lets nobody list, so a missing key is not told.
    denied("unsigned GET of a missing key", url + "-missing")
    denied("unsigned PUT", url, "PUT", b"from anyone")

    everything = {name: True for name in ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy",
                                          "RestrictPublicBuckets")}
    s3.put_public_access_block(Bucket=BUCKET, PublicAccessBlockConfiguration=everything)
    denied("unsigned GET once blocked again", url)
    s3.delete_bucket_policy(Bucket=BUCKET)
    s3.delete_object(**target)


def public_acls(s3):
    """An object of a new bucket made public by its ACL, read without a key, and closed again by the block."""
    url = f"{os.environ['S3_ENDPOINT']}/{ACLS}/"
    public = {"Bucket": ACLS, "Key": "public", "ACL": "public-read", "Body": b"for everyone"}

    s3.create_bucket(Bucket=ACLS)
    code = error_of(s3.put_object, **public)
    check(code == "AccessControlListNotSupported", f"public-read in a new bucket: {code}")
    s3.put_bucket_ownership_controls(Bucket=ACLS, OwnershipControls={"Rules": [{"ObjectOwnership": "ObjectWriter"}]})
    code = error_of(s3.put_object, **public)
    check(code == "AccessDenied", f"public-read while blocked: {code}")
    s3.delete_public_access_block(Bucket=ACLS)

    s3.put_object(**public)
    s3.put_object(Bucket=ACLS, Key="private", Body=b"for the owner")
    status, body = fetch(url + "public")
    check((status, body) == (200, b"for everyone"), f"unsigned GET of a public object: {status} {body!r}")
    status, body = fetch(url + "private")
    check(status == 403 and b"<Code>AccessDenied</Code>" in body, f"unsigned GET of a private one: {status} {body!r}")

    s3.put_public_access_block(Bucket=ACLS, PublicAccessBlockConfiguration={"IgnorePublicAcls": True})
    status, body = fetch(url + "public")
    check(status == 403, f"unsigned GET while public ACLs are ignored: {status} {body!r}")

    s3.delete_objects(Bucket=ACLS, Delete={"Objects": [{"Key": k} for k in ("public", "private")]})
    s3.delete_bucket(Bucket=ACLS)


def tagging(s3):
    """Tags put with an object, counted, replaced and removed; the parts and size of the multipart object `large`."""
    target = {"Bucket": BUCKET, "Key": "tagged"}

    def tags():
        return {t["Key"]: t["Value"] for t in s3.get_object_tagging(**target)["TagSet"]}

    s3.put_object(**target, Body=b"tagged", Tagging="a=1&b=2")
    got = s3.get_object(**target)
    got["Body"].close()
    check(got.get("TagCount") == 2, f"TagCount {got.get('TagCount')}")
    check(tags() == {"a": "1", "b": "2"}, f"tags {tags()}")
    s3.put_object_tagging(**target, Tagging={"TagSet": [{"Key": "c", "Value": "3"}]})
    check(tags() == {"c": "3"}, f"replaced tags {tags()}")
    s3.delete_object_tagging(**target)
    check(tags() == {}, f"tags after the delete {tags()}")
    s3.delete_object(**target)

    attributes = s3.get_object_attributes(Bucket=BUCKET, Key="large", ObjectAttributes=["ObjectParts", "ObjectSize"])
    check(attributes.get("ObjectSize") == 20 * MIB, f"attributes {attributes}")
    check(attributes.get("ObjectParts", {}).get("TotalPartsCount") == 3, f"attributes {attributes}")


def lifecycle(s3):
    """A rule for BUCKET: kept, shown in the expiration that PUT and HEAD answer, and deleted."""
    target = {"Bucket": BUCKET, "Key": "expiring/k"}
    rules = [{"ID": "a week", "Filter": {"Prefix": "expiring/"}, "Status": "Enabled", "Expiration": {"Days": 7},
              "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}]

    def rules_missing():
        code = error_of(s3.get_bucket_lifecycle_configuration, Bucket=BUCKET)
        check(code == "NoSuchLifecycleConfiguration", f"GetBucketLifecycleConfiguration without rules: {code}")

    rules_missing()
    s3.put_bucket_lifecycle_configuration(Bucket=BUCKET, LifecycleConfiguration={"Rules": rules})
    got = s3.get_bucket_lifecycle_configuration(Bucket=BUCKET)["Rules"]
    check(got == rules, f"lifecycle rules {got}")

    put = s3.put_object(**target, Body=b"for a week")
    head = s3.head_object(**target)
    expiration = put.get("Expiration", "")
    check(expiration.startswith('expiry-date="') and expiration.endswith('GMT", rule-id="a%20week"'),
          f"Expiration of the PUT: {expiration!r}")
    check(head.get("Expiration") == expiration, f"Expiration of HEAD: {head.get('Expiration')!r}")

    s3.delete_bucket_lifecycle(Bucket=BUCKET)
    rules_missing()
    head = s3.head_object(**target)
    check("Expiration" not in head, f"Expiration without rules: {head.get('Expiration')!r}")
    s3.delete_object(**target)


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
        tagging(s3)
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

    presigned_both_ways()
    cors(s3)
    lifecycle(s3)
    public_reads(s3)
    public_acls(s3)

    everything = keys + ["small"]
    deleted = s3.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": k} for k in everything]})
    check(not deleted.get("Errors"), f"delete errors {deleted.get('Errors')}")
    s3.delete_bucket(Bucket=BUCKET)
    print("PASS boto3")


if __name__ == "__main__":
    main()
