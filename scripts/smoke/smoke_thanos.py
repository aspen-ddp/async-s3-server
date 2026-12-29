"""Samples and blocks for thanos.sh.

  samples START               prints a day of samples, a minute apart, as OpenMetrics text, and writes its first time,
                              midnight UTC four days ago, to the file START
  blocks LABEL                the blocks in the bucket whose label `smoke` is LABEL, oldest first: ULID and level
  note PROMETHEUS NOTED       writes to the file NOTED a time within the sidecar's first block, and a sample then
  expect QUERY samples|noted|none START NOTED   the querier gives those of `samples`, that of `note`, or none of
                              `samples`
"""
import json
import os
import re
import sys
import time
import urllib.parse
import urllib.request

import boto3

BUCKET = "smoke-thanos"
SERIES = {"a": 1, "b": 2}  # the value at minute i is i times this
MINUTES = 24 * 60
NOTED = 'process_start_time_seconds{job="self"}'  # differs from run to run


def read(path):
    with open(path) as f:
        return json.load(f)


def write(path, value):
    with open(path, "w") as f:
        json.dump(value, f)


def samples(start_file):
    start = (int(time.time()) // 86_400 - 4) * 86_400
    write(start_file, start)
    print("# TYPE smoke_value gauge")
    for series, factor in SERIES.items():
        for i in range(MINUTES):
            print(f'smoke_value{{series="{series}"}} {i * factor} {start + i * 60}')
    print("# EOF")


def metas(label):
    s3 = boto3.client("s3", endpoint_url=os.environ["S3_ENDPOINT"])
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET)
    keys = [found["Key"] for page in pages for found in page.get("Contents", [])]
    found = [json.load(s3.get_object(Bucket=BUCKET, Key=key)["Body"]) for key in keys
             if re.fullmatch("[0-9A-Z]{26}/meta.json", key)]
    return sorted((m for m in found if m["thanos"]["labels"].get("smoke") == label), key=lambda m: m["minTime"])


def blocks(label):
    for meta in metas(label):
        print(f"{meta['ulid']} level={meta['compaction']['level']}")


def query(url, expression, at):
    """The labels `series` and values of the answer."""
    arguments = urllib.parse.urlencode({"query": expression, "time": at})
    with urllib.request.urlopen(f"{url}/api/v1/query?{arguments}", timeout=60) as response:
        answer = json.load(response)
    if answer.get("warnings"):
        sys.exit(f"FAIL thanos: {expression} at {at}: {answer['warnings']}")
    return sorted((r["metric"].get("series"), r["value"][1]) for r in answer["data"]["result"])


def note(prometheus, noted_file):
    first = metas("new")[0]
    at = (first["minTime"] + first["maxTime"]) / 2000
    found = query(prometheus, NOTED, at)
    if len(found) != 1:
        sys.exit(f"FAIL thanos: Prometheus has {found} at {at}, expected one sample")
    write(noted_file, [at, found[0][1]])


def expect(url, which, start_file, noted_file):
    deadline = time.monotonic() + 30  # until the querier has found the store gateway
    while True:
        with urllib.request.urlopen(f"{url}/api/v1/stores", timeout=10) as response:
            stores = json.load(response)["data"]
        if any(s["lastError"] is None for kind in stores.values() for s in kind):
            break
        if time.monotonic() > deadline:
            sys.exit(f"FAIL thanos: the querier has no store after 30 s: {stores}")
        time.sleep(0.2)
    if which == "noted":
        at, value = read(noted_file)
        wanted = [(NOTED, at, [(None, value)])]
    else:
        wanted = [("smoke_value", read(start_file) + i * 60,
                   [(s, str(i * factor)) for s, factor in SERIES.items()] if which == "samples" else [])
                  for i in (0, 1, 479, 720, MINUTES - 1)]
    for expression, at, expected in wanted:
        found = query(url, expression, at)
        if found != expected:
            sys.exit(f"FAIL thanos: {expression} at {at}: {found}, expected {expected}")


{"samples": samples, "blocks": blocks, "note": note, "expect": expect}[sys.argv[1]](*sys.argv[2:])
