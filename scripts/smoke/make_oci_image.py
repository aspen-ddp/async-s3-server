"""Writes an OCI image layout with the tag `smoke` into the directory given: two gzip layers, one of a small text file
and one of 40 MiB of random bytes. Nothing is downloaded."""
import gzip
import hashlib
import io
import json
import os
import sys
import tarfile

MIB = 1024 * 1024
MANIFEST = "application/vnd.oci.image.manifest.v1+json"
CONFIG = "application/vnd.oci.image.config.v1+json"
LAYER = "application/vnd.oci.image.layer.v1.tar+gzip"


def tar(name, data):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as archive:
        info = tarfile.TarInfo(name)
        info.size = len(data)
        archive.addfile(info, io.BytesIO(data))
    return out.getvalue()


def digest(data):
    return "sha256:" + hashlib.sha256(data).hexdigest()


def main():
    root = sys.argv[1]
    blobs = os.path.join(root, "blobs", "sha256")
    os.makedirs(blobs)

    def blob(media_type, data):
        with open(os.path.join(blobs, hashlib.sha256(data).hexdigest()), "wb") as f:
            f.write(data)
        return {"mediaType": media_type, "digest": digest(data), "size": len(data)}

    def write(name, value):
        with open(os.path.join(root, name), "w") as f:
            json.dump(value, f)

    tars = [tar("hello.txt", b"hello from the registry smoke test\n"), tar("random.bin", os.urandom(40 * MIB))]
    layers = [blob(LAYER, gzip.compress(t, compresslevel=1)) for t in tars]
    config = blob(CONFIG, json.dumps({"architecture": "amd64", "os": "linux",
                                      "rootfs": {"type": "layers", "diff_ids": [digest(t) for t in tars]}}).encode())
    manifest = blob(MANIFEST, json.dumps({"schemaVersion": 2, "mediaType": MANIFEST, "config": config,
                                          "layers": layers}).encode())
    manifest["annotations"] = {"org.opencontainers.image.ref.name": "smoke"}
    write("oci-layout", {"imageLayoutVersion": "1.0.0"})
    write("index.json", {"schemaVersion": 2, "manifests": [manifest]})


if __name__ == "__main__":
    main()
