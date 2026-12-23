#!/usr/bin/env python3
"""Install the accepted public runtime wheels. Never cache a node database, venv, or credentials."""
import hashlib
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import zipfile

REPOSITORY = "curveyield3/CurveYield-Chain"
ARTIFACT_ID = 17685244532
ARCHIVE_SHA256 = "c8b1b375290de494629aae13969a53e41e0af8f7f06164a1434ec367608c821b"
LOCK_SHA256 = "d117897d479b45b023b2004dfc721e0867f4ee205ba2c86b3cf2c0c057b0f8c8"
archive = pathlib.Path(os.environ["RUNNER_TEMP"]) / "curveyield-public-runtime-wheelhouse.zip"

def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()

def acquire():
    if archive.is_file() and digest(archive) == ARCHIVE_SHA256:
        print("Verified wheelhouse cache hit", flush=True)
        return
    archive.unlink(missing_ok=True)
    partial = archive.with_suffix(".partial")
    try:
        with partial.open("wb") as f:
            subprocess.run(["gh", "api", f"repos/{REPOSITORY}/actions/artifacts/{ARTIFACT_ID}/zip"],
                           stdout=f, check=True, timeout=35)
        if digest(partial) != ARCHIVE_SHA256:
            raise ValueError("Accepted wheelhouse archive digest mismatch")
        partial.replace(archive)
        print("Verified wheelhouse artifact", flush=True)
    finally:
        partial.unlink(missing_ok=True)

def install():
    acquire()
    with tempfile.TemporaryDirectory(prefix="public-runtime-wheels-") as name:
        root = pathlib.Path(name)
        wheels = root / "wheelhouse"
        wheels.mkdir()
        lock = root / "wheels.lock"
        with zipfile.ZipFile(archive) as z:
            members = z.namelist()
            if len(members) != len(set(members)) or "evidence/wheels.lock" not in members:
                raise ValueError("Unexpected wheelhouse archive members")
            lock.write_bytes(z.read("evidence/wheels.lock"))
            if digest(lock) != LOCK_SHA256:
                raise ValueError("Accepted wheel lock digest mismatch")
            files = [p for p in members if p.startswith("wheelhouse/") and p.endswith(".whl")]
            if not files:
                raise ValueError("Accepted wheelhouse empty")
            for member in files:
                basename = pathlib.PurePosixPath(member).name
                if member != "wheelhouse/" + basename or basename in (".", ".."):
                    raise ValueError("Unexpected wheel archive path")
                (wheels / basename).write_bytes(z.read(member))
        subprocess.run([sys.executable, "-m", "pip", "install", "--quiet",
                        "--no-index", "--find-links", str(wheels), "--require-hashes",
                        "-r", str(lock)], check=True, timeout=45)
        print("Pinned public wheelhouse installed", flush=True)

if __name__ == "__main__":
    install()
