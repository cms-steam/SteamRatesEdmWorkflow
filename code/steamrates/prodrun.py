"""Run one ntuple production job: cmsRun on the job's RAW files -> EDM file with the TriggerResults.

    python3 -m steamrates.prodrun JOB.json --config run_cfg.py -o OUTPUT.root [--max-events N]
        [--attempt ATTEMPT.json --executor condor --batch-id ID]

cmsRun runs in a scratch directory ($TMPDIR, else the system default), with the job's settings
passed through the environment (see ``steamrates.prodcfg``). On success the output is copied to
``OUTPUT`` by the job itself (as the legacy ``Prod/`` jobs did): through a temporary name in the same
directory, so an existing ``OUTPUT`` is never half written, checked by its size, retried, and with
``xrdcp`` as a fallback for EOS paths. (Condor's own output transfer through the eossubmit schedds
can only write below the submission directory: "public access level restriction".) On failure
nothing is written to ``OUTPUT``. The exit code is cmsRun's, or 1 if cmsRun wrote no output or the
copy failed.

``--attempt`` writes the attempt record (exit code, times, CPU and peak memory of cmsRun, number of
events written); batch jobs use it, the local executor writes its own.
"""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

from .jobrun import write_attempt
from .workdir import JOB_SCHEMA, read_json


def output_events(path):
    """Number of events in an EDM file (None if it cannot be read)."""
    try:
        import uproot
        with uproot.open(path) as f:
            return int(f["Events"].num_entries)
    except Exception:  # noqa: BLE001  (only informational)
        return None


_EOS_INSTANCE = [(re.compile(r"^/eos/(user|home-[a-z])/"), "root://eosuser.cern.ch/"),
                 (re.compile(r"^/eos/cms/"), "root://eoscms.cern.ch/")]


def copy_output(src, dest, attempts=3, wait_s=30):
    """Copy ``src`` to ``dest`` (temporary name + rename; size checked). Tries the file system
    (EOS fuse, AFS, local) a few times, then ``xrdcp`` for EOS paths. Raises OSError on failure."""
    size = os.path.getsize(src)
    os.makedirs(os.path.dirname(dest) or ".", exist_ok=True)
    error = None
    for attempt in range(attempts):
        part = f"{dest}.part-{os.getpid()}"
        try:
            shutil.copyfile(src, part)
            os.replace(part, dest)
            if os.path.getsize(dest) == size:
                return
            error = OSError(f"{dest} has {os.path.getsize(dest)} bytes instead of {size}")
        except OSError as e:
            error = e
            try:
                os.remove(part)
            except OSError:
                pass
        print(f"copy to {dest} failed ({error}); attempt {attempt + 1} of {attempts}", flush=True)
        time.sleep(wait_s * (attempt + 1))
    for pattern, server in _EOS_INSTANCE:
        if pattern.match(dest):
            print(f"trying xrdcp to {server}{dest}", flush=True)
            if subprocess.call(["xrdcp", "--force", "--silent", src, server + dest]) == 0:
                return
            break
    raise OSError(f"cannot copy the output to {dest}: {error}")


def run_production(job_json, config, output, max_events=None):
    """Run cmsRun for one job; returns ``(exit code, events written or None)``."""
    job_json, config, output = (os.path.abspath(p) for p in (job_json, config, output))
    env = dict(os.environ, STEAMRATES_JOB=job_json, STEAMRATES_OUTPUT="hlt.root")
    if max_events is not None:
        env["STEAMRATES_MAX_EVENTS"] = str(max_events)
    with tempfile.TemporaryDirectory(prefix="steamrates_prod_", dir=os.environ.get("TMPDIR")) as tmp:
        print(f"cmsRun {config} in {tmp}", flush=True)
        rc = subprocess.call(["cmsRun", config], cwd=tmp, env=env)
        produced = os.path.join(tmp, "hlt.root")
        if rc != 0:
            return rc, None
        if not os.path.exists(produced):
            print("cmsRun ended without error but wrote no hlt.root", flush=True)
            return 1, None
        n = output_events(produced)
        try:
            copy_output(produced, output)
        except OSError as e:
            print(f"error: {e}", flush=True)
            return 1, n
        print(f"output: {output} ({os.path.getsize(output)} bytes)", flush=True)
    return 0, n


def main(argv=None):
    p = argparse.ArgumentParser(prog="python3 -m steamrates.prodrun", description=__doc__.split("\n\n")[0])
    p.add_argument("job", help="job file (prod/jobs/job_<id>.json)")
    p.add_argument("--config", required=True, help="cmsRun config (prod/run_cfg.py)")
    p.add_argument("-o", "--output", required=True, help="output EDM file")
    p.add_argument("--max-events", type=int, help="process only this many events (tests)")
    p.add_argument("--attempt", help="also write the attempt record (JSON) to this file")
    p.add_argument("--executor", default="local")
    p.add_argument("--batch-id")
    args = p.parse_args(argv)

    t0 = time.time()
    job = read_json(args.job)
    if job.get("schema") != JOB_SCHEMA or job.get("kind") != "produce":
        raise SystemExit(f"{args.job}: not a production job file")
    print(f"steamrates production job {job['id']} of {job['measurement']}: {len(job['files'])} RAW file(s)", flush=True)
    print(f"  host {socket.gethostname()}, {datetime.datetime.now().isoformat(timespec='seconds')}, "
          f"CMSSW {os.environ.get('CMSSW_VERSION')}", flush=True)
    for f in job["files"]:
        print(f"  input {f}", flush=True)
    try:
        rc, n_events = run_production(args.job, args.config, args.output, args.max_events)
    except Exception as e:  # noqa: BLE001  (any failure must still leave an attempt record)
        print(f"error: {type(e).__name__}: {e}", flush=True)
        rc, n_events = 1, None
    print(f"steamrates production job {job['id']} finished with exit code {rc} after {time.time() - t0:.0f} s"
          + (f", {n_events} events written" if n_events is not None else ""), flush=True)
    if args.attempt:
        write_attempt(args.attempt, job, rc, t0, args.executor, args.batch_id)
        record = read_json(args.attempt)
        record["n_events_out"] = n_events
        with open(args.attempt, "w") as f:
            json.dump(record, f, indent=1)
    return rc


if __name__ == "__main__":
    sys.exit(main())
