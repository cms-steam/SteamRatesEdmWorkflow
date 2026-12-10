"""File lists of CMS datasets with the lumi sections of every file, from DAS.

    ./steamrates filelist -d /EphemeralHLTPhysics0/Run2026D-v1/RAW [-d ...] \\
        (--lumi-json json_403663.txt | --run 403663 [--run ...]) -o files.json [--txt files.txt]

This module only needs the Python standard library and ``dasgoclient`` (in every CMSSW environment,
also /cvmfs/cms.cern.ch/common/dasgoclient), so it also works on its own, without cmsenv:
``scripts/make_filelist.py ...`` (same options). DAS needs a valid grid proxy
(``voms-proxy-init --voms cms``).

**One DAS query per dataset and run** returns every file of the run together with its lumi sections::

    dasgoclient -query="file,lumi dataset=/EphemeralHLTPhysics0/Run2026D-v1/RAW run=403663"
    /store/data/Run2026D/EphemeralHLTPhysics0/RAW/v1/000/403/663/00000/2309637f-....root [573,572,574]
    ...

(run 403663, one dataset: 924 files in ~5 s). The legacy ``Prod/createFileList.py`` asked DAS once
per lumi section (``file ... lumi=N``, ~1.3 s each: 1301 lumi sections x 8 datasets = ~4 h) and
appended the answers, so a file with k selected lumi sections was listed k times.

With a lumi JSON, only files with at least one selected lumi section are kept. The output JSON::

    {"schema": "steamrates.filelist/1", "created": ..., "datasets": [...], "runs": [...],
     "lumi_json": {"path": ..., "sha1": ...},          # or null
     "queries": ["file,lumi dataset=... run=...", ...],
     "files": [{"lfn": "/store/...root", "dataset": "/...", "lumis": {"403663": [[572, 574]]}}, ...]}

(``lumis``: every lumi section of the file, as inclusive ranges per run like in a lumi JSON.)

The file -> lumi-section map is what the ntuple production needs: it shows whether every selected
lumi section is in every dataset (``coverage``), and after the production which lumi sections are
complete (all their files processed). ``--txt`` also writes the plain list of file names (LFNs).
"""

from __future__ import annotations

import argparse
import datetime
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

SCHEMA = "steamrates.filelist/1"
DASGOCLIENT_FALLBACK = "/cvmfs/cms.cern.ch/common/dasgoclient"

# one line of "file,lumi": the LFN and the lumi sections as a list, e.g. "/store/x.root [3,1,2]"
_LINE = re.compile(r"^(/store/\S+\.root)\s+\[([\d,\s]*)\]\s*$")


class DasError(RuntimeError):
    pass


# --------------------------------------------------------------------------------------------------
# Lumi JSON (the "golden JSON" format: {"run": [[first, last], ...]})
# --------------------------------------------------------------------------------------------------

def read_lumi_json(path):
    """``{run: set of lumi sections}`` and the file's sha1."""
    with open(path, "rb") as f:
        raw = f.read()
    ranges = json.loads(raw)
    lumis = {int(run): {ls for a, b in rr for ls in range(int(a), int(b) + 1)} for run, rr in ranges.items()}
    return lumis, hashlib.sha1(raw).hexdigest()


def to_ranges(lumis):
    """``{run: iterable of lumi sections}`` -> golden-JSON layout ``{"run": [[first, last], ...]}``."""
    out = {}
    for run in sorted(lumis):
        ranges = []
        for ls in sorted(lumis[run]):
            if ranges and ls == ranges[-1][1] + 1:
                ranges[-1][1] = ls
            else:
                ranges.append([ls, ls])
        if ranges:
            out[str(run)] = ranges
    return out


# --------------------------------------------------------------------------------------------------
# DAS
# --------------------------------------------------------------------------------------------------

def dasgoclient():
    path = shutil.which("dasgoclient") or (DASGOCLIENT_FALLBACK if os.path.exists(DASGOCLIENT_FALLBACK) else None)
    if not path:
        raise DasError("dasgoclient not found (run cmsenv, or source /cvmfs/cms.cern.ch/cmsset_default.sh)")
    return path


def parse_file_lumi(text):
    """Output of a ``file,lumi`` query -> ``{lfn: set of lumi sections}``. A file listed more than
    once (DAS can split long lumi lists) is merged."""
    out = {}
    for line in text.splitlines():
        line = line.strip()
        if not line:
            continue
        m = _LINE.match(line)
        if not m:
            raise DasError(f"unexpected line in the DAS answer: {line[:200]!r}")
        lumis = {int(x) for x in m.group(2).replace(" ", "").split(",") if x}
        out.setdefault(m.group(1), set()).update(lumis)
    return out


def query_file_lumis(dataset, run, retries=2, timeout=600):
    """``{lfn: set of lumi sections}`` of one dataset and run (one DAS query)."""
    query = f"file,lumi dataset={dataset} run={run}"
    last = ""
    for attempt in range(retries + 1):
        try:
            proc = subprocess.run([dasgoclient(), f"-query={query}"], capture_output=True, text=True, timeout=timeout)
        except subprocess.TimeoutExpired:
            last = f"no answer within {timeout} s"
        else:
            if proc.returncode == 0:
                return query, parse_file_lumi(proc.stdout)
            last = (proc.stderr or proc.stdout).strip()[-500:]
        if attempt < retries:
            time.sleep(5 * (attempt + 1))
    hint = " (is your grid proxy valid? voms-proxy-init --voms cms)" if "proxy" in last.lower() or "x509" in last.lower() else ""
    raise DasError(f"DAS query failed: {query}\n{last}{hint}")


def build(datasets, runs=None, lumi_json=None, parallel=8, log=print):
    """Query DAS for every (dataset, run); keep the files with at least one selected lumi section.

    ``runs``: run numbers (all lumi sections), or ``lumi_json``: a golden-JSON file (its runs and
    lumi sections). Returns the file-list document (see the module docstring)."""
    if not datasets:
        raise DasError("no datasets given")
    selected, json_info = None, None
    if lumi_json:
        selected, sha1 = read_lumi_json(lumi_json)
        json_info = {"path": os.path.abspath(lumi_json), "sha1": sha1}
        runs = sorted(selected) if runs is None else sorted(set(runs) & set(selected))
    if not runs:
        raise DasError("no runs given (use --run or --lumi-json)")
    tasks = [(d, r) for d in datasets for r in runs]
    t0 = time.time()
    with ThreadPoolExecutor(max(1, min(parallel, len(tasks)))) as pool:
        answers = list(pool.map(lambda t: (t, *query_file_lumis(*t)), tasks))
    files, queries = {}, []
    for (dataset, run), query, file_lumis in answers:
        queries.append(query)
        if not file_lumis:
            raise DasError(f"DAS has no files for dataset {dataset} run {run} (typo, or not in DAS?)")
        n_kept = 0
        for lfn, lumis in file_lumis.items():
            keep = lumis if selected is None else lumis & selected.get(run, set())
            if not keep:
                continue
            n_kept += 1
            entry = files.setdefault(lfn, {"lfn": lfn, "dataset": dataset, "lumis": {}})
            if entry["dataset"] != dataset:
                raise DasError(f"{lfn} is in two datasets: {entry['dataset']} and {dataset}")
            entry["lumis"].update(to_ranges({run: lumis}))      # all lumi sections of the file
        log(f"  {dataset} run {run}: {len(file_lumis)} files in DAS, {n_kept} with selected lumi sections")
    log(f"DAS: {len(tasks)} queries in {time.time() - t0:.0f} s")
    return {"schema": SCHEMA,
            "created": datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"),
            "source": "DAS (dasgoclient file,lumi)", "datasets": list(datasets), "runs": [int(r) for r in runs],
            "lumi_json": json_info, "queries": queries,
            "files": sorted(files.values(), key=lambda f: (f["dataset"], f["lfn"]))}


# --------------------------------------------------------------------------------------------------
# Using a file list
# --------------------------------------------------------------------------------------------------

def load(path):
    with open(path) as f:
        doc = json.load(f)
    if doc.get("schema") != SCHEMA:
        raise ValueError(f"{path}: not a steamrates file list (schema {doc.get('schema')!r}, expected {SCHEMA})")
    return doc


def write(doc, path):
    """Write the list (one file per line, so it stays readable and diffs nicely)."""
    head = {k: v for k, v in doc.items() if k != "files"}
    text = json.dumps(head, indent=1)[:-2] + ',\n "files": [\n'
    text += ",\n".join("  " + json.dumps(f) for f in doc["files"]) + "\n ]\n}\n"
    tmp = f"{path}.tmp-{os.getpid()}"
    with open(tmp, "w") as f:
        f.write(text)
    os.replace(tmp, path)


def _lumis(entry):
    """``(run, lumi)`` pairs of one file entry."""
    return {(int(run), ls) for run, ranges in entry["lumis"].items() for a, b in ranges for ls in range(a, b + 1)}


def file_lumis(doc):
    """``{lfn: set of (run, lumi)}``."""
    return {f["lfn"]: _lumis(f) for f in doc["files"]}


def coverage(doc, selected=None):
    """For every lumi section (in ``selected`` = ``{run: set}``, or all): the datasets that have it.

    Returns ``{(run, lumi): set of datasets}``."""
    out = {}
    for f in doc["files"]:
        for run, ls in _lumis(f):
            if selected is None or ls in selected.get(run, ()):
                out.setdefault((run, ls), set()).add(f["dataset"])
    if selected is not None:
        for run, lumis in selected.items():
            for ls in lumis:
                out.setdefault((run, ls), set())
    return out


def summarize(doc, selected=None, n_datasets=None):
    """Lines describing the list: files and lumi sections per dataset, and the selected lumi sections
    that are not in every dataset."""
    n_datasets = n_datasets or len(doc["datasets"])
    cov = coverage(doc, selected)
    lines = [f"{len(doc['files'])} files in {len(doc['datasets'])} dataset(s), runs {doc['runs']}"]
    for d in doc["datasets"]:
        n_files = sum(f["dataset"] == d for f in doc["files"])
        n_ls = sum(d in ds for ds in cov.values())
        lines.append(f"  {d}: {n_files} files, {n_ls} selected lumi sections")
    incomplete = sorted(k for k, ds in cov.items() if len(ds) < n_datasets)
    lines.append(f"{len(cov)} selected lumi sections, {len(cov) - len(incomplete)} in all {n_datasets} datasets"
                 + (f", {len(incomplete)} NOT (e.g. {incomplete[:5]})" if incomplete else ""))
    return lines


def main(argv=None, prog="steamrates filelist"):
    p = argparse.ArgumentParser(prog=prog, description=__doc__.split("\n\n")[0],
                                formatter_class=argparse.RawDescriptionHelpFormatter,
                                epilog=__doc__.split("\n\n", 1)[1])
    p.add_argument("-d", "--dataset", action="append", required=True, help="dataset name (repeat for several)")
    p.add_argument("--run", type=int, action="append", help="run number (repeat); default: the runs of --lumi-json")
    p.add_argument("--lumi-json", help="golden JSON: keep only files with at least one of its lumi sections")
    p.add_argument("-o", "--output", required=True, help="file list to write (JSON)")
    p.add_argument("--txt", help="also write the plain list of file names (one LFN per line)")
    p.add_argument("--force", action="store_true", help="query DAS again even if the output exists")
    p.add_argument("-j", "--parallel", type=int, default=8, help="DAS queries at a time (default: %(default)s)")
    args = p.parse_args(argv)
    if os.path.exists(args.output) and not args.force:
        doc = load(args.output)
        print(f"{args.output} exists (made {doc['created']}); not querying DAS again (use --force)")
    else:
        try:
            doc = build(args.dataset, runs=args.run, lumi_json=args.lumi_json, parallel=args.parallel)
        except DasError as e:
            raise SystemExit(f"error: {e}") from None
        write(doc, args.output)
        print(f"wrote {args.output}")
    selected = read_lumi_json(args.lumi_json)[0] if args.lumi_json else None
    print("\n".join(summarize(doc, selected)))
    if args.txt:
        with open(args.txt, "w") as f:
            f.write("".join(entry["lfn"] + "\n" for entry in doc["files"]))
        print(f"wrote {args.txt}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
