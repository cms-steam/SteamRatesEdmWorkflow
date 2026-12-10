"""Partial results: the output of one counting job, stored as one ROOT file.

File layout (written with uproot, zstd-compressed):

    metadata   TObjString with a JSON document (see below)
    patterns   TTree, one entry per distinct combination of fired bits
                 fired  : list of bit indices (int16, or int32 for > 32767 bits)
                 count  : int64    number of events
                 sumw   : float64  sum of event weights
                 sumw2  : float64  sum of squared weights
    lumis      TTree, one entry per (run, lumi section) seen
                 run, luminosityBlock : uint32
                 n_events : int64   selected events in this lumi section
                 in_file  : bool    lumi section listed in the input files' LuminosityBlocks tree
    counters   TTree, one entry per bit (same order as ``bits``): old-style counters filled in the
               event loop (see steamrates.counting.counters)
                 count, pure_count : int64;  sumw, sumw2, pure_sumw, pure_sumw2 : float64

``patterns`` is missing if the job ran with ``--no-table`` (metadata ``has_table: false``), and
``counters`` is missing in partials written before the counters existed.

The JSON metadata holds everything needed to interpret and merge the file:
``schema``, ``steamrates_version``, ``created``, ``host``, ``command``, ``sample`` (label of the
sample; lumi sections are counted per sample), ``format``, ``bits`` (names of the bit indices used in
``fired``), ``menu`` (HLT menu of the first input file), ``lumi_mask``, ``weight_branch``,
``inputs`` (per input file: path, events read/selected, menu name), ``totals``, ``mc_sums``
(``genEventSumw`` etc. from the Runs trees), ``duplicate_events``, ``has_table``, ``counters`` (their
definition and the OR totals) and ``job`` (ID and key of the work-dir job that wrote the file).

Partial results of a measurement are added up with :func:`merge_partials`. The ``inspect`` command
(:func:`main_inspect`) prints or exports the raw counts of one or more partials.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import re
import sys

import awkward as ak
import numpy as np
import uproot

from steamrates.counting.counters import FIELDS as COUNTER_FIELDS
from steamrates.counting.combinations import CombinationTable
from steamrates.counting.readers.menu import strip_version

SCHEMA = "steamrates.partial/1"


def read_metadata(path):
    """Only the metadata of a partial (cheap: the trees are not read)."""
    with uproot.open(path) as f:
        meta = json.loads(str(f["metadata"]))
    if meta.get("schema") != SCHEMA:
        raise ValueError(f"{path}: unknown schema {meta.get('schema')!r}")
    return meta


class PartialResult:
    def __init__(self, metadata, table, lumis, counters=None):
        self.metadata = metadata
        self.table = table              # CombinationTable, or None (count --no-table)
        self.lumis = lumis              # dict of numpy arrays: run, luminosityBlock, n_events, in_file
        self.counters = counters        # dict of numpy arrays (steamrates.counting.counters.FIELDS), or None

    @property
    def bit_names(self):
        return self.table.bit_names if self.table is not None else self.metadata["bits"]

    # ---- writing -------------------------------------------------------------------------------

    def write(self, path):
        """Write to ``path`` atomically (via a temporary file next to it, then rename)."""
        bits = list(self.bit_names)
        meta = dict(self.metadata, bits=bits, has_table=self.table is not None, schema=SCHEMA)
        tmp = f"{path}.tmp-{os.getpid()}"
        with uproot.recreate(tmp, compression=uproot.ZSTD(5)) as f:
            f["metadata"] = json.dumps(meta)
            if self.table is not None:
                offsets, indices = self.table.to_csr()
                idx_type = np.int16 if self.table.n_bits <= np.iinfo(np.int16).max else np.int32
                fired = ak.unflatten(indices.astype(idx_type), np.diff(offsets))
                f.mktree("patterns", {"fired": f"var * {np.dtype(idx_type).name}",
                                      "count": np.int64, "sumw": np.float64, "sumw2": np.float64})
                if self.table.n_rows:
                    f["patterns"].extend({"fired": fired, "count": self.table.count, "sumw": self.table.sumw,
                                          "sumw2": self.table.sumw2})
            f.mktree("lumis", {"run": np.uint32, "luminosityBlock": np.uint32, "n_events": np.int64,
                               "in_file": np.bool_})
            if len(self.lumis["run"]):
                f["lumis"].extend({k: self.lumis[k] for k in ("run", "luminosityBlock", "n_events", "in_file")})
            if self.counters is not None:
                f.mktree("counters", {k: self.counters[k].dtype for k in COUNTER_FIELDS})
                if len(bits):
                    f["counters"].extend({k: self.counters[k] for k in COUNTER_FIELDS})
        os.replace(tmp, path)

    # ---- reading -------------------------------------------------------------------------------

    @classmethod
    def read(cls, path, table=True):
        """Read a partial; ``table=False`` skips the combination table (metadata, lumis, counters)."""
        with uproot.open(path) as f:
            meta = json.loads(str(f["metadata"]))
            if meta.get("schema") != SCHEMA:
                raise ValueError(f"{path}: unknown schema {meta.get('schema')!r}")
            pattern_table = None
            if table and "patterns" in f:
                t = f["patterns"]
                if t.num_entries:
                    fired = t["fired"].array(library="ak")
                    offsets = np.asarray(fired.layout.offsets.data, dtype=np.int64)
                    indices = np.asarray(fired.layout.content.data, dtype=np.int64)
                    offsets = offsets - offsets[0]
                    cols = t.arrays(["count", "sumw", "sumw2"], library="np")
                    pattern_table = CombinationTable.from_csr(meta["bits"], offsets, indices, cols["count"],
                                                          cols["sumw"], cols["sumw2"])
                else:
                    pattern_table = CombinationTable.empty(meta["bits"])
            lumis = f["lumis"].arrays(["run", "luminosityBlock", "n_events", "in_file"], library="np")
            counters = f["counters"].arrays(list(COUNTER_FIELDS), library="np") if "counters" in f else None
        return cls(meta, pattern_table, dict(lumis), counters)


def merge_partials(partials, rename=None):
    """Add up several partial results.

    Returns ``(table, lumi_sets, info)``:
      * ``table``: the summed :class:`CombinationTable` (union of all bits; ``rename``, e.g.
        :func:`steamrates.counting.readers.menu.strip_version`, is applied to the bit names first),
      * ``lumi_sets``: ``{sample: {"with_events": set of (run, lumi), "in_file": set of (run, lumi)}}``
        - every lumi section counted once per sample, however many files/jobs it was spread over,
      * ``info``: summed totals and the list of inputs (to spot a file that was counted twice).
    """
    tables, lumi_sets, inputs = [], {}, []
    totals = {"n_events_read": 0, "n_events_selected": 0}
    mc_sums = {}
    for p in partials:
        if p.table is None:
            raise ValueError("a partial result has no combination table (count --no-table); "
                             "only counter-based results are possible")
        t = p.table.rename(rename) if rename else p.table
        tables.append(t)
        sample = p.metadata.get("sample", "default")
        s = lumi_sets.setdefault(sample, {"with_events": set(), "in_file": set()})
        run, lumi = p.lumis["run"].tolist(), p.lumis["luminosityBlock"].tolist()
        s["with_events"].update((r, l) for r, l, n in zip(run, lumi, p.lumis["n_events"].tolist()) if n > 0)
        s["in_file"].update((r, l) for r, l, x in zip(run, lumi, p.lumis["in_file"].tolist()) if x)
        for k in totals:
            totals[k] += p.metadata["totals"][k]
        for k, v in p.metadata.get("mc_sums", {}).items():
            mc_sums[k] = mc_sums.get(k, 0.0) + v
        inputs.extend(i["path"] for i in p.metadata["inputs"])
    seen, dup = set(), set()
    for i in inputs:
        (dup if i in seen else seen).add(i)
    info = dict(totals, mc_sums=mc_sums, n_inputs=len(inputs), duplicate_inputs=sorted(dup))
    return CombinationTable.merge(tables), lumi_sets, info


# ---- the 'inspect' command ----

INSPECT_DOC = """Inspect and add up partial results (no normalization yet; this prints raw counts).

Examples::

    python3 -m steamrates inspect partial_*.root                       # totals + top 25 bits
    python3 -m steamrates inspect partial_*.root --match '^HLT_Iso' --top 0
    python3 -m steamrates inspect partial_*.root --csv counts.csv --pure-reference '^HLT_'

``--pure-reference REGEX`` adds the "pure" (exclusive) count per bit: events where the bit fired and
no other bit matching REGEX fired. ``--strip-versions`` merges e.g. ``HLT_IsoMu24_v33`` and
``HLT_IsoMu24_v34`` from different menus into ``HLT_IsoMu24``.
"""


def inspect_parser():
    p = argparse.ArgumentParser(prog="python3 -m steamrates inspect", description=INSPECT_DOC.split("\n\n")[0],
                                formatter_class=argparse.RawDescriptionHelpFormatter, epilog=INSPECT_DOC)
    p.add_argument("partials", nargs="+", help="partial-result ROOT files")
    p.add_argument("--top", type=int, default=25, help="print the N bits with the most events (0: all)")
    p.add_argument("--match", help="only print bits matching this regex")
    p.add_argument("--pure-reference", help="regex of the bits that define pure counts, e.g. '^HLT_'")
    p.add_argument("--strip-versions", action="store_true", help="merge bits that differ only by _vN")
    p.add_argument("--weighted", action="store_true", help="print sums of weights instead of counts")
    p.add_argument("--csv", help="write all bit counts to this CSV file")
    return p


def main_inspect(argv=None):
    """The 'inspect' command."""
    args = inspect_parser().parse_args(argv)
    partials = [PartialResult.read(p) for p in args.partials]
    table, lumi_sets, info = merge_partials(partials, rename=strip_version if args.strip_versions else None)
    what = "sumw" if args.weighted else "count"

    print(f"partials: {len(partials)}   input files: {info['n_inputs']}"
          + (f"   DUPLICATE INPUTS: {len(info['duplicate_inputs'])}" if info["duplicate_inputs"] else ""))
    print(f"events read: {info['n_events_read']}   selected: {info['n_events_selected']}   "
          f"sum of weights: {table.sumw.sum():.6g}   distinct combinations: {table.n_rows}   bits: {table.n_bits}")
    for k, v in info["mc_sums"].items():
        print(f"{k}: {v:.6g}")
    for sample, s in sorted(lumi_sets.items()):
        print(f"sample {sample!r}: {len(s['with_events'])} lumi sections with selected events, "
              f"{len(s['in_file'])} listed in the input files' LuminosityBlocks trees "
              f"(both after the lumi-JSON selection, if any)")

    totals = table.bit_totals(what)
    pure = None
    if args.pure_reference:
        rx = re.compile(args.pure_reference)
        pure = table.exclusive_totals(np.array([bool(rx.search(n)) for n in table.bit_names]), what)
    order = np.argsort(-totals, kind="stable")
    rx_match = re.compile(args.match) if args.match else None
    shown = [i for i in order if rx_match is None or rx_match.search(table.bit_names[i])]
    if args.top:
        shown = shown[:args.top]
    width = max([len(table.bit_names[i]) for i in shown] + [10])
    print(f"\n{'bit':{width}s} {what:>12s}" + (f" {'pure':>12s}" if pure is not None else ""))
    for i in shown:
        line = f"{table.bit_names[i]:{width}s} {totals[i]:12.6g}"
        print(line + (f" {pure[i]:12.6g}" if pure is not None else ""))

    if args.csv:
        with open(args.csv, "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["bit", what] + (["pure"] if pure is not None else []))
            for i in order:
                w.writerow([table.bit_names[i], totals[i]] + ([pure[i]] if pure is not None else []))
    return 0


if __name__ == "__main__":
    sys.exit(main_inspect())
