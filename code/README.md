# steamrates: the code

This page is for people who change the code. To run measurements, start with the
[README](../README.md) and [docs/WORKFLOW.md](../docs/WORKFLOW.md).

```text
code/
  steamrates/     the Python package
  tests/          unit tests (pytest; synthetic files, no EOS, grid or CMSSW jobs needed)
  validation/     comparisons with the legacy workflow and with FWLite (need real files)
```

## Running the code

Everything runs inside `cmsenv` (CMSSW provides uproot, awkward, numpy, scipy, matplotlib and
PyYAML; PyROOT/FWLite are not used, except in `validation/check_edm_reader_fwlite.py`). Nothing has
to be built.

- `./steamrates <command>` (repository root) puts `code/` on the Python path and calls
  `steamrates.__main__`. The command table is `COMMANDS` in `__main__.py`: command name →
  module (and function; default `main(argv)`).
- Without the launcher: `PYTHONPATH=code python3 -m steamrates <command>`, or
  `python3 -m steamrates.<subpackage>.<module>` for modules with their own `main`.
- Jobs do not use the checkout: `prepare` copies the package into the work dir (`WORKDIR/code/`,
  `code.tar.gz`), and the jobs run `python3 -m steamrates.jobs.jobrun` from that copy. Editing the
  code while jobs run is safe; to test a change in jobs, prepare a new work dir.

## Package layout

One folder per step of the workflow; each folder's `__init__.py` lists its modules.

| Module | Content |
|---|---|
| `__init__.py` | package overview; `PACKAGE_DIR`, `REPO_DIR`, `__version__` |
| `__main__.py` | the `steamrates` command: dispatches to the modules below |
| `run.py` | command `run`: prepare + submit + (production, prepare again) + merge |
| `plots.py` | command `plots`: tables and figures of the merged results, HTML gallery; reusable `Results`, `Overlap`, `fig_*` |
| **`setup/`** | **from a config to a work dir** |
| `setup/config.py` | measurement config: spec of every key with defaults and checks, resolution against the catalog, `DEFAULT_EXCLUDE` |
| `setup/catalog.py` | sample catalog: RAW inputs and ntuples (schema in the docstring); command `catalog` |
| `setup/schema.py` | YAML validation helpers (unknown keys, types, `TODO` placeholders), `ConfigError` |
| `setup/inputs.py` | input specs (globs, list files, LFNs), duplicate removal, per-file checks, `open_root` (local or xrootd) |
| `setup/lumimask.py` | vectorized lumi-JSON selection |
| `setup/workdir.py` | work-dir layout, job splitting, code snapshot, git state |
| `setup/prepare.py` | command `prepare`: config → work dir with job files |
| **`production/`** | **RAW → EDM ntuples (`input.produce`)** |
| `production/filelist.py` | command `filelist`: RAW file lists with lumi sections from DAS (standard library only; also `scripts/make_filelist.py`) |
| `production/hltconfig.py` | runs in a subprocess: user's `hlt.py` → `run_cfg.py` with the STEAM settings, `menu_info.json` |
| `production/produce.py` | production stage `prod/`: jobs, complete lumi sections, catalog entry; command `testjob` |
| **`counting/`** | **ntuples → one partial result per job** |
| `counting/count.py` | command `count`: input files → partial result (event loop) |
| `counting/combinations.py` | `CombinationTable`: the combination table (build, add, remap menus, CSR blocks, per-bit totals, pure counts; worked example in the docstring) |
| `counting/counters.py` | old-style per-bit counters (cross-check of the table; replace it with `--no-table`) |
| `counting/partial.py` | partial-result file format (read/write), `merge_partials`; command `inspect` |
| `counting/readers/edm.py` | `edm::TriggerResults` + event IDs decoded from raw bytes (byte layouts documented in the module) |
| `counting/readers/nano.py` | NanoAOD flat `HLT_*`/`L1_*`/... bool branches, process selection by branch title, `genWeight`, LuminosityBlocks/Runs trees |
| `counting/readers/menu.py` | HLT menu from the file's `ParameterSets` tree: path names, datasets, streams, prescales, modules |
| `counting/readers/rootbytes.py` | helpers to decode ROOT-serialized bytes |
| `counting/readers/base.py` | reader interface (`EventChunk`, `FileInfo`) |
| **`jobs/`** | **running the jobs** |
| `jobs/submit.py` | command `submit`: local executor, HTCondor submission, waiting for condor jobs |
| `jobs/condor.py` | HTCondor executor: job wrappers (counting, production), submit files, eossubmit environment, queue states, held jobs |
| `jobs/status.py` | command `status`: done / running / queued / held / failed / invalid / missing, for both stages |
| `jobs/jobrun.py` | runs one job of a work dir: counting, or `cmsRun` for production (dispatch on the job's `kind`); writes the attempt record |
| **`merging/`** | **partial results → rates** |
| `merging/merge.py` | command `merge`: checks, two passes over the partials |
| `merging/maps.py` | bit kinds, datasets/streams, categories from stream names, split datasets, pure-rate reference groups |
| `merging/rates.py` | streaming accumulator: per-path/dataset/stream sums, pure and shared sums, totals, overlaps (scipy.sparse) |
| `merging/normalize.py` | data / MC cross-section / MC bunch-crossing normalization, constants (f_rev, LS length) |
| `merging/results.py` | output files (JSON, CSV; formats in the docstring) and the printed summary |

## Conventions

- **Imports are absolute** (`from steamrates.counting.partial import read_metadata`), so a module
  can be moved without breaking relative paths, and `python3 -m steamrates.x.y` works.
- **Each command module has `main(argv)`** with argparse, and its usage, steps and file formats in
  the module docstring (shown by `--help`). A new command: write `main`, add it to
  `__main__.COMMANDS` and to the command list in the package docstring.
- **Outputs only go where they are asked for** (`-o`, the work dir), written to a temporary file
  and renamed, so measurements can run in parallel and a crash leaves no half-written file.
- **Schema ids** are written into every file (`steamrates.job/1`, `steamrates.partial/1`,
  `steamrates.workdir/1`, `steamrates.filelist/1`, `steamrates.results/1`,
  `steamrates.overlaps/1`); jobs and partial results are checked when read. Bump the number when a change breaks old
  readers. (The partial tree is still called `patterns`, the old name of the combination table.)
- **A new config key:** add it to the spec in `setup/config.py` (type, default, check), to
  `configs/reference.yaml`, and to a test. If it changes what a job counts, it must enter the job
  key (`job_key` in `setup/prepare.py`), so that `prepare --force` reruns the affected jobs; merge settings must
  not.
- **numpy in CMSSW has no optimized BLAS:** avoid dense matrix products; use `scipy.sparse` (see
  `merging/rates.py`).

## Tests

```bash
python3 -m pytest code/tests -p no:cacheprovider       # repository root, in cmsenv: 89 tests, ~1 min
python3 -m pytest code/tests/test_merge.py -k mc       # a subset
```

`code/tests/conftest.py` puts `code/` on the Python path. The tests make their own small EDM-like
and NanoAOD files; `test_produce.py` uses a fake `cmsRun` and a stub for the HLT config step, so
no grid proxy, DAS or CMSSW job is needed. `-p no:cacheprovider` avoids a `.pytest_cache` in the
checkout.

## Validation scripts

| Script | Compares |
|---|---|
| `validation/check_edm_reader_fwlite.py FILES` | the raw-byte EDM reader against FWLite, event by event (path names, accept bits, run/lumi/event). Run it when a new CMSSW release or production might change the `TriggerResults`/`EventAuxiliary` layout. |
| `validation/compare_legacy_counts.py` | total and pure counts per path against a legacy `nomaps` output (`output.path.misc.csv`) |
| `validation/compare_legacy_maps.py` | dataset and stream counts against legacy `somemaps`/`allmaps` outputs, using only the legacy jobs that have all their outputs |

Usage is in each script's docstring (run them from the repository root).

## Partial-result file

The output of one counting job (`counting/partial.py`), written by uproot with zstd compression:

- **`metadata`**: a TObjString with a JSON document: the bit names, the sample label, the menu
  (name, datasets, streams, prescale table), the lumi mask, the inputs with event counts per file,
  totals and MC sums (`genEventSumw`, ...), the counter definitions, the job ID and key, and the
  command line, host, version and runtime.
- **`patterns`**: a TTree with one entry per distinct combination of fired bits: `fired` (the
  indices of the fired bits), `count`, `sumw`, `sumw2`. Missing with `--no-table`.
- **`lumis`**: a TTree with one entry per (run, lumi section): `n_events` (selected events) and
  `in_file` (listed in the input's LuminosityBlocks tree). Lumi sections are counted per sample at
  merge time, each (run, lumi) once, however many jobs it was spread over.
- **`counters`**: a TTree with one entry per bit: count, pure count and their weighted sums, filled
  in the event loop.

`./steamrates inspect partial_*.root` prints or exports the raw counts.

## `count` details

`./steamrates count --help` lists all options. Notes:
- `--process`: the process of the HLT results. Needed when a file has HLT results of several
  processes: EDM files with several TriggerResults (e.g. `MYHLT`), or re-HLT NanoAOD with `HLT`
  and `HLT2` bits. `--l1-process`: the same for L1 bits in NanoAOD.
- NanoAOD files hold the trigger bits of **every process** that ran paths, and the branch title
  names the process (`Trigger/flag bit (process: HLT2)`). When two processes have a path of the same
  name, one of the branches gets a `_p<process>` suffix. The reader takes the HLT-path bits of one
  process and the L1 bits of one process (in Run-3 PromptReco: `HLT` and `RECO`) and removes the
  suffix. If there is a choice and no option is given, it stops with a list of the processes. The
  chosen processes are stored in the partial's metadata (`bit_processes`).
- `--bits-include` / `--bits-exclude`: NanoAOD branch selection; by default `Flag_*` and the
  always-true cmsDriver step paths such as `L1simulation_step` are excluded.
- `--chunk-size` (default 50 000 events) bounds the memory; 200 000 needed ~2× the memory for the
  same CPU time.
- Duplicate input files are refused, also under two names (`/eos/cms/store/...` and
  `root://.../store/...`). A repeated (run, lumi, event) is an error unless
  `--allow-duplicate-events` is given.

## Validation history

- **EDM reader vs FWLite (2026-11-09):** path names, accept bits, last-module indices and
  run/lumi/event agree event by event on GRunV51/V59/V62 and two HI menus (1001 and 394 paths).
- **Counting vs legacy (2026-11-09/11):** run 402360 GRunV59, all 1136 files: 5,721,135 events and
  the total and pure counts of all 999 paths identical to the legacy `nomaps` output. Run 403663
  baseline: identical counts on the 2307 files the legacy `nomaps` jobs had processed. Speed: 20
  files take 14 s instead of 1079 s with the legacy script (one legacy call per file).
- **NanoAOD and MC (2026-11-09/10):** run 403663 HLTPhysics NanoAOD and the Phase-2 TTbar re-HLT
  ntuples (`--process HLT2` and `HLT`) match direct numpy calculations; VBF H→μμ NANOAODSIM: the
  summed weights equal `genEventSumw`.
- **Merge (2026-11-12):** 402360 rates = legacy rates × 23.31/23.311 (LS length) within the legacy
  rounding; 403663 datasets and streams identical to the legacy `somemaps` output wherever the
  legacy maps match the V63 menu; 403663 PromptNano datasets and streams identical to an independent
  numpy calculation; online (OMS) comparison of run 403663: most HLT paths and L1 seeds within the
  statistical errors, outliers understood (PS column, random/calibration seeds).
- **HTCondor (2026-11-13):** the 403663 baseline (28 jobs), Phase-2 TTbar (9 jobs) and VBF→2ℓ MC
  (6M events, 32 jobs), from EOS work dirs (eossubmit): merged results identical to the local runs.
- **Ntuple production (2026-12-10):** 20 production jobs on RAW files of run 403663 (72,779 events):
  every status word (decision and last-module index) of every path identical to the legacy
  production; counting our ntuples and the legacy ones gives identical partial results.
- **Restructure (2026-12-10):** after moving the package to `code/` with subpackages, three
  measurements (402360 EDM, 403663 PromptNano, Phase-2 TTbar) give identical result files and
  partials; production prepare + testjob and an HTCondor run were checked again.
