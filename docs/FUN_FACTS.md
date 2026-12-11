# Fun facts

Non-obvious things we learned while rewriting the STEAM rate workflow (November–December 2026),
collected so they are not forgotten. Most examples come from runs 402360 and 403663 (2026) and the
GRun menus V59/V63 of `/dev/CMSSW_16_0_0`. Menus change: check before relying on a number.

Contents: [Prescales and samples](#prescales-and-samples) ·
[Datasets and streams](#datasets-and-streams) · [Pure rates](#pure-rates) ·
[Comparing with the online rates](#comparing-with-the-online-rates) ·
[What the ntuples contain](#what-the-ntuples-contain) · [Normalization](#normalization) ·
[Ntuple production and L1](#ntuple-production-and-l1) ·
[Why the legacy workflow lost outputs](#why-the-legacy-workflow-lost-outputs) ·
[lxplus, EOS and HTCondor](#lxplus-eos-and-htcondor) · [Speed](#speed)

## Prescales and samples

- **HLTPhysics has a hidden prescale.** `HLT_Physics` = an `HLTL1NumberFilter` with period 107 (on
  the TCDS event number) + an `HLTPrescaler` with prescale 50, so its effective prescale is 5350. The
  107 is "hidden": the `HLTL1NumberFilter` is not an `HLTPrescaler`, so it is not in the prescale
  table; you only see it in the path's modules. It applies to HLTPhysics only.
- **EphemeralHLTPhysics** = `HLT_EphemeralPhysics` (prescale 220) split round robin over 8 datasets
  (`Dataset_EphemeralHLTPhysicsN`, prescale 8 each). The legacy `hlt_ps = 1760 = 220 × 8` is the
  prescale of *one* dataset; it was compensated by counting the lumi sections once per dataset
  (8 × N_LS). The sample catalog now stores the sample prescale of all datasets together (220) and
  counts each lumi section once.
- So for the same lumi sections, HLTPhysics has ~3× fewer events than EphemeralHLTPhysics 0–7.
- **`HLT_Physics` fires in every event of an HLTPhysics PromptReco NanoAOD**: the bit is the online
  decision of the path that selected the sample. In a re-HLT it fires according to the menu's
  prescale, and in MC (no prescales) in every L1-accepted event. That is why `HLT_Physics` and
  `HLT_EphemeralPhysics` are excluded from totals and pure rates by default.
- **MC menus have no prescales** (no `PrescaleService`). About ten paths then fire in every event
  (`HLT_ZeroBias`, `HLT_Random`, `HLT_L1AlwaysTrue`, `HLT_HcalNZS`, `DST_PFScouting_ZeroBias`, ...):
  totals come out at 100 % and pure rates of standard paths at ~0. Prescales must be applied at
  merge time (planned).
- **The HLT prescale column is fixed by `hltGetConfiguration --prescale X`**: it sets
  `PrescaleService.forceDefault = True`. Without it, `HLTPrescaler` takes the column from the L1
  record in every lumi section, as online.
- **Re-HLT and online can use different columns.** The usual re-HLT column
  `2p0E34+ZeroBias+HLTPhysics` differs from the online `2p0E34` for a few paths (e.g.
  `HLT_EphemeralZeroBias` on instead of off, `HLT_L1TopoTight*` off instead of on); their datasets
  and streams differ accordingly.
- **Use one thread for productions.** `HLTPrescaler` counts events per stream; with one stream the
  results do not depend on the event scheduling, so a production can be reproduced exactly.

## Datasets and streams

- **Split datasets are round robin.** EGamma0–5, JetMET0–1, ... are filled through their
  `Dataset_` paths with prescale N and different offsets, so the copies are **disjoint** and the
  combined dataset is the sum. The legacy CSV showed every copy with the combined count, which was
  misleading.
- In MC menus (no prescales) every copy's `Dataset_` path accepts all events, so the split rates of
  MC can only be estimated (OR of the paths / number of copies).
- **Some datasets have "smart" prescales**: HLTMonitor, ExpressPhysics and EventDisplay have
  `Dataset_` prescale 1 but prescale single paths inside their trigger conditions
  (`TriggerResultsFilter`). The OR of their paths therefore overestimates what they write (several
  times for the Express stream). Only the `Dataset_` bit gives the right number; NanoAOD does not
  store it. This explains an old mismatch with the online rates.
- **OnlineMonitor has a dataset prescale** (30): its written rate is lower than the OR of its paths.
- **`Dataset_` paths are not members of their own datasets.**
- The stream name gives the category: `Physics*` standard, `Parking*` parking, `Scouting*` scouting,
  all others calibration/monitoring. The menu has ~140 paths in no dataset at all
  (`HLTriggerFirstPath`, `Status_*`, but also `HLT_` paths).

## Pure rates

- **The legacy pure rate depended on the mode.** `nomaps`: the path fired and no other `HLT_` path
  fired, counting *all* `HLT_` paths as "other", also those in no dataset. `somemaps`: the pure count
  went to every fired `HLT_` path when exactly one "physics" path fired, so parking and other paths
  got pure counts they should not have.
- **`triggerstoexclude.py` only patched that pure count.** Listed paths got pure count 0, nothing
  else: they stayed in the dataset and stream counts, the totals, and in everyone else's pure count.
  Its list zeroed the most visible bogus values. With category-based references (standard + parking
  w.r.t. standard + parking, scouting w.r.t. scouting) it is not needed.
- **Paths in no dataset can kill pure rates.** Example: `HLT_Mu0_L1DoubleMu` (in no dataset) fires
  in every event where `HLT_DoubleMu4_3_LowMass` is the only standard/parking path, so the legacy
  `nomaps` pure rate of `HLT_DoubleMu4_3_LowMass` was ~0. Likewise the NoVtx muon paths (in no
  dataset) lowered the pure rate of `HLT_IsoMu24`.
- **A low pure rate is often a subset.** `HLT_IsoMu24` has a large rate but a small pure rate:
  `HLT_IsoMu24_eta2p1`, `HLT_IsoMu27` and the IsoMu24 + tau paths only select events that
  `HLT_IsoMu24` also selects. The partner figures of `plots --path` show this directly.

## Comparing with the online rates

- **Random and calibration triggers are missing in HLTPhysics samples**: paths seeded by them
  (`HLT_Random`, Ecal/Hcal calibration, PPS random, `AlCa_LumiPixelsCounts_Random`, ...) read 0.
- **Online `Status_OnGPU` is slightly above the L1A physics rate** (~0.5 %), because it also counts
  calibration and random L1As. In a re-HLT on CPU, `Status_OnCPU` fires in every event and
  `Status_OnGPU` in none (`merge` checks that one of them fired in every event).
- **Online dataset rates are the rates of the `Dataset_` paths** (after dataset prescales), not the
  OR of the dataset's paths.
- `AlCa_EcalPhiSym_extra` comes out twice as high as online in re-HLT (known, unexplained; not
  checkable with NanoAOD, which has no `AlCa_` bits).
- Online L1 rates in OMS are after prescales and dead time; compare them with post-prescale L1 bits.

## What the ntuples contain

- **EDM ntuples can be read without FWLite.** uproot cannot deserialize `edm::TriggerResults`, but
  its raw bytes have a simple fixed layout (a header with the number of paths, then one 16-bit status
  word per path: accept = `s & 3 == 1`, last module run = `s >> 2`). Decoding them with numpy is ~16×
  faster than an FWLite loop. The path names come from the `ParameterSets` tree.
- **The last-module index** in every `HLTPathStatus` tells where a path stopped: with the module
  list of the menu, this gives per-filter rates from the existing EDM ntuples (not implemented yet).
- **Files embed their full HLT menu** (`ParameterSets` tree, also in NanoAOD and NANOAODSIM):
  datasets, streams, prescale table, path modules, L1 seeds. The dataset and stream maps therefore
  come from the input itself; the hand-made ConfDB/`STEAM_maps` step is not needed for them.
- **NanoAOD keeps only some trigger bits**: names starting with `HLT`, `L1`, `Flag` or containing
  `Scouting`. `AlCa_`, `MC_`, `DQM_`, `Status_` and most `Dataset_` paths are dropped, and so are
  the Phase-2 GT algorithm bits (`pSingleTkMuon22`, ...). Versions are stripped (`HLT_IsoMu24`), and
  paths missing from a run's menu are filled with 0 (so "never fired" and "not in the menu" look the
  same).
- **NanoAOD L1 bits are final decisions** (after L1 prescale and mask). Seeds disabled online never
  fire.
- **Re-HLT NanoAOD contains the bits of every process** that ran paths (e.g. the original `HLT` and
  the re-run `HLT2`). A `_p<process>` suffix appears only when names collide; the branch title
  ("process: HLT2") is the only reliable tag.
- In PromptReco NanoAOD every file spans the whole run, and the `LuminosityBlocks` tree can list a
  lumi section without events: lumi sections must be counted as a de-duplicated set.
- Always-true and always-false bits exist: cmsDriver step paths such as `L1simulation_step` (always
  true) and `HLTriggerFinalPath` in Phase-2 menus (`hltBoolFalse`, always false).

## Normalization

- **A lumi section is 2^18 orbits = 23.3110 s** (f_rev = 11245.5 Hz). The legacy 23.31 s makes rates
  4.3 × 10⁻⁵ too high.
- **Lumi sections must be complete.** The data normalization divides by the number of lumi
  sections; a lumi section of which one RAW file (in one dataset) was not processed still counts,
  so the rate comes out too low. Hence `complete_ls.json`.
- **Duplicate files bias the rates** in the legacy workflow: a file listed twice doubles both its
  events and its lumi-section count. The legacy `createFileList.py` listed each file once per lumi
  section it holds.
- MC ntuples that keep only triggered events are normalized to the generated events, from
  `genEventSumw`/`genEventCount` in the `Runs` tree.

## Ntuple production and L1

- **DAS answers `file,lumi` per run**: `dasgoclient -query="file,lumi dataset=D run=R"` returns
  every file of the run with its lumi sections in a few seconds. The legacy file lists made one query
  per lumi section (~1.3 s each, hours for a run with 8 datasets).
- **A tighter L1 prescale column can be emulated**: an `L1TGlobalPrescaler` in mode
  `applyColumnRatios` after the L1 unpacker prescales each seed further by PS(target) / PS(online),
  and all `HLTL1TSeed` and `HLTPrescaler` modules read its output (the legacy `switchL1PS` /
  `columnL1PS`; `input.produce.l1_prescale_column` now). It can only tighten, and seeds disabled
  online stay disabled. With HLTPhysics data only tighter columns are unbiased, because events that
  failed the online L1 are not in the sample.
- **`hltGetConfiguration --l1-emulator`** re-runs the L1 on the RAW data: `uGT` re-runs only the
  global trigger on the unpacked muon and calorimeter objects, `Full` re-emulates the whole L1 chain
  from the trigger primitives; the result is repacked into the raw data. Changing the L1 menu alone
  (`--l1`) should change the seed names known to the HLT but not the decisions, which still come
  from the recorded L1 (not verified).
- **The HLT path result already contains the online L1 seed decision.**
- The legacy `run_steamflow_cfg.py` always defined an `l1tGlobalPrescaler`, but it ran only when
  switched on (it was not in any path otherwise).
- `hltGetConfiguration` writes its full command line into the first line of `hlt.py` and the menu
  version into the third: the production records both.

## Why the legacy workflow lost outputs

In the legacy counting runs of the 403663 baseline, 10–35 % of the jobs did not deliver their
output, and all of them exited with code 0:
- every job created the output directory itself (`mkdir`) and then copied its file into it. With
  hundreds of jobs starting at once, the new directory was not yet visible on many batch nodes,
  so the copy failed; the next line deleted the source file anyway;
- some jobs started without a CMSSW environment (`No module named 'DataFormats'`), so the counting
  never ran;
- the merge could run before the last jobs had finished (an empty `condor_q` without
  `module load lxbatch/eossubmit` looks at another schedd pool).

The rates stayed roughly right (a lost job removes its events and its lumi sections), but with
larger statistical errors. `steamrates` jobs bring their outputs back by condor file transfer, and
a failed job leaves a visible empty result.

## lxplus, EOS and HTCondor

- **Work dirs on EOS need the eossubmit schedds** (`module load lxbatch/eossubmit`); `steamrates`
  loads it for you.
- **With eossubmit, condor cannot write outside the submission directory** ("public access level
  restriction"): production jobs copy their ntuples to the output directory themselves.
- **A grid proxy on AFS, passed to the job as an argument, works with eossubmit.**
- **EOS fuse can show new files late.** Files that condor wrote to EOS stayed invisible on the
  lxplus node that waited for them for more than 5 minutes (`ls` shows `-?????????`), while
  `xrdfs ... ls` already listed them.
- **git on EOS** can report "object file is empty" right after a commit; a few minutes later the
  object is there and `git fsck` is clean. Wait and check; do not "repair" the repository.
- **numpy in CMSSW has no optimized BLAS**: a dense 2000 × 1351 matrix product takes 15 s. Use
  sparse matrices.

## Speed

- The legacy counting re-read and parsed the lumi JSON for every event and kept a list of trigger
  names that grew with every event. On 20 files: 1079 s legacy vs 14 s `steamrates` (~75× in wall
  time, ~145× in CPU).
- **Data events share few trigger combinations**: a few percent of the events are distinct, so a
  13.5M-event re-HLT sample fits in a combination table of ~300k rows. In MC almost every event is
  its own combination (no prescales, 100–200 fired bits per event).
- Legacy version stripping with `rstrip("0123456789")` mangled names ending in digits:
  `Dataset_AlCaP0` became `Dataset_AlCaP`, and `ScoutingPF0` and `ScoutingPF1` collided.
