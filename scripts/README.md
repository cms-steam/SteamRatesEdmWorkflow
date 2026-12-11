# scripts/: standalone tools

Small tools that are useful on their own, outside a steamrates measurement.

| script | what it does |
|---|---|
| `make_filelist.py` | File list of CMS datasets with the lumi sections of every file, from DAS (one query per dataset and run; no duplicates). Optionally only files with lumi sections in a golden JSON. Writes JSON, and with `--txt` a plain list of LFNs. Needs only Python 3, `dasgoclient` and a grid proxy (no cmsenv). Same as `./steamrates filelist`. |
| `serial_hltDiff.py` | `serial_hltDiff.py -o OLD_DIR -n NEW_DIR`: runs `hltDiff` on each `hlt_*.root` that exists in both production directories (made from the same RAW files, e.g. with two menus) and adds the per-path results up into `merged_hltDiff.csv` (in the current directory). Needs cmsenv. |
