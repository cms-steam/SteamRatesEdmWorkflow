"""Counting: ntuple files -> one partial result per job (combination table + lumi sections + metadata).

    count.py          the 'count' command: what a counting job runs
    combinations.py   combination tables: each distinct combination of fired bits, stored once
    counters.py       old-style per-bit counters, filled in the event loop (cross-check of the tables)
    partial.py        the partial-result file (ROOT), adding partials up, and the 'inspect' command
    readers/          ntuple readers (EDM TriggerResults, NanoAOD), the HLT menu stored in the files
                      (menu.py), and decoding of raw ROOT bytes (rootbytes.py)
"""
