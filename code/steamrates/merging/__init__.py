"""Merging: the partial results of a work dir -> normalized rates (JSON for the website, CSV for Excel).

    merge.py      the 'merge' command: reads the partials, checks them, drives the steps below
    normalize.py  from counted events (sums of weights) to rates in Hz: data, MC cross section, MC bunch crossings
    maps.py       what each bit is: datasets, streams, categories, pure-rate references (from the menu)
    rates.py      rates from combination tables: per-path, dataset and stream sums, pure rates, totals, overlaps
    results.py    the output files in WORKDIR/results/ and the printed summary
"""
