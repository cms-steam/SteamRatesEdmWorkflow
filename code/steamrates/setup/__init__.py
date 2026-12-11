"""Setting up a measurement: measurement config + sample catalog -> work dir with one file per job.

    config.py     the measurement config (YAML): keys, defaults, checks
    catalog.py    the sample catalog (sample_catalog/*.yaml): RAW inputs and the ntuples made from them
    schema.py     small helpers to check YAML documents
    inputs.py     input files: expand globs and lists, drop duplicates, open and check the files
    lumimask.py   lumi-section selection from a CMS "golden" JSON file
    workdir.py    the work-dir layout, the split into jobs, the code snapshot, git state of the code
    prepare.py    the 'prepare' command
"""
