"""Ntuple production (``input.produce``): RAW -> re-run HLT menu -> EDM files with the TriggerResults.

    filelist.py   RAW files of datasets with their lumi sections, from DAS (the 'filelist' command;
                  standard library only, also usable on its own: scripts/make_filelist.py)
    hltconfig.py  the jobs' cmsRun config, built from the user's hlt.py (runs in its own process)
    produce.py    the production stage of a work dir (WORKDIR/prod/), and the 'testjob' command

The production jobs themselves run in steamrates.jobs.jobrun.
"""
