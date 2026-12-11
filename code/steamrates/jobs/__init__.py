"""Running the jobs of a work dir, locally or on HTCondor, and keeping track of them.

    submit.py     the 'submit' command; the local executor
    condor.py     the HTCondor executor (lxplus, also from EOS with eossubmit)
    status.py     job states (done, failed, missing, ...) and the 'status' command
    jobrun.py     what one job runs: a counting job, or a production job (cmsRun)
"""
