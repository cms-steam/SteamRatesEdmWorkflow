"""Ntuple production stage (input.produce) without DAS, ConfDB or CMSSW jobs: the RAW file list is
given as a file, the cmsRun config build is replaced by a stub, and cmsRun by a fake script."""

import json
import os
import stat

import pytest
import yaml

from steamrates.jobs import condor
from steamrates.production import filelist, produce
from steamrates.jobs.submit import run_local
from steamrates.jobs.status import job_states
from steamrates.setup.prepare import prepare
from steamrates.setup.schema import ConfigError

DS_A, DS_B = "/PhysA/Run2026X-v1/RAW", "/PhysB/Run2026X-v1/RAW"


def test_parse_file_lumi_merges_and_ranges():
    text = "/store/a.root [3,1,2]\n/store/b.root [7]\n/store/a.root [5]\n\n"
    assert filelist.parse_file_lumi(text) == {"/store/a.root": {1, 2, 3, 5}, "/store/b.root": {7}}
    with pytest.raises(filelist.DasError):
        filelist.parse_file_lumi("something else\n")
    assert filelist.to_ranges({1: {1, 2, 3, 5, 7, 8}}) == {"1": [[1, 3], [5, 5], [7, 8]]}


def _file_list(path):
    # golden JSON of the test catalog: run 1, LS 1-6. A1: 1-2, A2: 3-4, B1: 1-3, B2: 4 + 9 (9 not selected),
    # B3: only LS 10 (not selected); LS 5-6 are in no file.
    files = [("/store/A1.root", DS_A, [[1, 2]]), ("/store/A2.root", DS_A, [[3, 4]]),
             ("/store/B1.root", DS_B, [[1, 3]]), ("/store/B2.root", DS_B, [[4, 4], [9, 9]]),
             ("/store/B3.root", DS_B, [[10, 10]])]
    doc = {"schema": filelist.SCHEMA, "created": "2026-12-09", "datasets": [DS_A, DS_B], "runs": [1],
           "lumi_json": None, "queries": [],
           "files": [{"lfn": lfn, "dataset": ds, "lumis": {"1": r}} for lfn, ds, r in files]}
    filelist.write(doc, str(path))
    assert filelist.load(str(path))["files"] == doc["files"]        # round trip of the one-file-per-line layout
    return str(path)


@pytest.fixture
def produce_config(catalog_dir, write_config, tmp_path, monkeypatch):
    """A measurement with input.produce, prepared with a stub instead of steamrates.production.hltconfig."""
    hlt = tmp_path / "hlt.py"
    hlt.write_text("# hltGetConfiguration /dev/CMSSW_16_0_0/GRun --data --no-output --process MYHLT --prescale 2p0E34\n"
                   "#\n# /dev/CMSSW_16_0_0/GRun/V63 (CMSSW_16_0_6)\n")

    def fake_build(hlt_config, pwd, settings):
        with open(pwd.p("run_cfg.py"), "w") as f:
            f.write(f"# fake config, threads {settings['threads']}\n")
        info = {"process": "MYHLT", "n_paths": 3, "output_modules": ["dqmOutput"], "l1_emulator": False,
                "table_name": "/dev/CMSSW_16_0_0/GRun/V63", "global_tag": "GT", "prescale_column": "2p0E34",
                "prescale_force_default": True}
        with open(pwd.p("menu_info.json"), "w") as f:
            json.dump(info, f)
        return info

    monkeypatch.setattr(produce, "build_run_config", fake_build)
    config = write_config(f"""
        name: prod
        input:
          produce:
            raw: ProdRaw
            hlt_config: {hlt}
            output: {tmp_path}/ntuples
            file_list: {_file_list(tmp_path / 'files.json')}
        batch: {{proxy: {tmp_path}/x509up, cmssw_base: {tmp_path}}}
    """)
    return config, str(tmp_path / "wd")


def test_prepare_production(produce_config, catalog_dir, capsys):
    config, workdir = produce_config
    wd, changed = prepare(config, workdir, catalog_dir=catalog_dir)
    assert changed and not wd.is_prepared() and wd.prod.is_prepared()
    jobs = wd.prod.jobs()
    # B3 has no selected lumi section; one RAW file per job
    assert [j["files"] for j in jobs] == [["/store/A1.root"], ["/store/A2.root"], ["/store/B1.root"], ["/store/B2.root"]]
    assert jobs[3]["lumis"] == {"1": [[4, 4], [9, 9]]} and jobs[3]["datasets"] == [DS_B]
    assert all(j["kind"] == "produce" and j["output"].endswith(f"ntuples/hlt_{j['id']}.root") for j in jobs)
    resolved = wd.prod.resolved()
    assert resolved["lumis"]["selected"] == 6 and resolved["lumis"]["in_all_datasets"] == 4
    assert resolved["menu"]["process"] == "MYHLT" and resolved["hlt_config"]["menu"] == "/dev/CMSSW_16_0_0/GRun/V63"
    assert "--data" in resolved["hlt_config"]["command"]
    assert os.path.exists(wd.prod.p("hlt.py")) and os.path.exists(wd.prod.code_tar)
    out = capsys.readouterr().out
    assert "0 of 4 jobs done" in out
    # nothing changed: up to date; states: missing
    assert prepare(config, workdir, catalog_dir=catalog_dir)[1] is False
    assert {s for _, s, _ in job_states(wd.prod, queue=None)} == {"missing"}


def _fake_cmsrun(tmp_path, monkeypatch, fail_on=None):
    """A 'cmsRun' that writes hlt.root (and fails for jobs reading ``fail_on``)."""
    bindir = tmp_path / "bin"
    bindir.mkdir()
    script = bindir / "cmsRun"
    script.write_text("#!/bin/bash\n"
                      f'if grep -q "{fail_on or "NEVER"}" "$STEAMRATES_JOB"; then echo boom; exit 65; fi\n'
                      'echo "fake cmsRun $1"; echo ntuple > "$STEAMRATES_OUTPUT"\n')
    script.chmod(script.stat().st_mode | stat.S_IXUSR)
    monkeypatch.setenv("PATH", f"{bindir}{os.pathsep}{os.environ['PATH']}")


def test_production_to_counting(produce_config, catalog_dir, tmp_path, monkeypatch):
    config, workdir = produce_config
    wd, _ = prepare(config, workdir, catalog_dir=catalog_dir)
    _fake_cmsrun(tmp_path, monkeypatch, fail_on="B2.root")
    results = run_local(wd.prod, wd.prod.jobs(), 2)
    assert results == {0: 0, 1: 0, 2: 0, 3: 65}
    states = {job["id"]: state for job, state, _ in job_states(wd.prod, queue=None)}
    assert states == {0: "done", 1: "done", 2: "done", 3: "failed"}
    meas = __import__("steamrates.setup.config", fromlist=["load_measurement"]).load_measurement(config, catalog_dir)
    entry, _ = produce.counting_ntuples(meas, wd)
    assert entry is None                                   # not complete, not allowed
    entry, _ = produce.counting_ntuples(meas, wd, allow_incomplete=True)
    # LS 1-3: in both datasets, all files done. LS 4: B2 failed. LS 5-6: in no file.
    assert json.load(open(wd.prod.p("complete_ls.json"))) == {"1": [[1, 3]]}
    assert entry.format == "edm" and entry.process == "MYHLT" and entry.hlt_menu == "/dev/CMSSW_16_0_0/GRun/V63"
    assert entry.complete is None and entry.lumi_json == wd.prod.p("complete_ls.json")
    listed = [line for line in open(wd.prod.p("ntuples.txt")).read().splitlines() if not line.startswith("#")]
    assert [os.path.basename(x) for x in listed] == ["hlt_0.root", "hlt_1.root", "hlt_2.root"]
    # the counting stage and the catalog entry use the same ID: <measurement>_<menu>
    assert entry.id == "prod_dev_CMSSW_16_0_0_GRun_V63"
    assert yaml.safe_load(open(wd.prod.p("catalog_entry.yaml"))).keys() == {entry.id}


def test_production_submit_file(produce_config, catalog_dir, tmp_path, monkeypatch):
    config, workdir = produce_config
    wd, _ = prepare(config, workdir, catalog_dir=catalog_dir)
    os.makedirs(tmp_path / "src", exist_ok=True)
    monkeypatch.setattr(condor, "needs_eossubmit", lambda wd: False)
    jobs = wd.prod.jobs()
    record = condor.submit_jobs(wd.prod, jobs, wd.prod.resolved()["settings"]["batch"], dry_run=True)
    text = open(wd.prod.p(record["submit_file"])).read()
    assert "run_prod.sh" in text and '+JobFlavour             = "longlunch"' in text
    assert "request_memory          = 3000" in text
    assert "transfer_input_files    = code.tar.gz, run_cfg.py, jobs/$(job_name).json" in text
    assert "transfer_output_files   = attempt.json" in text and "queue job_id, job_name, job_output from" in text
    # proxy path and output file as arguments (the job copies its ntuple itself)
    assert f"$(ClusterId).$(ProcId) {tmp_path} {tmp_path}/x509up $(job_output)" in text
    queue = open(wd.prod.p(text.strip().splitlines()[-1].split(" from ")[1])).read().splitlines()
    assert queue[0] == f"0 job_0000 {tmp_path}/ntuples/hlt_0.root"
    assert os.access(wd.prod.p("condor", "run_prod.sh"), os.X_OK)


def test_production_requires_complete_lumi_sections(produce_config, catalog_dir, tmp_path, monkeypatch):
    config, workdir = produce_config
    wd, _ = prepare(config, workdir, catalog_dir=catalog_dir)
    _fake_cmsrun(tmp_path, monkeypatch, fail_on="/store/")             # every job fails
    run_local(wd.prod, wd.prod.jobs(), 2)
    with pytest.raises(ConfigError, match="no production job is done"):
        prepare(config, workdir, catalog_dir=catalog_dir, allow_incomplete=True)


def test_command_checks():
    from steamrates.setup.catalog import RawEntry
    raw = RawEntry(id="r", type="data", normalization={}, datasets=["/EphemeralHLTPhysics0/X/RAW"])
    assert produce.command_checks("hltGetConfiguration /dev/x --data --no-output", raw) == []
    assert any("L1 emulator" in w for w in produce.command_checks("hltGetConfiguration /dev/x --data --l1-emulator uGT", raw))
    assert any("bit numbers" in w for w in produce.command_checks("hltGetConfiguration /dev/x --data --l1 L1Menu_x", raw))
    with pytest.raises(ConfigError, match="--mc"):
        produce.command_checks("hltGetConfiguration /dev/x --mc", raw)
    zb = RawEntry(id="z", type="data", normalization={}, datasets=["/EphemeralZeroBias0/X/RAW"])
    assert produce.command_checks("hltGetConfiguration /dev/x --data --l1-emulator uGT", zb) == []


def test_local_production_needs_explicit_jobs(produce_config, catalog_dir, monkeypatch):
    from steamrates.jobs import submit as submit_module
    config, workdir = produce_config
    wd, _ = prepare(config, workdir, catalog_dir=catalog_dir)
    monkeypatch.setattr(submit_module, "MAX_LOCAL_PRODUCTION", 2)
    with pytest.raises(SystemExit, match="use --condor"):
        submit_module.submit(wd.prod, local=True)
