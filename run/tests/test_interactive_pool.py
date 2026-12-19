"""Exercise the Linux launcher and real Dask against the local LSF model."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import signal
import stat
import subprocess
import sys
import time

import pytest

from hedloom_exec.transport import TransportError
from hedloom_run.site import Site, SiteError


def test_site_configures_interactive_worker_launch(tmp_path):
    profile = tmp_path / "site.toml"
    profile.write_text('''[study]
records_dir = "attempts"
[placement.pool]
kind = "lsf-pooled"
max_jobs = 2
worker_launch = "interactive"
''')
    site = Site.from_file(profile)
    assert site.placements["pool"]["worker_launch"] == "interactive"
    batch = site.overridden({"placement": {"pool": {"worker_launch": "batch"}}})
    assert batch.placements["pool"]["worker_launch"] == "batch"
    assert site.capacity == batch.capacity
    assert "worker_launch" not in site.transports["pool"].settings
    local = site.served_in_process()
    assert local.placements["pool"]["kind"] == "in-process"
    assert "worker_launch" not in local.placements["pool"]
    assert local.capacity == site.capacity
    with pytest.raises(SiteError, match="pooled worker launch"):
        site.overridden({"placement": {"pool": {"worker_launch": "detached"}}})
    with pytest.raises(SiteError, match="applies only to lsf-pooled"):
        Site(records_dir=tmp_path, placements={"local": {"worker_launch": "interactive"}})


@pytest.fixture
def farm(tmp_path, monkeypatch):
    if sys.platform != "linux":
        pytest.skip("interactive LSF needs Linux")
    pytest.importorskip("distributed")
    pytest.importorskip("dask_jobqueue")
    commands = Path(__file__).resolve().parents[2] / "exec" / "tests" / "fakefarm"
    monkeypatch.setenv("PATH", str(commands) + os.pathsep + os.environ["PATH"])
    state = tmp_path / "farm"
    monkeypatch.setenv("FAKE_LSF_STATE", str(state))
    return state


def pool_site(tmp_path, **options):
    return Site(records_dir=tmp_path / "attempts", pool_credentials_dir=tmp_path / "private",
                placements={"pool": {"kind": "lsf-pooled", "worker_launch": "interactive",
                                     "max_jobs": 1, **options}})


def eventually(check, timeout=15):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(.025)
    pytest.fail(f"condition did not settle within {timeout}s: {check}")


def job_in(farm, state):
    for path in farm.glob("*.json"):
        job = json.loads(path.read_text())
        if job["state"] == state and (state != "RUN" or "job_pid" in job):
            return job


def queue_empty():
    return subprocess.run(["bjobs", "-noheader", "-o", "job_name stat"],
                          capture_output=True, check=False).stdout == b""


def alive(pid):
    try:
        return Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0] != "Z"
    except FileNotFoundError:
        return False


def test_sync_pool_launcher_outlives_creator_thread_and_closes_during_pend(tmp_path, farm, monkeypatch):
    from hedloom_run.pooled import open_pools

    monkeypatch.setenv("FAKE_LSF_PEND_SECONDS", "120")
    with ThreadPoolExecutor(max_workers=1) as creator:
        pools = creator.submit(open_pools, pool_site(tmp_path, authentication="none")).result(15)
    try:
        job = eventually(lambda: job_in(farm, "PEND"))
        assert job["kind"] == "interactive"
        assert alive(job["owner_pid"])
        assert not queue_empty()
        assert pools["pool"].scheduler_address.startswith("tcp://")
        script = Path(job["command"][0])
        assert stat.S_IMODE(script.stat().st_mode) == 0o700
    finally:
        pools["pool"].close(timeout=10)
    assert not alive(job["owner_pid"])
    assert queue_empty()
    assert not list((tmp_path / "private").iterdir())


def test_registered_tls_worker_reuses_allocation_and_honors_shape(tmp_path, farm, monkeypatch):
    import dask
    from distributed import Client
    from hedloom_run.pooled import open_pools

    monkeypatch.setenv("FAKE_LSF_POOL_NOISE", "1000000")
    marker = tmp_path / "prologue"
    with dask.config.set({"jobqueue.lsf.lsf-units": "mb",
                          "jobqueue.lsf.job-script-prologue": [f"touch {marker}"]}):
        cluster = open_pools(pool_site(tmp_path, queue="normal", project="example project",
                                      cores=2, memory_mb=1024, walltime="0:30"))["pool"]
    try:
        assert cluster.scheduler_address.startswith("tls://")
        with Client(cluster, set_as_default=False) as client:
            client.wait_for_workers(1, timeout=15)
            assert client.submit(abs, -2).result(timeout=5) == 2
            assert client.submit(abs, -3).result(timeout=5) == 3
        assert marker.exists()
        job = job_in(farm, "RUN")
        assert job["options"] == {
            "-J": job["name"], "-q": "normal", "-P": "example project", "-n": "2",
            "-R": "span[hosts=1]", "-M": "1024", "-W": "0:30",
        }
        assert len(list(farm.glob("*.json"))) == 1
    finally:
        cluster.close(timeout=10)
    assert queue_empty()
    eventually(lambda: not alive(job["job_pid"]))
    assert not list((tmp_path / "private").iterdir())


def test_local_exec_failure_unwinds_other_pools(tmp_path, farm, monkeypatch):
    from hedloom_run import _interactive_lsf
    from hedloom_run.pooled import open_pools_async

    helper = tmp_path / "owner.py"
    original = _interactive_lsf._HELPER.read_text()
    helper.write_text(original.replace("os.execv(", '''if "broken" in sys.argv:
            raise OSError("test exec failure")
        os.execv('''))
    monkeypatch.setattr(_interactive_lsf, "_HELPER", helper)
    monkeypatch.setenv("FAKE_LSF_PEND_SECONDS", "120")
    site = pool_site(tmp_path, authentication="none")
    site = Site(records_dir=site.records_dir, pool_credentials_dir=site.pool_credentials_dir,
                placements={**site.placements, "second": {**site.placements["pool"], "queue": "broken"}})
    with pytest.raises(TransportError, match="test exec failure"):
        asyncio.run(open_pools_async(site))
    assert queue_empty()
    assert not list((tmp_path / "private").iterdir())


def test_unsupported_binding_refuses_before_submission(tmp_path, farm, monkeypatch):
    from hedloom_run import _interactive_lsf
    from hedloom_run.pooled import open_pools

    with monkeypatch.context() as patch:
        patch.setattr(_interactive_lsf.sys, "platform", "darwin")
        with pytest.raises(TransportError, match="require Linux parent-death binding"):
            open_pools(pool_site(tmp_path))
    assert not farm.exists()


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGKILL])
@pytest.mark.parametrize("phase", ["PEND", "RUN"])
def test_owner_death_revokes_interactive_request(tmp_path, farm, monkeypatch, sig, phase):
    monkeypatch.setenv("FAKE_LSF_PEND_SECONDS", "120" if phase == "PEND" else "0")
    program = '''
import sys, time
from distributed import Client
from hedloom import Site
from hedloom_run.pooled import open_pools, run_command
base, phase = sys.argv[1:]
site = Site(records_dir=base + '/attempts', pool_credentials_dir=base + '/private',
            placements={'pool': {'kind': 'lsf-pooled', 'worker_launch': 'interactive',
                                 'authentication': 'none', 'max_jobs': 1}})
cluster = open_pools(site)['pool']
if phase == 'RUN':
    client = Client(cluster, set_as_default=False)
    client.wait_for_workers(1, timeout=15)
    client.submit(run_command, ['/bin/sh', '-c', 'echo "$$" > "$1"; exec sleep 120',
                                'sh', base + '/payload.pid']).result()
else:
    time.sleep(120)
'''
    with subprocess.Popen([sys.executable, "-c", program, str(tmp_path), phase]) as owner:
        try:
            job = eventually(lambda: job_in(farm, phase))
            assert not queue_empty()
            assert alive(job["owner_pid"])
            if phase == "RUN":
                pid_file = tmp_path / "payload.pid"
                payload = eventually(lambda: pid_file.read_text().strip() if pid_file.exists() else None)
                payload = int(payload)
                assert alive(payload)
                stat_fields = Path(f"/proc/{payload}/stat").read_text().rsplit(")", 1)[1].split()
                worker_pid = int(stat_fields[1])
                assert alive(worker_pid)
            owner.send_signal(sig)
            assert owner.wait(timeout=10) == -sig
            eventually(lambda: not alive(job["owner_pid"]) and queue_empty())
            if phase == "RUN":
                eventually(lambda: not any(alive(pid) for pid in (job["job_pid"], worker_pid, payload)))
        finally:
            if owner.poll() is None:
                owner.kill()


def test_rejected_interactive_request_never_falls_back(tmp_path, farm, monkeypatch):
    from distributed import Client
    from hedloom_run.pooled import _interactive_pool_failure, open_pools

    monkeypatch.setenv("FAKE_LSF_POOL_REJECT", "1")
    cluster = open_pools(pool_site(tmp_path, authentication="none"))["pool"]
    try:
        with Client(cluster, set_as_default=False) as client:
            failure = eventually(lambda: client.run_on_scheduler(_interactive_pool_failure))
            assert "exited with status 255 before registration" in failure
        assert not farm.exists()
    finally:
        cluster.close(timeout=10)


def test_cancelled_async_close_reaps_all_pending_launchers(tmp_path, farm, monkeypatch):
    from hedloom_run.pooled import close_pools_async, open_pools_async

    monkeypatch.setenv("FAKE_LSF_PEND_SECONDS", "120")
    site = pool_site(tmp_path)
    site = Site(records_dir=site.records_dir, pool_credentials_dir=site.pool_credentials_dir,
                placements={**site.placements, "second": site.placements["pool"]})

    def pending_jobs():
        jobs = [json.loads(path.read_text()) for path in farm.glob("*.json")]
        return jobs if len(jobs) == 2 and all(job["state"] == "PEND" for job in jobs) else None

    async def close():
        pools = await open_pools_async(site)
        jobs = await asyncio.to_thread(eventually, pending_jobs)
        closing = asyncio.create_task(close_pools_async(pools))
        await asyncio.sleep(0)
        closing.cancel()
        with pytest.raises(asyncio.CancelledError):
            await closing
        assert not any(alive(job["owner_pid"]) for job in jobs)
        assert not list((tmp_path / "private").iterdir())
        await close_pools_async(pools)

    asyncio.run(close())
    assert queue_empty()
