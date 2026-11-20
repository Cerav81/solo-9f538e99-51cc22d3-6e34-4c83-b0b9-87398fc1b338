"""补跑缺片：针对演练端的端到端行为测试。

演练端预置 batch/nightly-etl：Indexed、Failed 终态、8 片、0-2 与 5 已成功，
缺 3、4、6、7 四片。
"""

from __future__ import annotations

import threading

import pytest
from fastapi.testclient import TestClient

from app.kube import KubeClient
from app.main import create_app
from app.models import ShardState
from app.retry import RetryError, RetryManager, retry_job_name

MISSING = [3, 4, 6, 7]
DONE = [0, 1, 2, 5]


@pytest.fixture()
def retry_manager(kube):
    return RetryManager(kube)


def _uid(kube) -> str:
    return kube.get_job("batch", "nightly-etl").metadata.uid


def _rows(view):
    return {row.index: row for row in view.shards}


def _retry_jobs(kube, uid: str):
    """All retry Jobs the console created for this original UID."""
    return [
        job
        for job in kube.list_jobs("batch")
        if (job.metadata.labels or {}).get("drain-console/origin-uid") == uid
    ]


def _make_job_manifest(
    name: str,
    *,
    namespace: str = "batch",
    completion_mode: str | None = "Indexed",
    completions: int | None = 4,
    containers: int = 1,
    failed: bool = True,
    completed: str = "",
) -> dict:
    container = {
        "name": "worker",
        "image": "registry.local/app:1.0",
        "env": [{"name": "JOB_COMPLETION_INDEX", "value": "0"}],
    }
    spec: dict = {
        "template": {
            "metadata": {"labels": {"job-name": name, "controller-uid": "x"}},
            "spec": {
                "restartPolicy": "Never",
                "containers": [dict(container) for _ in range(containers)],
            },
        }
    }
    if completion_mode is not None:
        spec["completionMode"] = completion_mode
    if completions is not None:
        spec["completions"] = completions
        spec["parallelism"] = 1
    status: dict = {}
    if failed:
        status["conditions"] = [
            {
                "type": "Failed",
                "status": "True",
                "reason": "BackoffLimitExceeded",
                "message": "boom",
                "lastProbeTime": "2026-01-01T00:00:00Z",
                "lastTransitionTime": "2026-01-01T00:00:00Z",
            }
        ]
    if completed:
        status["completedIndexes"] = completed
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": namespace},
        "spec": spec,
        "status": status,
    }


def _seed_job(sim, manifest: dict) -> None:
    response = sim.post(
        f"/apis/batch/v1/namespaces/{manifest['metadata']['namespace']}/jobs",
        json=manifest,
    )
    assert response.status_code == 201, response.text


# -- 读取与校验 ---------------------------------------------------------------


def test_inspect_seeded_failed_job(retry_manager, kube):
    view = retry_manager.inspect("batch", "nightly-etl")

    assert view.completions == 8
    assert view.failed_message
    rows = _rows(view)
    for index in DONE:
        assert rows[index].state is ShardState.DONE
    for index in MISSING:
        assert rows[index].state is ShardState.PENDING
        assert rows[index].job_name == retry_job_name("nightly-etl", view.uid, index)
    assert view.counts["done"] == 4
    assert view.counts["pending"] == 4


def test_inspect_unknown_job_raises(retry_manager):
    with pytest.raises(RetryError, match="找不到"):
        retry_manager.inspect("batch", "nope")


def test_rejects_job_not_in_failed_terminal_state(retry_manager, sim):
    _seed_job(sim, _make_job_manifest("still-running", failed=False))
    with pytest.raises(RetryError, match="Failed 终态"):
        retry_manager.inspect("batch", "still-running")


def test_rejects_non_indexed_job(retry_manager, sim):
    _seed_job(sim, _make_job_manifest("plain", completion_mode=None))
    with pytest.raises(RetryError, match="Indexed"):
        retry_manager.inspect("batch", "plain")


def test_rejects_multi_container_job(retry_manager, sim):
    _seed_job(sim, _make_job_manifest("two-containers", containers=2))
    with pytest.raises(RetryError, match="单容器"):
        retry_manager.inspect("batch", "two-containers")


def test_rejects_more_than_64_shards(retry_manager, sim):
    _seed_job(sim, _make_job_manifest("too-wide", completions=65))
    with pytest.raises(RetryError, match="64"):
        retry_manager.inspect("batch", "too-wide")


def test_parse_completed_indexes_ranges():
    from app.retry import parse_completed_indexes

    assert parse_completed_indexes("0,2-4,7") == {0, 2, 3, 4, 7}
    assert parse_completed_indexes("") == set()
    assert parse_completed_indexes(None) == set()


# -- 补建 --------------------------------------------------------------------


def test_run_creates_one_plain_job_per_missing_shard(retry_manager, kube):
    uid = _uid(kube)
    view = retry_manager.run("batch", "nightly-etl")

    rows = _rows(view)
    for index in MISSING:
        assert rows[index].state in (ShardState.CREATED, ShardState.EXISTS)
        assert rows[index].job_name == retry_job_name("nightly-etl", uid, index)
    for index in DONE:
        assert rows[index].state is ShardState.DONE

    created = _retry_jobs(kube, uid)
    assert len(created) == len(MISSING)
    by_index = {
        int(job.metadata.labels["drain-console/origin-index"]): job for job in created
    }
    assert set(by_index) == set(MISSING)
    for index, job in by_index.items():
        # 普通 Job：非 Indexed、单分片、不带原控制器选择器。
        assert job.spec.completion_mode is None
        assert job.spec.completions == 1
        assert job.spec.parallelism == 1
        assert job.spec.selector is None
        # 沿用原 Pod 模板（镜像、重启策略、资源、backoffLimit）。
        assert job.spec.template.spec.containers[0].image == "registry.local/etl:2.3"
        assert job.spec.template.spec.restart_policy == "Never"
        assert job.spec.backoff_limit == 2
        # 原 Job 控制器标签已去除，换成补跑标记。
        labels = job.spec.template.metadata.labels
        for key in (
            "job-name",
            "controller-uid",
            "batch.kubernetes.io/job-name",
            "batch.kubernetes.io/controller-uid",
        ):
            assert key not in labels
        assert labels["drain-console/origin-uid"] == uid
        assert labels["drain-console/origin-index"] == str(index)
        # 容器读到原分片号：字面值，不再是 downward API。
        env = {e.name: e for e in job.spec.template.spec.containers[0].env}
        assert env["JOB_COMPLETION_INDEX"].value == str(index)
        assert env["JOB_COMPLETION_INDEX"].value_from is None


def test_original_job_is_preserved(retry_manager, kube):
    before = kube.get_job("batch", "nightly-etl")
    retry_manager.run("batch", "nightly-etl")
    after = kube.get_job("batch", "nightly-etl")

    assert after.metadata.uid == before.metadata.uid
    assert after.spec.completions == 8
    assert after.status.completed_indexes == "0-2,5"


def test_second_run_creates_nothing_new(retry_manager, kube):
    uid = _uid(kube)
    retry_manager.run("batch", "nightly-etl")
    names_before = sorted(j.metadata.name for j in _retry_jobs(kube, uid))

    view = retry_manager.run("batch", "nightly-etl")

    assert sorted(j.metadata.name for j in _retry_jobs(kube, uid)) == names_before
    rows = _rows(view)
    assert all(rows[i].state is ShardState.EXISTS for i in MISSING)
    assert "所有缺片均已有补跑 Job" in view.message


def test_restart_keeps_one_job_per_shard(kube, simulator_url):
    """值班台重启（新的管理器、空的内存记录）后仍只认同一个补跑 Job。"""
    uid = _uid(kube)
    RetryManager(kube).run("batch", "nightly-etl")

    restarted = RetryManager(KubeClient.from_host(simulator_url))
    view = restarted.inspect("batch", "nightly-etl")
    rows = _rows(view)
    assert all(rows[i].state is ShardState.EXISTS for i in MISSING)

    restarted.run("batch", "nightly-etl")
    assert len(_retry_jobs(kube, uid)) == len(MISSING)


def test_concurrent_runs_converge_on_one_job_per_shard(kube, simulator_url):
    """两个管理器（相当于两个进程）并发补跑，同一片仍只落一个 Job。"""
    uid = _uid(kube)
    managers = [
        RetryManager(KubeClient.from_host(simulator_url)),
        RetryManager(KubeClient.from_host(simulator_url)),
    ]
    errors: list[BaseException] = []

    def drive(manager: RetryManager) -> None:
        try:
            manager.run("batch", "nightly-etl")
        except BaseException as exc:  # pragma: no cover - reported below
            errors.append(exc)

    threads = [threading.Thread(target=drive, args=(m,)) for m in managers]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=30)
    assert not errors

    created = _retry_jobs(kube, uid)
    assert len(created) == len(MISSING)
    assert {j.metadata.name for j in created} == {
        retry_job_name("nightly-etl", uid, i) for i in MISSING
    }


# -- 故障注入 -----------------------------------------------------------------


def test_fail_before_fault_marks_shard_failed_then_recovers(retry_manager, sim, kube):
    sim.post(
        "/api/sim/jobs/batch/nightly-etl/faults",
        json={"fail_before": [3], "drop_response": []},
    )
    view = retry_manager.run("batch", "nightly-etl")

    rows = _rows(view)
    assert rows[3].state is ShardState.FAILED
    assert "创建前失败" in rows[3].message
    for index in (4, 6, 7):
        assert rows[index].state in (ShardState.CREATED, ShardState.EXISTS)
    assert kube.get_job("batch", rows[3].job_name) is None

    # 清除故障后再点补跑：只补建仍缺的那一片。
    sim.post(
        "/api/sim/jobs/batch/nightly-etl/faults",
        json={"fail_before": [], "drop_response": []},
    )
    view = retry_manager.run("batch", "nightly-etl")
    rows = _rows(view)
    assert rows[3].state in (ShardState.CREATED, ShardState.EXISTS)
    assert len(_retry_jobs(kube, _uid(kube))) == len(MISSING)


def test_drop_response_marks_uncertain_then_adopts_on_next_run(
    retry_manager, sim, kube
):
    uid = _uid(kube)
    sim.post(
        "/api/sim/jobs/batch/nightly-etl/faults",
        json={"fail_before": [], "drop_response": [6]},
    )
    view = retry_manager.run("batch", "nightly-etl")

    rows = _rows(view)
    assert rows[6].state is ShardState.UNCERTAIN
    assert "待确认" in rows[6].message
    # 应答丢了，但对象其实已经落库。
    assert kube.get_job("batch", rows[6].job_name) is not None
    for index in (3, 4, 7):
        assert rows[index].state in (ShardState.CREATED, ShardState.EXISTS)

    # 再点补跑：409 + 来源核对后收养，同一片仍只有一个 Job。
    view = retry_manager.run("batch", "nightly-etl")
    rows = _rows(view)
    assert rows[6].state is ShardState.EXISTS
    assert len(_retry_jobs(kube, uid)) == len(MISSING)


def test_foreign_same_name_object_is_flagged_as_conflict(retry_manager, sim, kube):
    uid = _uid(kube)
    squat = retry_job_name("nightly-etl", uid, 4)
    _seed_job(
        sim,
        {
            "apiVersion": "batch/v1",
            "kind": "Job",
            "metadata": {"name": squat, "namespace": "batch", "labels": {"app": "other"}},
            "spec": {
                "template": {
                    "metadata": {},
                    "spec": {
                        "restartPolicy": "Never",
                        "containers": [{"name": "x", "image": "registry.local/x:1"}],
                    },
                }
            },
            "status": {},
        },
    )
    foreign_uid = kube.get_job("batch", squat).metadata.uid

    view = retry_manager.run("batch", "nightly-etl")

    rows = _rows(view)
    assert rows[4].state is ShardState.CONFLICT
    assert "来源不符" in rows[4].message
    assert foreign_uid[:8] in rows[4].message
    # 冲突对象不被覆盖、不被收养；其余片照常补建。
    squat_after = kube.get_job("batch", squat)
    assert squat_after.metadata.uid == foreign_uid
    assert "drain-console/origin-uid" not in (squat_after.metadata.labels or {})
    for index in (3, 6, 7):
        assert rows[index].state in (ShardState.CREATED, ShardState.EXISTS)
    # 冲突在重新读取时依然标出。
    assert _rows(retry_manager.inspect("batch", "nightly-etl"))[4].state is (
        ShardState.CONFLICT
    )


# -- 页面 ---------------------------------------------------------------------


@pytest.fixture()
def client(simulator_url, monkeypatch):
    monkeypatch.setenv("DRAIN_KUBE_MODE", "host")
    monkeypatch.setenv("DRAIN_KUBE_HOST", simulator_url)
    return TestClient(create_app())


def test_index_has_retry_form(client):
    page = client.get("/").text
    assert "补跑缺片" in page
    assert 'action="/retry"' in page


def test_retry_form_redirects_to_job_page(client):
    response = client.post(
        "/retry", data={"namespace": "batch", "name": "nightly-etl"},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert response.headers["location"] == "/retry/batch/nightly-etl"


def test_retry_page_lists_shards_and_run_button(client, kube):
    uid = _uid(kube)
    page = client.get("/retry/batch/nightly-etl").text

    assert "Failed 终态" in page
    assert "待补建" in page
    assert "补跑缺片（4 片）" in page
    assert retry_job_name("nightly-etl", uid, 3) in page

    response = client.post("/retry/batch/nightly-etl/run", follow_redirects=False)
    assert response.status_code == 303

    page = client.get("/retry/batch/nightly-etl").text
    assert "本次新建" in page or "已有补跑 Job" in page
    assert "所有缺片均已有补跑 Job" in page
    for index in MISSING:
        assert retry_job_name("nightly-etl", uid, index) in page


def test_retry_page_explains_failures_and_uncertainty(client, sim, kube):
    uid = _uid(kube)
    sim.post(
        "/api/sim/jobs/batch/nightly-etl/faults",
        json={"fail_before": [3], "drop_response": [6]},
    )
    client.post("/retry/batch/nightly-etl/run", follow_redirects=False)

    page = client.get("/retry/batch/nightly-etl").text
    assert "创建失败" in page
    assert "创建前失败" in page
    assert "结果待确认" in page
    assert "应答丢失" in page
    # 待确认的那一片其实已落库；再点补跑会核对收养，而不是重复创建。
    client.post("/retry/batch/nightly-etl/run", follow_redirects=False)
    page = client.get("/retry/batch/nightly-etl").text
    assert 'badge warn">结果待确认' not in page
    # 分片 3 的“创建前失败”故障仍在，故仍缺它一片。
    assert len(_retry_jobs(kube, uid)) == len(MISSING) - 1

    # 清除故障后再补一次，四片补齐。
    sim.post(
        "/api/sim/jobs/batch/nightly-etl/faults",
        json={"fail_before": [], "drop_response": []},
    )
    client.post("/retry/batch/nightly-etl/run", follow_redirects=False)
    page = client.get("/retry/batch/nightly-etl").text
    assert "所有缺片均已有补跑 Job" in page
    assert len(_retry_jobs(kube, uid)) == len(MISSING)


def test_retry_page_error_for_unknown_job(client):
    page = client.get("/retry/batch/nope")
    assert page.status_code == 200
    assert "找不到" in page.text


def test_api_retry_returns_shard_rows(client):
    payload = client.get("/api/retry/batch/nightly-etl").json()
    assert payload["completions"] == 8
    assert payload["counts"]["pending"] == 4
    states = {row["index"]: row["state"] for row in payload["shards"]}
    assert states[0] == "done"
    assert states[3] == "pending"
