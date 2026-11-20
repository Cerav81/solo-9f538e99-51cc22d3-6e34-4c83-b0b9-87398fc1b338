"""补跑缺片：为 Failed 终态的 Indexed Job 补建缺失分片。

规则：

1. 只接收 ``completionMode=Indexed``、已进入 ``Failed`` 终态、单容器、
   ``completions <= 64`` 的 Job；原 Job 永不修改、永不删除。
2. ``status.completedIndexes`` 里的索引跳过；其余每个索引补建一个普通
   （非 Indexed）Job，Pod 模板沿用原模板，但去掉原 Job 控制器留下的标签
   （``job-name`` / ``controller-uid`` 及其 ``batch.kubernetes.io/`` 形式），
   并把 ``JOB_COMPLETION_INDEX`` 写成原分片号的字面值，让容器读到原分片号。
3. 补跑 Job 的名字由原 Job UID + 索引确定性推出。同一 UID 下同一索引永远
   对应同一个名字：并发提交、值班台重启、应答丢失后重试，都只会落到同一
   个对象上（409 时核对来源标记后收养）。
4. 集群是唯一事实来源。每次打开页面都重新读取原 Job 与命名空间内的 Job
   列表对账；内存里只记最近一次补跑的结果（失败原因、待确认），用于解释。
"""

from __future__ import annotations

import copy
import hashlib
import re
import threading
from datetime import datetime, timezone

from kubernetes import client

from .kube import (
    KubeClient,
    KubeError,
    RetryCreateUncertain,
    RetryNameConflict,
)
from .models import (
    RETRY_ANNOTATION_ORIGIN_JOB,
    RETRY_LABEL_MANAGED_BY,
    RETRY_LABEL_ORIGIN_INDEX,
    RETRY_LABEL_ORIGIN_UID,
    RETRY_MANAGED_BY_VALUE,
    RETRY_MAX_SHARDS,
    RetryView,
    ShardRow,
    ShardState,
    retry_labels_match,
)


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class RetryError(RuntimeError):
    pass


def retry_job_name(job_name: str, uid: str, index: int) -> str:
    """Deterministic DNS-1123 name for the retry Job of one shard.

    The UID suffix keeps a deleted-and-recreated original (new UID) from
    colliding with the retries of its predecessor; the index keeps shards of
    the same original apart.  Same (uid, index) always yields the same name,
    which is what makes retries idempotent across restarts and concurrency.
    """
    suffix = hashlib.sha256(uid.encode()).hexdigest()[:8]
    idx = str(index)
    base = re.sub(r"[^a-z0-9.-]+", "-", job_name.lower()).strip("-.")
    room = 63 - len("-rr-") - len(idx) - 1 - len(suffix)
    base = (base[: max(1, room)]).rstrip("-.") or "job"
    return f"{base}-rr-{idx}-{suffix}"


def parse_completed_indexes(text: str | None) -> set[int]:
    """Parse ``status.completedIndexes`` (``"0,2-5,9"``) into a set of ints."""
    done: set[int] = set()
    for part in (text or "").split(","):
        part = part.strip()
        if not part:
            continue
        if "-" in part:
            lo, _, hi = part.partition("-")
            try:
                done.update(range(int(lo), int(hi) + 1))
                continue
            except ValueError:
                pass
        else:
            try:
                done.add(int(part))
                continue
            except ValueError:
                pass
        raise RetryError(f"无法解析 completedIndexes 片段: {part!r}")
    return done


# Labels the original Job controller stamps on its pods; they must not leak
# into the retry Job's pod template, or the pods would look owned by the
# original (failed) Job.
_CONTROLLER_LABELS = (
    "job-name",
    "controller-uid",
    "batch.kubernetes.io/job-name",
    "batch.kubernetes.io/controller-uid",
)
_COMPLETION_INDEX_ANNOTATION = "batch.kubernetes.io/job-completion-index"
JOB_COMPLETION_INDEX_ENV = "JOB_COMPLETION_INDEX"


def _validate(job: client.V1Job) -> None:
    """Acceptance rules, checked before anything is derived from the Job."""
    spec = job.spec
    name = f"{job.metadata.namespace}/{job.metadata.name}"
    mode = getattr(spec, "completion_mode", None) or "NonIndexed"
    if mode != "Indexed":
        raise RetryError(f"Job {name} 不是 Indexed 作业（completionMode={mode}）")
    conditions = {
        cond.type: cond for cond in (job.status.conditions or []) if cond.type
    }
    failed = conditions.get("Failed")
    if not (failed and failed.status == "True"):
        current = "、".join(
            f"{c.type}={c.status}" for c in (job.status.conditions or [])
        )
        raise RetryError(
            f"Job {name} 尚未进入 Failed 终态"
            + (f"（当前状况：{current}）" if current else "（无任何状况）")
            + "；只接收已失败的作业。"
        )
    pod_spec = spec.template.spec
    containers = pod_spec.containers or []
    if len(containers) != 1:
        raise RetryError(
            f"Job {name} 有 {len(containers)} 个容器；只接收单容器作业。"
        )
    if pod_spec.init_containers:
        raise RetryError(f"Job {name} 含 Init 容器，暂不支持补跑。")
    completions = spec.completions
    if completions is None:
        raise RetryError(f"Job {name} 未设置 spec.completions，无法确定分片数。")
    if not 1 <= completions <= RETRY_MAX_SHARDS:
        raise RetryError(
            f"Job {name} 分片数 {completions} 超出上限 {RETRY_MAX_SHARDS}。"
        )


def _failed_message(job: client.V1Job) -> str:
    for cond in job.status.conditions or []:
        if cond.type == "Failed" and cond.status == "True":
            reason = f"[{cond.reason}] " if cond.reason else ""
            return reason + (cond.message or "")
    return ""


def build_retry_job(original: client.V1Job, index: int) -> client.V1Job:
    """Assemble the plain (non-Indexed) retry Job for one missing shard.

    The pod template is reused as-is except for the controller labels and the
    ``JOB_COMPLETION_INDEX`` env var, which becomes a literal so the container
    reads its original shard number without the downward API annotation.
    """
    spec = original.spec
    meta = original.metadata
    template = copy.deepcopy(spec.template)
    if template.metadata is None:
        template.metadata = client.V1ObjectMeta()
    labels = dict(template.metadata.labels or {})
    for key in _CONTROLLER_LABELS:
        labels.pop(key, None)
    labels[RETRY_LABEL_MANAGED_BY] = RETRY_MANAGED_BY_VALUE
    labels[RETRY_LABEL_ORIGIN_UID] = meta.uid
    labels[RETRY_LABEL_ORIGIN_INDEX] = str(index)
    template.metadata.labels = labels
    annotations = dict(template.metadata.annotations or {})
    annotations.pop(_COMPLETION_INDEX_ANNOTATION, None)
    template.metadata.annotations = annotations

    container = template.spec.containers[0]
    env = [e for e in (container.env or []) if e.name != JOB_COMPLETION_INDEX_ENV]
    env.append(client.V1EnvVar(name=JOB_COMPLETION_INDEX_ENV, value=str(index)))
    container.env = env

    return client.V1Job(
        api_version="batch/v1",
        kind="Job",
        metadata=client.V1ObjectMeta(
            name=retry_job_name(meta.name, meta.uid, index),
            namespace=meta.namespace,
            labels={
                RETRY_LABEL_MANAGED_BY: RETRY_MANAGED_BY_VALUE,
                RETRY_LABEL_ORIGIN_UID: meta.uid,
                RETRY_LABEL_ORIGIN_INDEX: str(index),
            },
            annotations={
                RETRY_ANNOTATION_ORIGIN_JOB: meta.name,
                "drain-console/retried-at": _now(),
            },
        ),
        spec=client.V1JobSpec(
            template=template,
            completions=1,
            parallelism=1,
            backoff_limit=spec.backoff_limit,
            active_deadline_seconds=spec.active_deadline_seconds,
            ttl_seconds_after_finished=spec.ttl_seconds_after_finished,
        ),
    )


class RetryManager:
    """Owns retry runs; the cluster remains the source of truth.

    A per-original-UID lock serializes 补跑 passes against the same Job, so
    concurrent submits converge instead of racing.  The in-memory record only
    explains the most recent pass (failure reasons, lost responses); every
    page view reconciles with the cluster first.
    """

    def __init__(self, kube: KubeClient):
        self.kube = kube
        self._lock = threading.RLock()
        self._job_locks: dict[str, threading.Lock] = {}
        self._records: dict[str, dict[int, ShardRow]] = {}

    # -- reading -----------------------------------------------------------
    def inspect(self, namespace: str, name: str) -> RetryView:
        """Reconcile the original Job with the live namespace and record."""
        job = self.kube.get_job(namespace, name)
        if job is None:
            raise RetryError(f"命名空间 {namespace} 中找不到 Job {name}")
        _validate(job)
        uid = job.metadata.uid
        completions = job.spec.completions
        done = parse_completed_indexes(job.status.completed_indexes)

        by_name = {j.metadata.name: j for j in self.kube.list_jobs(namespace)}
        with self._lock:
            record = dict(self._records.get(uid, {}))

        rows: list[ShardRow] = []
        for index in range(completions):
            if index in done:
                rows.append(ShardRow(index=index, state=ShardState.DONE,
                                     message="原 Job 已成功，跳过。"))
                continue
            rows.append(self._reconcile_shard(job, index, by_name, record))
        return self._view(job, rows)

    def _reconcile_shard(
        self,
        job: client.V1Job,
        index: int,
        by_name: dict[str, client.V1Job],
        record: dict[int, ShardRow],
    ) -> ShardRow:
        """Cluster truth first, then the remembered outcome of the last run."""
        meta = job.metadata
        name = retry_job_name(meta.name, meta.uid, index)
        existing = by_name.get(name)
        if existing is not None:
            if retry_labels_match(
                existing.metadata.labels if existing.metadata else None,
                meta.uid,
                index,
            ):
                remembered = record.get(index)
                if remembered is not None and remembered.state is ShardState.CREATED:
                    return ShardRow(index=index, state=ShardState.CREATED,
                                    job_name=name, message=remembered.message)
                if remembered is not None and remembered.state is ShardState.UNCERTAIN:
                    # 应答丢失的创建只能由补跑逻辑确认（409 核对收养），而不是
                    # 被一次读取悄悄结清；这样页面上始终看得到它发生过。
                    return ShardRow(
                        index=index,
                        state=ShardState.UNCERTAIN,
                        job_name=name,
                        message=(
                            "此前创建应答丢失；集群中已可见该补跑 Job，"
                            "再次补跑将核对收养，不会重复创建。"
                        ),
                    )
                return ShardRow(index=index, state=ShardState.EXISTS,
                                job_name=name, message="补跑 Job 已存在。")
            existing_uid = (
                existing.metadata.uid if existing.metadata else ""
            ) or "unknown"
            return ShardRow(
                index=index,
                state=ShardState.CONFLICT,
                job_name=name,
                message=(
                    f"同名对象来源不符（UID {existing_uid[:8]}，"
                    "非本台为该片创建）；未覆盖，请人工处理。"
                ),
            )
        remembered = record.get(index)
        if remembered is not None and remembered.state in (
            ShardState.FAILED,
            ShardState.UNCERTAIN,
        ):
            return ShardRow(
                index=index,
                state=remembered.state,
                job_name=name,
                message=remembered.message,
            )
        return ShardRow(index=index, state=ShardState.PENDING,
                        job_name=name, message="缺片，尚未补建。")

    def _view(self, job: client.V1Job, rows: list[ShardRow]) -> RetryView:
        meta = job.metadata
        counts = {
            state: sum(1 for row in rows if row.state is state)
            for state in ShardState
        }
        retryable = sum(
            1 for row in rows if row.retryable
        )
        if counts[ShardState.CONFLICT]:
            message = f"{counts[ShardState.CONFLICT]} 片存在同名冲突，需人工处理。"
        elif counts[ShardState.UNCERTAIN]:
            message = (
                f"{counts[ShardState.UNCERTAIN]} 片结果待确认；"
                "再次补跑只会补建仍缺的片。"
            )
        elif counts[ShardState.FAILED]:
            message = f"{counts[ShardState.FAILED]} 片创建失败，可再次补跑。"
        elif retryable:
            message = f"尚有 {retryable} 片待补建。"
        else:
            message = "所有缺片均已有补跑 Job。"
        return RetryView(
            namespace=meta.namespace,
            name=meta.name,
            uid=meta.uid,
            completions=job.spec.completions,
            failed_message=_failed_message(job),
            image=job.spec.template.spec.containers[0].image or "",
            shards=rows,
            message=message,
            updated_at=_now(),
        )

    # -- running -----------------------------------------------------------
    def run(self, namespace: str, name: str) -> RetryView:
        """Create retry Jobs for every shard still missing one.

        Safe to click repeatedly: shards that already have a retry Job (or a
        conflict) are skipped, a lost response from an earlier pass is settled
        by the 409 + origin check, and one shard's failure never stops the
        others.  The returned view reports what *this pass* learned from the
        create calls — including 结果待确认 for lost responses, which only a
        later 补跑 pass confirms (never a silent read).
        """
        first = self.inspect(namespace, name)
        uid = first.uid
        lock = self._job_lock(uid)
        with lock:
            # A new pass begins: creation outcomes of the previous pass are
            # history now — the cluster list will report them as 已有补跑 Job.
            # Only explanatory states (失败 / 待确认 / 冲突) stay remembered.
            with self._lock:
                remembered = self._records.get(uid)
                if remembered:
                    for index, row in list(remembered.items()):
                        if row.state in (ShardState.CREATED, ShardState.EXISTS):
                            del remembered[index]
            # Re-inspect under the lock: another pass may have just finished.
            view = self.inspect(namespace, name)
            job = self.kube.get_job(namespace, name)
            if job is None:
                raise RetryError(f"命名空间 {namespace} 中找不到 Job {name}")
            for row in view.shards:
                if not row.retryable:
                    continue
                self._create_one(job, row)
            # Merge this pass's outcomes over the pre-run snapshot, so a lost
            # response is shown as 结果待确认 instead of being silently
            # settled by an immediate re-list.
            with self._lock:
                record = dict(self._records.get(uid, {}))
            merged = [
                record.get(row.index, row) if row.retryable else row
                for row in view.shards
            ]
            return self._view(job, merged)

    def _job_lock(self, uid: str) -> threading.Lock:
        with self._lock:
            return self._job_locks.setdefault(uid, threading.Lock())

    def _create_one(self, job: client.V1Job, row: ShardRow) -> None:
        meta = job.metadata
        manifest = build_retry_job(job, row.index)
        try:
            outcome = self.kube.create_retry_job(manifest, meta.uid, row.index)
        except RetryNameConflict as exc:
            self._remember(meta.uid, ShardRow(
                index=row.index,
                state=ShardState.CONFLICT,
                job_name=row.job_name,
                message=f"同名对象来源不符：{exc}；未覆盖，请人工处理。",
            ))
        except RetryCreateUncertain as exc:
            self._remember(meta.uid, ShardRow(
                index=row.index,
                state=ShardState.UNCERTAIN,
                job_name=row.job_name,
                message=(
                    f"应答丢失，结果待确认：{exc}。"
                    "再次补跑会按确定性名字核对，不会重复创建。"
                ),
            ))
        except KubeError as exc:
            self._remember(meta.uid, ShardRow(
                index=row.index,
                state=ShardState.FAILED,
                job_name=row.job_name,
                message=str(exc),
            ))
        else:
            self._remember(meta.uid, ShardRow(
                index=row.index,
                state=ShardState.CREATED if outcome == "created" else ShardState.EXISTS,
                job_name=row.job_name,
                message=(
                    "本次补跑已创建。"
                    if outcome == "created"
                    else "补跑 Job 已存在（此前创建或应答丢失后收养）。"
                ),
            ))

    def _remember(self, uid: str, row: ShardRow) -> None:
        with self._lock:
            self._records.setdefault(uid, {})[row.index] = row
