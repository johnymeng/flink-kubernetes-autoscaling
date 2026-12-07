"""Read attempt-qualified per-vertex acknowledgements from the task collector."""

from collections import defaultdict
import json

from checkpoint_forecast import CheckpointProgress, CheckpointWork


def load_progress(path, job):
    progress = defaultdict(list)
    with path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row["job"] != job or "checkpoint_triggered_ms" not in row:
                continue
            trigger_ms = row["checkpoint_triggered_ms"]
            vertices = {}
            for vertex in row["vertices"]:
                if vertex["status"] != "observed":
                    continue
                attempts = {attempt[0] for attempt in vertex["attempts_after"]}
                subtasks = vertex["detail"].get("subtasks", [])
                if len(subtasks) != len(attempts) or {task["index"] for task in subtasks} != attempts:
                    continue
                acknowledged = sum(
                    task.get("status") == "completed" and not task.get("aborted", False)
                    and isinstance(task.get("ack_timestamp"), (int, float))
                    and trigger_ms <= task["ack_timestamp"] <= 1000 * row["available_at"]
                    for task in subtasks
                )
                vertices[vertex["vertex"]] = (acknowledged, len(attempts))
            if vertices:
                progress[trigger_ms / 1000].append(CheckpointProgress(row["available_at"], vertices))
    return dict(progress)


def load_work(path, job):
    """Read the first complete, attempt-verified task work sample for each checkpoint."""
    samples = {}
    with path.open() as stream:
        for line in stream:
            row = json.loads(line)
            if row["job"] != job or row.get("checkpoint_status") != "COMPLETED":
                continue
            trigger = row["checkpoint_triggered_ms"]
            if trigger in samples or not row.get("vertices"):
                continue
            tasks = []
            for vertex in row["vertices"]:
                if vertex["status"] != "observed":
                    break
                roster = {attempt[0] for attempt in vertex["attempts_after"]}
                subtasks = vertex["detail"].get("subtasks", [])
                if not roster or len(subtasks) != len(roster) or {
                    task["index"] for task in subtasks
                } != roster:
                    break
                if any(task.get("status") != "completed" or task.get("aborted")
                       or not isinstance(task.get("ack_timestamp"), (int, float))
                       or not trigger <= task["ack_timestamp"] <= 1000 * row["available_at"]
                       for task in subtasks):
                    break
                tasks.extend(subtasks)
            else:
                sync = max(task["checkpoint"]["sync"] for task in tasks)
                alignment = max(task["alignment"]["duration"] for task in tasks)
                async_duration = max(task["checkpoint"]["async"] for task in tasks)
                state_bytes = sum(max(0, task["state_size"]) for task in tasks)
                if min(sync, alignment, async_duration) >= 0:
                    samples[trigger] = CheckpointWork(
                        trigger / 1000, row["available_at"], sync / 1000, alignment / 1000,
                        async_duration / 1000, state_bytes,
                    )
    return tuple(samples.values())
