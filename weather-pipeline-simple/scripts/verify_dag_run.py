"""Validate one Airflow DAG run and every task from its current DAG definition."""
from __future__ import annotations

import argparse
import json
import sys
from typing import Any


def validate_dag_run(
    dag_id: str,
    run_id: str,
    dag_run: dict[str, Any] | None,
    expected_task_ids: list[str],
    task_instances: list[dict[str, Any]],
) -> list[str]:
    failures: list[str] = []
    if dag_run is None:
        failures.append(f"DAG run {dag_id}/{run_id} does not exist")
    else:
        if dag_run.get("dag_id") != dag_id or dag_run.get("run_id") != run_id:
            failures.append(
                f"Requested run {dag_id}/{run_id} does not match returned run "
                f"{dag_run.get('dag_id')}/{dag_run.get('run_id')}"
            )
        if dag_run.get("state") != "success":
            failures.append(
                f"DAG run {dag_id}/{run_id} ended in state {dag_run.get('state')!r}"
            )

    expected = set(expected_task_ids)
    if not expected:
        failures.append(f"DAG {dag_id} has no task IDs in its current definition")

    actual: dict[str, dict[str, Any]] = {}
    for task_instance in task_instances:
        task_id = task_instance.get("task_id")
        if not task_id:
            failures.append(f"DAG run {dag_id}/{run_id} has a task instance without a task_id")
            continue
        if task_id in actual:
            failures.append(f"DAG run {dag_id}/{run_id} has duplicate task instances for {task_id}")
        actual[task_id] = task_instance
        if task_id not in expected:
            failures.append(f"DAG run {dag_id}/{run_id} has unexpected task instance {task_id}")
        if task_instance.get("dag_id") != dag_id or task_instance.get("run_id") != run_id:
            failures.append(
                f"Task instance {task_id} belongs to "
                f"{task_instance.get('dag_id')}/{task_instance.get('run_id')}, "
                f"not {dag_id}/{run_id}"
            )

    for task_id in sorted(expected - actual.keys()):
        failures.append(f"DAG run {dag_id}/{run_id} is missing task instance {task_id}")

    for task_id in sorted(expected & actual.keys()):
        task_instance = actual[task_id]
        if task_instance.get("state") != "success":
            failures.append(
                f"Task {dag_id}/{run_id}/{task_id} has state {task_instance.get('state')!r}, "
                f"try_number={task_instance.get('try_number')!r}, "
                f"start_date={task_instance.get('start_date')!r}, "
                f"end_date={task_instance.get('end_date')!r}"
            )

    return failures


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dag-id", required=True)
    parser.add_argument("--run-id", required=True)
    args = parser.parse_args()
    dag_run = json.loads(sys.stdin.readline())
    expected_task_ids = json.loads(sys.stdin.readline())
    task_instances = json.loads(sys.stdin.readline())

    failures = validate_dag_run(
        dag_id=args.dag_id,
        run_id=args.run_id,
        dag_run=dag_run,
        expected_task_ids=expected_task_ids,
        task_instances=task_instances,
    )
    if failures:
        print("Airflow DAG run verification failed:", file=sys.stderr)
        for failure in failures:
            print(f"- {failure}", file=sys.stderr)
        return 1

    print(f"Verified {args.dag_id}/{args.run_id}: DAG and all expected task instances succeeded")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
