"""Exercise both controllers through RabbitMQ, Kubernetes, and the FIA-API fixture."""

import ast
import json
import subprocess
import time

CONTEXT = "kind-jobcontroller-e2e"
NAMESPACE = "jobcontroller-e2e"


def kubectl(*args: str, stdin: str | None = None) -> str:
    separator = args.index("--") if "--" in args else len(args)
    result = subprocess.run(
        [
            "kubectl",
            *args[:separator],
            "--namespace",
            NAMESPACE,
            "--context",
            CONTEXT,
            *args[separator:],
        ],
        input=stdin,
        capture_output=True,
        text=True,
        check=False,
        timeout=20,
    )
    if result.returncode:
        raise RuntimeError(f"kubectl {args[0]} failed: {result.stderr.strip()}")
    return result.stdout


def resources(kind: str, *args: str) -> list[dict]:
    return json.loads(kubectl("get", kind, *args, "-o", "json"))["items"]


def wait_for(description, condition, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = condition()
        if result:
            return result
        time.sleep(1)
    raise AssertionError(f"Timed out waiting for {description}")


def publish(job_id: int, script: str) -> None:
    payload = json.dumps(
        {
            "job_type": "simple",
            "job_id": job_id,
            "user_number": job_id,
            "runner_image": "jobcontroller-e2e-runner:ci",
            "script": script,
        },
    )
    kubectl(
        "exec",
        "-i",
        "deployment/jobcreator",
        "--",
        "python",
        "-c",
        """
import os
import sys
import pika

queue = os.environ["INGRESS_QUEUE_NAME"]
credentials = pika.PlainCredentials(os.environ["QUEUE_USER"], os.environ["QUEUE_PASSWORD"])
with pika.BlockingConnection(pika.ConnectionParameters(os.environ["QUEUE_HOST"], credentials=credentials)) as connection:
    channel = connection.channel()
    channel.confirm_delivery()
    channel.basic_publish(exchange=queue, routing_key="", body=sys.stdin.buffer.read(), mandatory=True)
""",
        stdin=payload,
    )


def job_updates(job_id: int) -> list[dict]:
    return json.loads(
        kubectl(
            "exec",
            "deployment/jobcreator",
            "--",
            "python",
            "-c",
            "import urllib.request, sys; "
            "sys.stdout.buffer.write(urllib.request.urlopen(sys.argv[1], timeout=5).read())",
            f"http://fia-api:8080/job/{job_id}",
        ),
    )


def check_job(job_id: int, script: str, expected_state: str) -> dict:
    publish(job_id, script)
    job = wait_for(
        f"Kubernetes Job for {job_id}",
        lambda: next(
            (
                job
                for job in resources("jobs")
                if job["metadata"]["annotations"].get("job-id") == str(job_id)
            ),
            None,
        ),
    )
    name = job["metadata"]["name"]
    annotations = job["metadata"]["annotations"]
    pv_names = set(ast.literal_eval(annotations["pvs"]))
    pvc_names = set(ast.literal_eval(annotations["pvcs"]))
    assert pv_names == {f"{name}-archive-pv-smb", f"{name}-extras-pv"}, pv_names
    assert pvc_names == {f"{name}-archive-pvc", f"{name}-extras-pvc"}, pvc_names

    update = wait_for(f"PATCH for job {job_id}", lambda: job_updates(job_id))[-1]
    assert update["state"] == expected_state, update
    assert update["start"] != "None" and update["end"] != "None", update

    terminal_phase = "Succeeded" if expected_state == "SUCCESSFUL" else "Failed"
    pod = wait_for(
        f"{terminal_phase} pod for {name}",
        lambda: next(
            (
                pod
                for pod in resources(
                    "pods", "-l", f"batch.kubernetes.io/job-name={name}"
                )
                if pod["status"]["phase"] == terminal_phase
            ),
            None,
        ),
    )
    exit_codes = {
        container["name"]: container["state"]["terminated"]["exitCode"]
        for container in pod["status"]["containerStatuses"]
    }
    assert exit_codes == {
        name: 0 if expected_state == "SUCCESSFUL" else 1,
        "job-watcher": 0,
    }, exit_codes

    for kind, names in (("pv", pv_names), ("pvc", pvc_names)):
        remaining = [
            item["metadata"]
            for item in resources(kind)
            if item["metadata"]["name"] in names
        ]
        assert all(item.get("deletionTimestamp") for item in remaining), remaining

    # Release PVC protection without waiting for the Job's production TTL.
    kubectl("delete", "pod", pod["metadata"]["name"], "--wait=false")
    wait_for(
        f"PV and PVC cleanup for {name}",
        lambda: (
            pv_names.isdisjoint(pv["metadata"]["name"] for pv in resources("pv"))
            and pvc_names.isdisjoint(
                pvc["metadata"]["name"] for pvc in resources("pvc")
            )
        ),
    )
    return update


if __name__ == "__main__":
    success = check_job(
        101,
        """
import json
from pathlib import Path

assert Path("/archive").is_dir()
assert Path("/extras").is_dir()
output = Path("/output/result.txt")
output.write_text("reduced")
print(json.dumps({"status": "successful", "status_message": "reduction complete", "output_files": [str(output)]}))
""",
        "SUCCESSFUL",
    )
    assert success["status_message"] == "reduction complete", success
    assert ast.literal_eval(success["outputs"]) == ["/output/result.txt"], success
    print("Successful runner reported its output and cleaned up storage.")

    failure = check_job(102, 'raise RuntimeError("runner fixture failed")', "ERROR")
    assert "runner fixture failed" in failure["status_message"], failure
    assert "Traceback (most recent call last)" in failure["stacktrace"], failure
    assert ast.literal_eval(failure["outputs"]) == [], failure
    print("Failing runner reported its traceback and cleaned up storage.")
