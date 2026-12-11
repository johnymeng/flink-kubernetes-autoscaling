"""Apply provider infrastructure settings to a standard benchmark manifest."""

import re
from urllib.parse import urlsplit


STATE_SCHEMES = {
    "aws": {"s3"},
    "azure": {"abfs", "abfss", "wasb", "wasbs"},
    "gcp": {"gs"},
}


def cloud_environment(environ, query):
    env = environ.copy()
    provider = env.get("CLOUD_PROVIDER", "lab")
    if provider == "lab":
        return env
    if provider not in STATE_SCHEMES:
        raise ValueError("CLOUD_PROVIDER must be lab, aws, azure, or gcp")
    uri = env.get("CLOUD_STATE_URI", "")
    state = urlsplit(uri)
    if (state.scheme not in STATE_SCHEMES[provider] or not state.hostname or
            (provider != "azure" and state.username is not None) or
            state.password is not None or state.query or state.fragment or
            not re.fullmatch(r"[A-Za-z0-9./@:_-]+", uri)):
        raise ValueError(f"Set CLOUD_STATE_URI to a {provider} object-store URI without credentials")
    registry_pattern = r"[A-Za-z0-9][A-Za-z0-9.-]*(?::[0-9]+)?(?:/[A-Za-z0-9._-]+)*/?"
    if not re.fullmatch(registry_pattern, env.get("REGISTRY", "")):
        raise ValueError("Set REGISTRY to the registry host and optional repository namespace")
    env["REGISTRY"] = env["REGISTRY"].rstrip("/")
    if (host_path := env.get("CLOUD_ROCKSDB_HOST_PATH")) and not host_path.startswith("/"):
        raise ValueError("CLOUD_ROCKSDB_HOST_PATH must be an absolute path on the worker")
    if query != "q8":
        # The consumer and the standalone producer can use different listeners.
        broker = env.get("KAFKA_BOOTSTRAP", "")
        producer_broker = env.get("BOOTSTRAP_SERVERS", broker)
        for endpoint in (broker, producer_broker):
            match = re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*:([0-9]{1,5})", endpoint)
            if not match or not 1 <= int(match[1]) <= 65535:
                raise ValueError("Set KAFKA_BOOTSTRAP and optional BOOTSTRAP_SERVERS to host:port values")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9@._-]*", env.get("TARGET_HOST", "")):
            raise ValueError("Set TARGET_HOST to the cloud producer's SSH destination")
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9.-]*", env.get("TARGET_IP", "")):
            raise ValueError("Set TARGET_IP to the cloud producer's reachable address")
        env["BOOTSTRAP_SERVERS"] = producer_broker
    return env


def apply_cloud_profile(manifest, env, args):
    spec = manifest["spec"]
    config = spec["flinkConfiguration"]
    state_root = f"{env['CLOUD_STATE_URI'].rstrip('/')}/flink-state/runs/{args.namespace}/{args.run_id}"
    config.update({
        "state.checkpoints.dir": f"{state_root}/checkpoints",
        "state.savepoints.dir": f"{state_root}/savepoints",
        "high-availability.storageDir": f"{state_root}/ha",
        "metrics.fetcher.update-interval": "1000",
    })
    if env.get("CLOUD_SERVICE_ACCOUNT"):
        spec["serviceAccount"] = env["CLOUD_SERVICE_ACCOUNT"]
    if env["CLOUD_PROVIDER"] == "azure" and env.get("CLOUD_AZURE_WORKLOAD_IDENTITY") == "true":
        metadata = spec.setdefault("podTemplate", {}).setdefault("metadata", {})
        metadata.setdefault("labels", {})["azure.workload.identity/use"] = "true"
    if env.get("CLOUD_AZURE_STORAGE_SECRET"):
        state = urlsplit(env["CLOUD_STATE_URI"])
        if env["CLOUD_PROVIDER"] != "azure" or state.scheme != "wasbs" or not state.hostname.endswith(".blob.core.windows.net"):
            raise ValueError("CLOUD_AZURE_STORAGE_SECRET requires an Azure wasbs Blob URI")
        secret = env["CLOUD_AZURE_STORAGE_SECRET"]
        if not re.fullmatch(r"[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?", secret):
            raise ValueError("CLOUD_AZURE_STORAGE_SECRET must be a Kubernetes secret name")
        config[f"fs.azure.account.keyprovider.{state.hostname}"] = "org.apache.flink.fs.azurefs.EnvironmentVariableKeyProvider"
        for role in ("jobManager", "taskManager"):
            pod = spec[role].setdefault("podTemplate", {}).setdefault("spec", {})
            containers = pod.setdefault("containers", [])
            container = next((c for c in containers if c.get("name") == "flink-main-container"), None)
            if container is None:
                container = {"name": "flink-main-container"}
                containers.append(container)
            variables = container.setdefault("env", [])
            if any(item.get("name") == "AZURE_STORAGE_KEY" for item in variables):
                raise ValueError("AZURE_STORAGE_KEY is already configured")
            variables.append({"name": "AZURE_STORAGE_KEY", "valueFrom": {"secretKeyRef": {"name": secret, "key": "AZURE_STORAGE_KEY"}}})
    image = (env.get("CLOUD_Q8_IMAGE", spec["image"]) if args.query == "q8"
             else env["FLINK_BENCHMARK_IMAGE"])
    if not image.startswith(env["REGISTRY"].rstrip("/") + "/"):
        raise ValueError("The benchmark image must be in the selected REGISTRY")
    spec["image"] = image

    for owner in (spec, spec["jobManager"], spec["taskManager"]):
        pod = owner.get("podTemplate", {}).get("spec", {})
        selectors = pod.get("nodeSelector", {})
        if selectors.get("kubernetes.io/hostname") == "RENDER_WORKER":
            del selectors["kubernetes.io/hostname"]
        if selectors.get("tier") in {"jobmanager", "taskmanager"}:
            del selectors["tier"]
        discarded = {"state"} if args.query == "q8" else {"checkpoint-storage"}
        for volume in pod.get("volumes", []):
            if volume["name"] in {"rocksdb", "rocksdb-ssd"} and "hostPath" in volume:
                # RocksDB stays local. An existing run-owned path can select mounted SSD storage.
                host_path = env.get("CLOUD_ROCKSDB_HOST_PATH")
                del volume["hostPath"]
                if host_path:
                    volume["hostPath"] = {"path": host_path, "type": "Directory"}
                else:
                    volume["emptyDir"] = {}
        if "volumes" in pod:
            pod["volumes"] = [v for v in pod["volumes"] if v["name"] not in discarded]
        for container in pod.get("containers", []):
            if "volumeMounts" in container:
                container["volumeMounts"] = [
                    mount for mount in container["volumeMounts"] if mount["name"] not in discarded
                ]

    for role in ("jobManager", "taskManager"):
        pod = spec[role].setdefault("podTemplate", {}).setdefault("spec", {})
        selectors = pod.setdefault("nodeSelector", {})
        selectors["workload"] = "flink"
        if worker := env.get("CLOUD_WORKER_NODE"):
            selectors["kubernetes.io/hostname"] = worker

    if args.query != "q8":
        job_args = spec["job"]["args"]
        job_args[job_args.index("--bootstrap-servers") + 1] = env["KAFKA_BOOTSTRAP"]
