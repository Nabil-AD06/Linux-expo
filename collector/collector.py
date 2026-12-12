import os
import docker
import time
import threading
import uuid
import json
import re
import hashlib
import urllib.request
from datetime import datetime, timezone
from fluent import sender

# =====================================================
# CONFIGURATION
# =====================================================

DOCKER_SOCKET = "unix:///var/run/docker.sock"

# Fluent Bit
FLUENT_HOST = os.getenv("FLUENT_HOST", "fluent-bit")
FLUENT_PORT = int(os.getenv("FLUENT_PORT", "24224"))

# Linux Host Exporter
NODE_EXPORTER_URL = os.getenv(
    "NODE_EXPORTER_URL",
    "http://host.docker.internal:9100/metrics"
)


# Collection intervals
HOST_METRICS_INTERVAL = 30
SCAN_INTERVAL = 5
METRICS_INTERVAL = 30

# Containers excluded from monitoring
EXCLUDED_CONTAINERS = {
    "intelliops-linux-collector",
    "intelliops-linux-fluent-bit",
}

# Project to monitor
PROJECT_NAME = os.getenv("PROJECT_NAME", "").strip()

# =====================================================
# PERSISTENT LOG CURSORS
# =====================================================

STATE_FILE = os.getenv("COLLECTOR_STATE_FILE", "/data/state.json")

def load_or_create_session():
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as file:
            session = json.load(file).get("session") or {}
    except (OSError, ValueError):
        session = {}

    if session.get("project") == PROJECT_NAME and session.get("id"):
        return session["id"], session["started_at"], False

    return str(uuid.uuid4()), datetime.now(timezone.utc).isoformat(), True

SESSION_ID, SESSION_STARTED_AT, SESSION_IS_NEW = load_or_create_session()

log_cursors = {}
state_lock = threading.Lock()
state_save_lock = threading.Lock()


def timestamp_to_ns(timestamp):
    """Convert a Docker RFC3339 timestamp to integer nanoseconds."""
    match = re.fullmatch(
        r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})"
        r"(?:\.(\d{1,9}))?(Z|[+-]\d{2}:\d{2})",
        timestamp
    )
    if not match:
        raise ValueError(f"Unsupported Docker timestamp: {timestamp}")

    whole_seconds, fraction, timezone_suffix = match.groups()
    suffix = "+00:00" if timezone_suffix == "Z" else timezone_suffix
    dt = datetime.fromisoformat(whole_seconds + suffix)
    fractional_ns = int((fraction or "").ljust(9, "0") or "0")
    return int(dt.timestamp()) * 1_000_000_000 + fractional_ns


def ns_to_docker_timestamp(timestamp_ns):
    """Format integer nanoseconds as a UTC RFC3339Nano timestamp."""
    seconds, nanoseconds = divmod(int(timestamp_ns), 1_000_000_000)
    dt = datetime.fromtimestamp(seconds, timezone.utc)
    return f"{dt.strftime('%Y-%m-%dT%H:%M:%S')}.{nanoseconds:09d}Z"


def load_state():
    global log_cursors
    if SESSION_IS_NEW:
        print("[STATE] New session: cursors reset.")
        return

    try:
        if not os.path.exists(STATE_FILE):
            print("[STATE] No previous state found.")
            return

        with open(STATE_FILE, "r", encoding="utf-8") as file:
            state = json.load(file)

        loaded = state.get("log_cursors", {})
        normalized = {}

        for container_id, cursor in loaded.items():
            # Migrate cursors written by the earlier seconds-based version.
            if isinstance(cursor, (int, float)):
                cursor = ns_to_docker_timestamp(int(cursor * 1_000_000_000))
            elif isinstance(cursor, str):
                timestamp_to_ns(cursor)  # Validate stored timestamp.
            else:
                continue

            normalized[container_id] = cursor

        with state_lock:
            log_cursors = normalized

        print(f"[STATE] Loaded {len(log_cursors)} log cursors.")

    except (json.JSONDecodeError, OSError, ValueError, TypeError) as error:
        print(f"[STATE] Unable to load state: {error}")


def save_state():
    directory = os.path.dirname(STATE_FILE) or "."

    try:
        os.makedirs(directory, exist_ok=True)

        # Serialize file writes: several container workers may save concurrently.
        with state_save_lock:
            with state_lock:
                state_snapshot = {
                    "session": {"id": SESSION_ID, "started_at": SESSION_STARTED_AT, "project": PROJECT_NAME},
                    "log_cursors": dict(log_cursors)
                }

            temp_file = STATE_FILE + ".tmp"
            with open(temp_file, "w", encoding="utf-8") as file:
                json.dump(state_snapshot, file, indent=4)
                file.flush()
                os.fsync(file.fileno())

            os.replace(temp_file, STATE_FILE)

    except OSError as error:
        print(f"[STATE] Unable to save state: {error}")


def initialize_container_cursor(container_id):
    is_new = False

    with state_lock:
        if container_id not in log_cursors:
            # First observation: start now, never replay pre-installation logs.
            log_cursors[container_id] = ns_to_docker_timestamp(time.time_ns())
            is_new = True

        cursor = log_cursors[container_id]

    if is_new:
        save_state()
        print(f"[CURSOR] Initialized for container: {container_id}")

    return cursor


def update_container_cursor(container_id, docker_timestamp):
    try:
        new_ns = timestamp_to_ns(docker_timestamp)

        with state_lock:
            current = log_cursors.get(container_id)
            current_ns = timestamp_to_ns(current) if current else 0

            if new_ns <= current_ns:
                return

            log_cursors[container_id] = docker_timestamp

        save_state()

    except (ValueError, TypeError) as error:
        print(f"[CURSOR] Invalid Docker timestamp: {error}")


# =====================================================
# MONITORING SESSION
# =====================================================
print(f"[SESSION] ID: {SESSION_ID}")
print(f"[SESSION] Started at: {SESSION_STARTED_AT}")
SESSION_STARTED_AT_TS = time.time()

if not PROJECT_NAME:
    raise RuntimeError(
        "PROJECT_NAME is required. "
        "Specify the Docker Compose project to monitor."
    )

# Thread management
workers = {}
workers_lock = threading.Lock()
sender_lock = threading.Lock()
# Last metrics collection time for each container
last_container_metrics = {}
# Previous CPU counters for containers
previous_cpu_stats = {}

# Previous Linux host counters
previous_host_metrics = {}

# =====================================================
# FLUENT BIT TRANSMISSION
# =====================================================

def send_to_fluent(fluent, record):
    try:
        with sender_lock:
            success = fluent.emit("record", record)

        if not success:
            print(
                f"[ERROR] Fluent Bit transmission failed: "
                f"{fluent.last_error}"
            )

        return bool(success)

    except Exception as error:
        print(f"[ERROR] Fluent Bit emission raised an exception: {error}")
        return False


# FLUENT SENDERS
# =====================================================

fluent_logs = sender.FluentSender(
    "docker.logs",
    host=FLUENT_HOST,
    port=FLUENT_PORT
)

fluent_metrics = sender.FluentSender(
    "docker.metrics",
    host=FLUENT_HOST,
    port=FLUENT_PORT
)


# =====================================================
# PROMETHEUS METRICS PARSER
# =====================================================

def parse_prometheus_metrics(metrics_text):

    metrics = {}

    metric_pattern = re.compile(
        r'^([a-zA-Z_:][a-zA-Z0-9_:]*)'
        r'(?:\{(.*)\})?'
        r'\s+([-+]?(?:\d+(?:\.\d*)?|\.\d+)(?:[eE][-+]?\d+)?)$'
    )

    label_pattern = re.compile(
        r'([a-zA-Z_][a-zA-Z0-9_]*)="((?:\\.|[^"\\])*)"'
    )

    for line in metrics_text.splitlines():

        line = line.strip()

        # Ignore comments and empty lines
        if not line or line.startswith("#"):
            continue

        match = metric_pattern.match(line)

        if not match:
            continue

        metric_name = match.group(1)
        labels_text = match.group(2)
        value = float(match.group(3))

        labels = {}

        if labels_text:
            for label_match in label_pattern.finditer(labels_text):

                key = label_match.group(1)
                label_value = label_match.group(2)

                labels[key] = (
                    label_value
                    .replace(r'\"', '"')
                    .replace(r'\\', '\\')
                    .replace(r'\n', '\n')
                )

        metrics.setdefault(metric_name, []).append({
            "labels": labels,
            "value": value
        })

    return metrics


# =====================================================
# LINUX HOST METRICS FETCHING
# =====================================================

def fetch_linux_metrics():

    try:
        with urllib.request.urlopen(
            NODE_EXPORTER_URL,
            timeout=5
        ) as response:

            metrics_text = response.read().decode("utf-8")

        return parse_prometheus_metrics(metrics_text)

    except Exception as error:
        print(
            f"[ERROR] Unable to fetch Linux metrics: {error}"
        )
        return {}
# =====================================================
# METRIC VALUE HELPER
# =====================================================

def get_metric_value(metrics, metric_name):

    samples = metrics.get(metric_name, [])

    for sample in samples:
        if not sample["labels"]:
            return sample["value"]

    return None


# =====================================================
# LINUX MEMORY METRICS
# =====================================================

def collect_memory_metrics(metrics):

    total = get_metric_value(
        metrics,
        "node_memory_MemTotal_bytes"
    )

    available = get_metric_value(
        metrics,
        "node_memory_MemAvailable_bytes"
    )

    if total is None or available is None or total <= 0:
        return {}

    used = total - available

    return {
        "memory_total_bytes": total,
        "memory_available_bytes": available,
        "memory_used_bytes": used,
        "memory_percent": round((used / total) * 100, 2)
    }


# =====================================================
# LINUX DISK METRICS
# =====================================================

def collect_disk_metrics(metrics):

    size_samples = metrics.get(
        "node_filesystem_size_bytes", []
    )

    available_samples = metrics.get(
        "node_filesystem_avail_bytes", []
    )

    # Ignore virtual and temporary filesystems
    excluded_filesystems = {
        "proc", "sysfs", "devtmpfs", "devpts",
        "tmpfs", "cgroup", "cgroup2", "overlay",
        "squashfs", "ramfs"
    }

    disks = {}

    for size_sample in size_samples:

        labels = size_sample["labels"]

        mountpoint = labels.get("mountpoint")
        device = labels.get("device")
        filesystem = labels.get("fstype")

        total = size_sample["value"]

        if not mountpoint or not device or not filesystem:
            continue

        if filesystem in excluded_filesystems:
            continue

        if total <= 0:
            continue

        available_sample = next(
            (
                sample
                for sample in available_samples
                if sample["labels"].get("mountpoint") == mountpoint
                and sample["labels"].get("device") == device
                and sample["labels"].get("fstype") == filesystem
            ),
            None
        )

        if available_sample is None:
            continue

        available = available_sample["value"]

        used = total - available

        disks[mountpoint] = {
            "device": device,
            "filesystem": filesystem,
            "total_bytes": total,
            "available_bytes": available,
            "used_bytes": used,
            "used_percent": round(
                (used / total) * 100, 2
            )
        }

    return disks


# =====================================================
# LINUX CPU METRICS
# =====================================================

def collect_cpu_metrics(metrics):

    global previous_host_metrics

    cpu_samples = metrics.get(
        "node_cpu_seconds_total", []
    )

    current_cpu = {}

    for sample in cpu_samples:

        labels = sample["labels"]

        core = labels.get("cpu")
        mode = labels.get("mode")

        if core is None or mode is None:
            continue

        current_cpu[(core, mode)] = sample["value"]

    current_time = time.time()

    previous_cpu = previous_host_metrics.get("cpu")

    # Save current counters for the next measurement
    previous_host_metrics["cpu"] = current_cpu

    # First measurement: no previous counters available
    if previous_cpu is None:
        return None

    total_delta = 0
    idle_delta = 0

    for key, current_value in current_cpu.items():

        if key not in previous_cpu:
            continue

        delta = current_value - previous_cpu[key]

        if delta < 0:
            continue

        total_delta += delta

        if key[1] == "idle":
            idle_delta += delta

    if total_delta <= 0:
        return None

    cpu_percent = (
        (total_delta - idle_delta) / total_delta
    ) * 100

    return round(cpu_percent, 2)


# =====================================================
# LINUX NETWORK METRICS
# =====================================================

def collect_network_metrics(metrics):

    global previous_host_metrics

    received_samples = metrics.get(
        "node_network_receive_bytes_total", []
    )

    sent_samples = metrics.get(
        "node_network_transmit_bytes_total", []
    )

    current_network = {}

    # Collect received bytes per network interface
    for sample in received_samples:

        nic = sample["labels"].get("device")

        if nic:
            current_network.setdefault(nic, {})
            current_network[nic]["received"] = sample["value"]

    # Collect transmitted bytes per network interface
    for sample in sent_samples:

        nic = sample["labels"].get("device")

        if nic:
            current_network.setdefault(nic, {})
            current_network[nic]["sent"] = sample["value"]

    current_time = time.time()

    previous_network = previous_host_metrics.get("network")
    previous_time = previous_host_metrics.get("network_time")

    # Save current counters
    previous_host_metrics["network"] = current_network
    previous_host_metrics["network_time"] = current_time

    # First measurement: no rate available yet
    if previous_network is None or previous_time is None:
        return {}

    elapsed = current_time - previous_time

    if elapsed <= 0:
        return {}

    network = {}

    for nic, counters in current_network.items():

        old_counters = previous_network.get(nic)

        if old_counters is None:
            continue

        received_rate = None
        sent_rate = None

        if "received" in counters and "received" in old_counters:

            delta = counters["received"] - old_counters["received"]

            if delta >= 0:
                received_rate = round(delta / elapsed, 2)

        if "sent" in counters and "sent" in old_counters:

            delta = counters["sent"] - old_counters["sent"]

            if delta >= 0:
                sent_rate = round(delta / elapsed, 2)

        network[nic] = {
            "received_bytes_per_sec": received_rate,
            "sent_bytes_per_sec": sent_rate
        }

    return network


# =====================================================
# LINUX HOST METRICS COLLECTION
# =====================================================

def collect_linux_host_metrics(fluent):

    print("[INFO] Collecting Linux host metrics...")

    # Fetch metrics from Node Exporter
    metrics = fetch_linux_metrics()

    if not metrics:
        print("[WARNING] No Linux metrics received.")
        return

    # Collect each resource
    cpu_percent = collect_cpu_metrics(metrics)

    memory = collect_memory_metrics(metrics)

    disks = collect_disk_metrics(metrics)

    network = collect_network_metrics(metrics)

    # Build the final event
    record = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "event_id": str(uuid.uuid4()),
        "session_id": SESSION_ID,
        "project_id": PROJECT_NAME,
        "session_started_at": SESSION_STARTED_AT,
        "source": "linux_host",
        "component": "host",
        "metric_type": "host_resource_usage",
        "cpu_percent": cpu_percent,
        **memory,
        "disks": disks,
        "network": network
    }

    # Send event to Fluent Bit
    send_to_fluent(fluent, record)

    print("[INFO] Linux host metrics sent to Fluent Bit.")

# =====================================================
# DOCKER LOG TRANSMISSION
# =====================================================

def generate_log_event_id(container_id, docker_timestamp, log):
    """Deterministic ID for a Docker log record."""
    raw_id = f"{container_id}|{docker_timestamp}|{log}"
    return hashlib.sha256(raw_id.encode("utf-8")).hexdigest()


def parse_docker_log_line(raw_line):
    """
    Parse one line returned by Docker with timestamps=True.
    The Docker logs endpoint combines stdout and stderr, so the stream
    is intentionally named 'combined' rather than guessed.
    """
    if isinstance(raw_line, bytes):
        line = raw_line.decode("utf-8", errors="replace")
    else:
        line = str(raw_line)

    line = line.rstrip("\r")
    match = re.match(
        r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}"
        r"(?:\.\d{1,9})?(?:Z|[+-]\d{2}:\d{2})) (.*)$",
        line
    )

    if not match:
        return None, line

    return match.group(1), match.group(2)


def send_log(container_id, container_name, image, log, docker_timestamp):
    record = {
        "timestamp": docker_timestamp,
        "event_id": generate_log_event_id(
            container_id,
            docker_timestamp,
            log
        ),
        "session_id": SESSION_ID,
        "project_id": PROJECT_NAME,
        "session_started_at": SESSION_STARTED_AT,
        "source": "docker",
        "component": "container",
        "event_type": "container_log",
        "container_id": container_id,
        "container_name": container_name,
        "image": image,
        "stream": "combined",
        "log": log
    }

    sent = send_to_fluent(fluent_logs, record)

    # Advance only after Fluent Bit accepted the record.
    if sent:
        update_container_cursor(container_id, docker_timestamp)

    return sent


# =====================================================
# DOCKER CONTAINER LOG COLLECTION
# =====================================================

def collect_container_logs(container):
    container_id = container.id
    container_name = container.name
    cursor = initialize_container_cursor(container_id)

    while True:
        try:
            container.reload()

            if container.status != "running":
                print(f"[LOGS] Container stopped: {container_name}")
                return

            image = (
                container.image.tags[0]
                if container.image.tags
                else "unknown"
            )

            print(
                f"[LOGS] Reading Docker logs for {container_name} "
                f"from cursor {cursor}"
            )

            # First observation starts at now; reconnect uses persisted cursor.
            log_stream = container.logs(
                stdout=True,
                stderr=True,
                since=int(timestamp_to_ns(cursor) // 1_000_000_000),
                timestamps=True,
                follow=True,
                stream=True
            )

            pending = b""

            for chunk in log_stream:
                if not chunk:
                    continue

                if isinstance(chunk, str):
                    chunk = chunk.encode("utf-8", errors="replace")

                pending += chunk

                # Stream chunks are not guaranteed to end at line boundaries.
                while b"\n" in pending:
                    raw_line, pending = pending.split(b"\n", 1)
                    docker_timestamp, log_message = parse_docker_log_line(raw_line)

                    if docker_timestamp is None:
                        if log_message:
                            print(
                                f"[LOGS] Ignoring unparsed Docker log line "
                                f"from {container_name}: {log_message[:160]}"
                            )
                        continue

                    if not send_log(
                        container_id,
                        container_name,
                        image,
                        log_message,
                        docker_timestamp
                    ):
                        raise RuntimeError(
                            "Fluent Bit did not accept the log event"
                        )

                    if timestamp_to_ns(docker_timestamp) > timestamp_to_ns(cursor):
                        cursor = docker_timestamp

            # Process a final line if Docker closes without a trailing newline.
            if pending:
                docker_timestamp, log_message = parse_docker_log_line(pending)
                if docker_timestamp is not None:
                    if not send_log(
                        container_id,
                        container_name,
                        image,
                        log_message,
                        docker_timestamp
                    ):
                        raise RuntimeError(
                            "Fluent Bit did not accept the final log event"
                        )

                    if timestamp_to_ns(docker_timestamp) > timestamp_to_ns(cursor):
                        cursor = docker_timestamp

            container.reload()

            if container.status != "running":
                print(f"[LOGS] Container stopped: {container_name}")
                return

            print(
                f"[WARNING] Log stream ended for {container_name}; reconnecting..."
            )
            time.sleep(2)

        except docker.errors.NotFound:
            print(f"[LOGS] Container no longer exists: {container_name}")
            return

        except Exception as error:
            print(f"[ERROR] Log collection failed for {container_name}: {error}")
            time.sleep(3)


# =====================================================
# DOCKER CONTAINER METRICS
# =====================================================

def collect_container_metrics(container, fluent):

    global previous_cpu_stats

    try:
        # Retrieve container statistics from Docker
        stats = container.stats(stream=False)

        container_id = container.id
        container_name = container.name

        # -------------------------------------------------
        # CPU METRICS
        # -------------------------------------------------

        cpu_stats = stats.get("cpu_stats", {})
        cpu_usage = cpu_stats.get("cpu_usage", {})

        current_cpu = cpu_usage.get("total_usage")
        current_system = cpu_stats.get("system_cpu_usage")

        cpu_percent = None

        if current_cpu is not None and current_system is not None:

            previous = previous_cpu_stats.get(container_id)

            # Save current counters for the next measurement
            previous_cpu_stats[container_id] = {
                "cpu_usage": current_cpu,
                "system_cpu_usage": current_system
            }

            if previous is not None:

                cpu_delta = current_cpu - previous["cpu_usage"]

                system_delta = (
                    current_system - previous["system_cpu_usage"]
                )

                online_cpus = cpu_stats.get("online_cpus")

                if not online_cpus:
                    online_cpus = len(
                        cpu_usage.get("percpu_usage") or []
                    )
                
                if not online_cpus:
                    online_cpus = 1

                if (
                    cpu_delta >= 0
                    and system_delta > 0
                    and online_cpus > 0
                ):
                    cpu_percent = round(
                        (cpu_delta / system_delta)
                        * online_cpus
                        * 100,
                        2
                    )

        # -------------------------------------------------
        # MEMORY METRICS
        # -------------------------------------------------

        memory_stats = stats.get("memory_stats", {})

        memory_usage = memory_stats.get("usage", 0)
        memory_limit = memory_stats.get("limit", 0)

        memory_details = memory_stats.get("stats", {})

        # cgroup v2 uses inactive_file; cgroup v1 commonly uses cache
        memory_cache = memory_details.get(
            "total_inactive_file",
            memory_details.get(
                "inactive_file",
                memory_details.get("cache", 0)
            )
        )

        memory_used = max(0, memory_usage - memory_cache)

        memory_percent = None

        if memory_limit > 0:
            memory_percent = round(
                (memory_used / memory_limit) * 100,
                2
            )

        # -------------------------------------------------
        # BUILD EVENT
        # -------------------------------------------------

        record = {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "event_id": str(uuid.uuid4()),
            "session_id": SESSION_ID,
            "project_id": PROJECT_NAME,
            "session_started_at": SESSION_STARTED_AT,
            "source": "docker",
            "component": "container",
            "metric_type": "container_resource_usage",
            "container_id": container_id,
            "container_name": container_name,
            "cpu_percent": cpu_percent,
            "memory_usage_bytes": memory_used,
            "memory_raw_usage_bytes": memory_usage,
            "memory_limit_bytes": memory_limit,
            "memory_percent": memory_percent
        }

        # Send metrics to Fluent Bit
        send_to_fluent(fluent, record)

        print(
            f"[METRICS] Container metrics sent: {container_name}"
        )

    except Exception as error:
        print(
            f"[ERROR] Unable to collect metrics for "
            f"{container.name}: {error}"
        )

# =====================================================
# LOG WORKER MANAGEMENT
# =====================================================

def start_log_worker(container):

    container_id = container.id

    with workers_lock:

        existing_worker = workers.get(container_id)

        # Avoid starting duplicate workers
        if existing_worker and existing_worker.is_alive():
            return

        worker = threading.Thread(
            target=collect_container_logs,
            args=(container,),
            daemon=True
        )

        workers[container_id] = worker

        worker.start()

        print(
            f"[WORKER] Log worker started for "
            f"{container.name}"
        )



# =====================================================
# PROJECT CONTAINER SCANNING
# =====================================================

def scan_project_containers(client, fluent):

    global last_container_metrics

    try:
        containers = client.containers.list(
            filters={
                "label": f"com.docker.compose.project={PROJECT_NAME}"
            }
        )

        current_time = time.time()

        active_container_ids = set()

        for container in containers:

            if container.name in EXCLUDED_CONTAINERS:
                continue

            container_id = container.id

            active_container_ids.add(container_id)

            # 1. Start continuous log collection
            start_log_worker(container)

            # 2. Collect container metrics periodically
            last_collection = last_container_metrics.get(
                container_id,
                0
            )

            if (
                current_time - last_collection
                >= METRICS_INTERVAL
            ):

                collect_container_metrics(
                    container,
                    fluent
                )

                last_container_metrics[container_id] = current_time

        # 3. Remove data for containers no longer running
        stopped_containers = (
            set(last_container_metrics.keys())
            - active_container_ids
        )

        for container_id in stopped_containers:
            last_container_metrics.pop(container_id, None)
            previous_cpu_stats.pop(container_id, None)

        # 4. Clean up finished log workers
        with workers_lock:

            dead_workers = [
                container_id
                for container_id, worker in workers.items()
                if not worker.is_alive()
            ]

            for container_id in dead_workers:
                del workers[container_id]

    except Exception as error:
        print(
            f"[ERROR] Unable to scan project containers: {error}"
        )

# =====================================================
# MAIN APPLICATION
# =====================================================

def main():

    print("=" * 55)
    print("       INTELLIOPS LINUX COLLECTOR")
    print("=" * 55)

    print(f"[INFO] Monitoring project: {PROJECT_NAME}")
    # Load saved cursors before starting collection
    load_state()
    save_state()
    # Connect to Docker Engine
    try:
        client = docker.DockerClient(
            base_url=DOCKER_SOCKET
        )

        client.ping()

        print("[INFO] Connected to Docker Engine.")

    except Exception as error:
        print(f"[FATAL] Docker connection failed: {error}")
        return

    # Initial collection timers
    last_host_metrics = 0

    print("[INFO] Collector started.")

    try:

        while True:

            current_time = time.time()

            # 1. Scan client containers
            scan_project_containers(
                client,
                fluent_metrics
            )

            # 2. Collect Linux host metrics periodically
            if (
                current_time - last_host_metrics
                >= HOST_METRICS_INTERVAL
            ):

                collect_linux_host_metrics(
                    fluent_metrics
                )

                last_host_metrics = current_time

            # 3. Wait before next scan
            time.sleep(SCAN_INTERVAL)

    except KeyboardInterrupt:

        print("[INFO] Collector stopping...")

    finally:

        client.close()

        print("[INFO] Collector stopped.")


# =====================================================
# APPLICATION ENTRY POINT
# =====================================================

if __name__ == "__main__":
    main()
