import os
import shutil
import signal
import subprocess
import time
from collections.abc import Iterator
from contextlib import suppress
from pathlib import Path

import pytest

STARTUP_TIMEOUT = 300
SHUTDOWN_TIMEOUT = 10


def _stop_cluster(process: subprocess.Popen[bytes]) -> None:
    if os.name == "posix":
        with suppress(ProcessLookupError):
            os.killpg(process.pid, signal.SIGTERM)
        deadline = time.monotonic() + SHUTDOWN_TIMEOUT
        while time.monotonic() < deadline:
            process.poll()  # Reap Maven while waiting for the Java process to exit.
            try:
                os.killpg(process.pid, 0)
            except ProcessLookupError:
                break
            except PermissionError:
                # macOS can reject the group probe while the subprocess exits.
                if process.poll() is not None:
                    break
            time.sleep(0.05)
        else:
            with suppress(ProcessLookupError):
                os.killpg(process.pid, signal.SIGKILL)
    else:
        if os.name == "nt":
            # Maven launches Java as a separate process.
            with suppress(OSError, subprocess.TimeoutExpired):
                subprocess.run(
                    ["taskkill", "/PID", str(process.pid), "/T", "/F"],
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=SHUTDOWN_TIMEOUT,
                    check=False,
                )
        process.kill()
    process.wait()


@pytest.fixture(scope="session")
def miniyarn(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    maven = shutil.which("mvn")
    if maven is None:
        pytest.fail("MiniYARN requires Maven (mvn) and Java on PATH", pytrace=False)

    harness = Path(__file__).resolve().parents[2] / "rust/yarn-native/miniyarn"
    work_dir = tmp_path_factory.mktemp("miniyarn")
    shutil.copy2(harness / "pom.xml", work_dir / "pom.xml")
    shutil.copytree(harness / "src", work_dir / "src")

    log_path = work_dir / "miniyarn.log"
    with log_path.open("wb") as log:
        process = subprocess.Popen(
            [
                maven,
                "--quiet",
                "compile",
                "exec:exec",
                "-Dexec.args=-cp %classpath main.Main",
            ],
            cwd=work_dir,
            env={**os.environ, "YARN_NATIVE_TEST_DIR": str(work_dir)},
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=os.name == "posix",
        )

    try:
        address = ""
        deadline = time.monotonic() + STARTUP_TIMEOUT
        with log_path.open("rb") as log:
            while time.monotonic() < deadline:
                line = log.readline()
                if line.endswith(b"\n"):
                    if line.startswith(b"READY\t"):
                        address = line.removeprefix(b"READY\t").strip().decode("utf-8")
                        break
                    continue
                # The process may still be writing this line.
                log.seek(-len(line), os.SEEK_CUR)
                if process.poll() is not None:
                    break
                time.sleep(0.05)

        if not address:
            output = log_path.read_text(encoding="utf-8", errors="replace")[-4000:]
            pytest.fail(
                f"MiniYARN failed to report its ResourceManager address. "
                f"See {log_path}\n{output}",
                pytrace=False,
            )
        yield address
    finally:
        _stop_cluster(process)
