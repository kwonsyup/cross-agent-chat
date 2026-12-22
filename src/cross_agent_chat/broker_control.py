"""The launchd broker: health, start, stop and stale processes."""

from __future__ import annotations

import hashlib
import os
import re
import shlex
import signal
import socket
import subprocess
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Final

from cross_agent_chat import __version__
from cross_agent_chat.config_files import SettingsError
from cross_agent_chat.install_state import LAUNCH_AGENT_LABEL, InstallState
from cross_agent_chat.provider_config import SERVER_NAME
from cross_agent_chat.tailnet import LOCAL_BROKER_HOST, LOCAL_BROKER_PORT

BROKER_HEALTH_ATTEMPTS: Final = 300


BROKER_HEALTH_INTERVAL_SECONDS: Final = 0.25


BROKER_HEALTH_WAIT_SECONDS: Final = 75.0


BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS: Final = 10.0


@dataclass(frozen=True, slots=True)
class BrokerService:
    pid: int
    program: Path


def _process_identity_digest(pid: int) -> str | None:
    result = subprocess.run(
        ["/bin/ps", "-ww", "-p", str(pid), "-o", "lstart=", "-o", "command="],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=5.0,
        check=False,
    )
    if result.returncode != 0 or not result.stdout:
        return None
    payload = result.stdout.encode() if isinstance(result.stdout, str) else result.stdout
    return hashlib.sha256(payload).hexdigest()


class BrokerControl(InstallState):
    """The launchd broker: health, start, stop and stale processes."""

    def _broker_service(self, *, timeout: float = 5.0) -> BrokerService | None:
        service = f"gui/{os.getuid()}/{LAUNCH_AGENT_LABEL}"
        try:
            result = subprocess.run(
                ["launchctl", "print", service],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=timeout,
                check=False,
            )
        except (OSError, subprocess.SubprocessError) as error:
            raise SettingsError("could not determine previous broker state") from error
        if result.returncode != 0:
            return None
        state = re.search(r"^\s*state = (?P<state>\S+)\s*$", result.stdout, re.MULTILINE)
        pid = re.search(r"^\s*pid = (?P<pid>[0-9]+)\s*$", result.stdout, re.MULTILINE)
        program = re.search(r"^\s*program = (?P<program>.+?)\s*$", result.stdout, re.MULTILINE)
        if state is None or state.group("state") != "running" or pid is None or program is None:
            return None
        return BrokerService(pid=int(pid.group("pid")), program=Path(program.group("program")))

    def broker_is_loaded(self) -> bool:
        service = f"gui/{os.getuid()}/{LAUNCH_AGENT_LABEL}"
        try:
            return (
                subprocess.run(
                    ["launchctl", "print", service],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                    check=False,
                ).returncode
                == 0
            )
        except (OSError, subprocess.SubprocessError) as error:
            raise SettingsError("could not determine previous broker state") from error

    def broker_is_healthy(self, *, timeout: float = BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS) -> bool:
        deadline = time.monotonic() + timeout
        try:
            service = self._broker_service(timeout=min(5.0, timeout))
        except SettingsError:
            return False
        if service is None or service.program != self.executable:
            return False
        try:
            from cross_agent_chat.wire import request_tailnet

            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            response = request_tailnet(
                LOCAL_BROKER_HOST,
                {"schema_version": 1, "operation": "health"},
                port=LOCAL_BROKER_PORT,
                timeout=min(BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS, remaining),
            )
        except RuntimeError:
            return False
        pid = response.get("pid")
        version = response.get("version")
        module_path = response.get("module_path")
        if (
            response.get("schema_version") != 1
            or response.get("status") != "READY"
            or not isinstance(pid, int)
            or isinstance(pid, bool)
            or pid != service.pid
            or version != __version__
            or not isinstance(module_path, str)
        ):
            return False
        try:
            runtime = self.executable.resolve(strict=True).parent.parent
            module = Path(module_path).resolve(strict=True)
        except OSError:
            return False
        return module.is_relative_to(runtime)

    def _local_broker_listener_pid(self, *, timeout: float = 5.0) -> int | None:
        result = subprocess.run(
            ["/usr/sbin/lsof", "-nP", "-t", f"-iTCP:{LOCAL_BROKER_PORT}", "-sTCP:LISTEN"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
        raw_pids = [line.strip() for line in result.stdout.splitlines() if line.strip()]
        if result.returncode != 0 or len(raw_pids) != 1 or not raw_pids[0].isdigit():
            return None
        return int(raw_pids[0])

    def _previous_broker_is_healthy(self, *, deadline: float | None = None) -> bool:
        health_deadline = (
            deadline if deadline is not None else time.monotonic() + BROKER_HEALTH_WAIT_SECONDS
        )
        try:
            remaining = health_deadline - time.monotonic()
            if remaining <= 0:
                return False
            service = self._broker_service(timeout=min(5.0, remaining))
            remaining = health_deadline - time.monotonic()
            if (
                service is None
                or remaining <= 0
                or self._local_broker_listener_pid(timeout=min(5.0, remaining)) != service.pid
            ):
                return False
            from cross_agent_chat.wire import request_tailnet

            remaining = health_deadline - time.monotonic()
            if remaining <= 0:
                return False
            response = request_tailnet(
                LOCAL_BROKER_HOST,
                {"schema_version": 1, "operation": "health"},
                port=LOCAL_BROKER_PORT,
                timeout=min(BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS, remaining),
            )
        except (OSError, RuntimeError, SettingsError, subprocess.SubprocessError):
            return False
        if response.get("schema_version") != 1 or response.get("status") != "READY":
            return False
        identity_fields = ("pid", "version", "module_path")
        if not any(field in response for field in identity_fields):
            return True
        pid = response.get("pid")
        version = response.get("version")
        module_path = response.get("module_path")
        if (
            not isinstance(pid, int)
            or isinstance(pid, bool)
            or pid != service.pid
            or not isinstance(version, str)
            or not version
            or not isinstance(module_path, str)
        ):
            return False
        try:
            runtime = service.program.resolve(strict=True).parent.parent
            module = Path(module_path).resolve(strict=True)
            remaining = health_deadline - time.monotonic()
            if remaining <= 0:
                return False
            reported = subprocess.run(
                [str(service.program), "--version"],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=min(5.0, remaining),
                check=False,
            )
        except (OSError, subprocess.SubprocessError):
            return False
        return (
            module.is_relative_to(runtime)
            and reported.returncode == 0
            and reported.stdout.strip() == f"{SERVER_NAME} {version}"
        )

    def _wait_for_previous_broker_health(self) -> bool:
        deadline = time.monotonic() + BROKER_HEALTH_WAIT_SECONDS
        for attempt in range(BROKER_HEALTH_ATTEMPTS):
            if self._previous_broker_is_healthy(deadline=deadline):
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if attempt < BROKER_HEALTH_ATTEMPTS - 1:
                time.sleep(min(BROKER_HEALTH_INTERVAL_SECONDS, remaining))
        return False

    def _wait_for_broker_health(self, check: Callable[[float], bool] | None = None) -> bool:
        health_check = check or (lambda timeout: self.broker_is_healthy(timeout=timeout))
        deadline = time.monotonic() + BROKER_HEALTH_WAIT_SECONDS
        for attempt in range(BROKER_HEALTH_ATTEMPTS):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if health_check(min(BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS, remaining)):
                return True
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            if attempt < BROKER_HEALTH_ATTEMPTS - 1:
                time.sleep(min(BROKER_HEALTH_INTERVAL_SECONDS, remaining))
        return False

    def verify(self, *, timeout: float = BROKER_HEALTH_REQUEST_TIMEOUT_SECONDS) -> bool:
        return self.verify_configuration() and self.broker_is_healthy(timeout=timeout)

    def _broker_port_is_available(self) -> bool:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind((LOCAL_BROKER_HOST, LOCAL_BROKER_PORT))
            listener.listen(1)
            readback = subprocess.run(
                [
                    "/usr/sbin/lsof",
                    "-nP",
                    f"-iTCP:{LOCAL_BROKER_PORT}",
                    "-sTCP:LISTEN",
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=5.0,
                check=False,
            )
            rows = [line.split() for line in readback.stdout.splitlines()[1:] if line.split()]
            return (
                readback.returncode == 0
                and len(rows) == 1
                and len(rows[0]) > 1
                and rows[0][1] == str(os.getpid())
            )
        except (OSError, subprocess.SubprocessError):
            return False
        finally:
            listener.close()

    def _wait_for_broker_port_release(self) -> bool:
        for attempt in range(20):
            if self._broker_port_is_available():
                return True
            if attempt < 19:
                time.sleep(0.1)
        return False

    def _require_broker_released(self, message: str) -> None:
        if self._broker_port_is_available():
            return
        raise SettingsError(message)

    def _stop_owned_orphan_broker(self) -> None:
        try:
            self._stop_owned_orphan_broker_checked()
        except (OSError, subprocess.SubprocessError):
            self._require_broker_released("local broker port is occupied by an unverified process")

    def _stop_owned_orphan_broker_checked(self) -> None:
        if self._broker_port_is_available():
            return
        listener = subprocess.run(
            ["/usr/sbin/lsof", "-nP", "-t", f"-iTCP:{LOCAL_BROKER_PORT}", "-sTCP:LISTEN"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        raw_pids = [line.strip() for line in listener.stdout.splitlines() if line.strip()]
        if listener.returncode != 0 or len(raw_pids) != 1 or not raw_pids[0].isdigit():
            self._require_broker_released("local broker port is occupied by an unverified process")
            return
        pid = int(raw_pids[0])
        process_identity = _process_identity_digest(pid)
        if process_identity is None:
            self._require_broker_released("local broker port is occupied by an unverified process")
            return
        uid = subprocess.run(
            ["/bin/ps", "-p", str(pid), "-o", "uid="],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        command = subprocess.run(
            ["/bin/ps", "-ww", "-p", str(pid), "-o", "command="],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        try:
            tokens = shlex.split(command.stdout.strip())
            broker_index = tokens.index("_broker")
            broker_executable = Path(tokens[broker_index - 1])
        except (ValueError, IndexError):
            self._require_broker_released("local broker port is occupied by an unverified process")
            return
        try:
            resolved_executable = broker_executable.resolve(strict=True)
        except OSError:
            self._require_broker_released("local broker port is occupied by an unverified process")
            return
        if (
            uid.returncode != 0
            or uid.stdout.strip() != str(os.getuid())
            or command.returncode != 0
            or broker_index == 0
            or broker_executable.name != SERVER_NAME
            or not broker_executable.is_absolute()
            or not resolved_executable.is_relative_to(self.home)
        ):
            self._require_broker_released("local broker port is occupied by an unverified process")
            return
        version = subprocess.run(
            [str(resolved_executable), "--version"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        if (
            version.returncode != 0
            or re.fullmatch(rf"{re.escape(SERVER_NAME)} [0-9]+\.[0-9]+\.[0-9]+\s*", version.stdout)
            is None
        ):
            self._require_broker_released("local broker port is occupied by an unverified process")
            return
        if (
            self._local_broker_listener_pid() != pid
            or _process_identity_digest(pid) != process_identity
        ):
            self._require_broker_released("local broker process changed before termination")
            return
        try:
            os.kill(pid, signal.SIGTERM)
        except ProcessLookupError:
            self._require_broker_released("local broker process changed before termination")
            return
        if not self._wait_for_broker_port_release():
            raise SettingsError("owned predecessor broker did not stop")

    def _stop_broker(self) -> None:
        self._bootout()
        if not self._wait_for_broker_port_release():
            self._stop_owned_orphan_broker()

    def activate(self) -> None:
        domain = f"gui/{os.getuid()}"
        service = f"{domain}/{LAUNCH_AGENT_LABEL}"
        loaded = (
            subprocess.run(
                ["launchctl", "print", service],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=5.0,
                check=False,
            ).returncode
            == 0
        )
        if loaded:
            self._stop_broker()
        elif not self._wait_for_broker_port_release():
            self._stop_owned_orphan_broker()
        started = subprocess.run(
            ["launchctl", "bootstrap", domain, str(self.launch_agent)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        if started.returncode != 0:
            time.sleep(0.25)
            started = subprocess.run(
                ["launchctl", "bootstrap", domain, str(self.launch_agent)],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                text=True,
                timeout=10.0,
                check=False,
            )
        if started.returncode != 0:
            raise SettingsError("could not start the background broker")

    def _bootout(self) -> None:
        domain = f"gui/{os.getuid()}"
        service = f"{domain}/{LAUNCH_AGENT_LABEL}"
        existing = subprocess.run(
            ["launchctl", "print", service],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=5.0,
            check=False,
        )
        if existing.returncode != 0:
            return
        stopped = subprocess.run(
            ["launchctl", "bootout", f"{domain}/{LAUNCH_AGENT_LABEL}"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=10.0,
            check=False,
        )
        if stopped.returncode != 0:
            raise SettingsError("could not stop the background broker")
        for attempt in range(20):
            removed = (
                subprocess.run(
                    ["launchctl", "print", service],
                    stdin=subprocess.DEVNULL,
                    capture_output=True,
                    text=True,
                    timeout=5.0,
                    check=False,
                ).returncode
                != 0
            )
            if removed:
                return
            if attempt < 19:
                time.sleep(0.1)
        raise SettingsError("could not stop the background broker")

    def _stop_couriers(self) -> None:
        if not self.state.exists():
            return
        from cross_agent_chat.couriers import shutdown_couriers

        shutdown_couriers(self.state)
