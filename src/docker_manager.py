"""Минимальный клиент Docker Engine API для запуска новых экземпляров приложения.

Используется unix-сокет /var/run/docker.sock, поэтому контейнеру приложения
нужен смонтированный docker-сокет (см. docker-compose.yaml). Дополнительные
Python-зависимости не требуются.
"""

import http.client
import json
import logging
import os
import socket
from urllib.parse import quote

logger = logging.getLogger(__name__)

DOCKER_SOCKET = os.environ.get("DOCKER_SOCKET", "/var/run/docker.sock")
APP_CONTAINER_PORT = "8000/tcp"


class DockerAPIError(RuntimeError):
    def __init__(self, status: int, detail: str):
        super().__init__(f"Docker API вернул {status}: {detail}")
        self.status = status
        self.detail = detail


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 15.0):
        super().__init__("localhost", timeout=timeout)
        self.socket_path = socket_path

    def connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.timeout)
        try:
            sock.connect(self.socket_path)
        except Exception:
            sock.close()
            raise
        self.sock = sock


def _request(method: str, path: str, payload: dict | None = None) -> dict:
    connection = _UnixHTTPConnection(DOCKER_SOCKET)
    try:
        body = json.dumps(payload).encode("utf-8") if payload is not None else None
        connection.request(
            method,
            path,
            body=body,
            headers={
                "Content-Type": "application/json",
                "Connection": "close",
            },
        )
        response = connection.getresponse()
        raw = response.read()
        if response.status >= 400:
            raise DockerAPIError(
                response.status,
                raw.decode("utf-8", errors="replace"),
            )
        return json.loads(raw) if raw else {}
    finally:
        connection.close()


def _inspect_container(reference: str) -> dict | None:
    try:
        return _request("GET", f"/containers/{quote(reference, safe='')}/json")
    except DockerAPIError as e:
        if e.status == 404:
            return None
        raise


def _self_container() -> dict:
    candidates = [
        os.environ.get("HOSTNAME"),
        socket.gethostname(),
    ]
    for candidate in candidates:
        if not candidate:
            continue
        info = _inspect_container(candidate)
        if info is not None:
            return info
    raise RuntimeError(
        "Не удалось определить текущий контейнер через Docker API "
        f"({DOCKER_SOCKET})"
    )


def _runtime_settings() -> tuple[str, str | None, dict]:
    info = _self_container()

    image = os.environ.get("APP_IMAGE") or info.get("Config", {}).get("Image")
    if not image:
        image = info.get("Image")
    if not image:
        raise RuntimeError("Не удалось определить образ текущего контейнера")

    configured_network = os.environ.get("APP_DOCKER_NETWORK")
    networks = info.get("NetworkSettings", {}).get("Networks", {}) or {}
    network = configured_network or (next(iter(networks), None))

    return image, network, info


def _container_env(self_info: dict, overrides: dict) -> list[str]:
    env: dict[str, str] = {}
    for item in self_info.get("Config", {}).get("Env", []) or []:
        if "=" not in item:
            continue
        key, value = item.split("=", 1)
        env[key] = value

    # HOSTNAME выставляет сам Docker, остальные значения задаём явно.
    env.pop("HOSTNAME", None)
    env.update(overrides)
    return [f"{key}={value}" for key, value in env.items()]


def _container_details(container_id: str, name: str) -> dict:
    info = _inspect_container(container_id) or {}
    ports = info.get("NetworkSettings", {}).get("Ports", {}) or {}
    bindings = ports.get(APP_CONTAINER_PORT) or []
    host_port = None
    for binding in bindings:
        if binding and binding.get("HostPort"):
            try:
                host_port = int(binding["HostPort"])
            except (TypeError, ValueError):
                host_port = None
            break

    result = {
        "id": info.get("Id", container_id),
        "name": name,
        "image": info.get("Config", {}).get("Image"),
        "status": info.get("State", {}).get("Status"),
        "host_port": host_port,
    }
    if host_port is not None:
        result["url"] = f"http://localhost:{host_port}"
    return result


def create_app_container(name: str, env: dict | None = None) -> dict:
    """Создаёт и запускает новый контейнер приложения.

    Образ, сеть и переменные окружения наследуются от текущего контейнера.
    Порт 8000/tcp публикуется на случайный свободный порт хоста, чтобы новый
    узел можно было проверить напрямую.
    """
    image, network, self_info = _runtime_settings()

    existing = _inspect_container(name)
    if existing is not None:
        if not existing.get("State", {}).get("Running"):
            _request("POST", f"/containers/{quote(name, safe='')}/start")
        logger.info("Контейнер %s уже существует, используется он", name)
        return _container_details(existing.get("Id", name), name)

    config_env = dict(env or {})
    host_config = {
        "PublishAllPorts": True,
        "RestartPolicy": {"Name": "unless-stopped"},
    }
    if network:
        host_config["NetworkMode"] = network

    # Даём новому узлу тот же доступ к Docker API, чтобы он тоже мог
    # создавать контейнеры, если его выберут для этого.
    if os.path.exists(DOCKER_SOCKET):
        host_config["Binds"] = [f"{DOCKER_SOCKET}:{DOCKER_SOCKET}"]

    payload = {
        "Image": image,
        "Hostname": name,
        "Env": _container_env(self_info, config_env),
        "ExposedPorts": {APP_CONTAINER_PORT: {}},
        "HostConfig": host_config,
    }

    created = _request(
        "POST",
        f"/containers/create?name={quote(name, safe='')}",
        payload,
    )
    container_id = created.get("Id")
    if not container_id:
        raise RuntimeError(f"Docker не вернул ID контейнера для {name}")

    _request("POST", f"/containers/{container_id}/start")
    logger.info(
        "Создан контейнер %s (%s), образ=%s, сеть=%s",
        name,
        container_id,
        image,
        network,
    )
    return _container_details(container_id, name)
