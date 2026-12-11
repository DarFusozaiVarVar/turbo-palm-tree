# The code intended on completion of task 3
import json
import logging
import os
import threading
from datetime import datetime, timezone
from urllib.parse import urlparse

import grpc
from dotenv import dotenv_values
from etcd.api.etcdserverpb import rpc_pb2, rpc_pb2_grpc

# Постоянный реестр всех когда-либо запущенных экземпляров приложения.
APP_NODES_PREFIX = "/services/blogapp/nodes/"
# Реестр активных экземпляров. Ключи здесь живут только пока жива etcd-аренда (lease).
APP_INSTANCES_PREFIX = "/services/blogapp/instances/"

DEFAULT_INSTANCE_TTL = 10


def _prefix_range_end(prefix: str) -> bytes:
    """Возвращает конец диапазона для выборки всех ключей с заданным префиксом."""
    end = bytearray(prefix.encode("utf-8"))
    for i in range(len(end) - 1, -1, -1):
        if end[i] < 0xFF:
            end[i] += 1
            return bytes(end[: i + 1])
    return b"\x00"


class ETCD_CLUSTER:
    logger = logging.getLogger(__name__)

    def __init__(self, cluster):
        base_dir = os.path.dirname(os.path.abspath(__file__))
        dotenv_path = os.path.join(base_dir, ".env.secrets")
        config = dotenv_values(dotenv_path)

        log_path = config.get("LOG_PATH")
        if not log_path:
            raise RuntimeError(f"LOG_PATH is not set in {dotenv_path}")
        if not os.path.isabs(log_path):
            log_path = os.path.join(base_dir, log_path)
        os.makedirs(os.path.dirname(log_path), exist_ok=True)

        self.LOG_PATH = log_path
        self.CONFIG_PATH = config.get("CONFIG_PATH")
        self.ETCD_NODES = list(cluster)

        # Heartbeat-потоки активных экземпляров приложения.
        self._heartbeat_lock = threading.Lock()
        self._heartbeat_stop: dict[str, threading.Event] = {}
        self._heartbeat_threads: dict[str, threading.Thread] = {}

        if not self.logger.handlers:
            handler = logging.FileHandler(log_path, encoding="utf-8")
            handler.setFormatter(logging.Formatter(
                "%(asctime)s [%(name)s] %(levelname)s: %(message)s"
            ))
            self.logger.addHandler(handler)

    @property
    def LOG_PATH(self):
        return self._LOG_PATH
    @LOG_PATH.setter
    def LOG_PATH(self, value):
        self._LOG_PATH = value
    @property
    def CONFIG_PATH(self):
        return self._CONFIG_PATH
    @CONFIG_PATH.setter
    def CONFIG_PATH(self, value):
        self._CONFIG_PATH = value
    @property
    def ETCD_NODES(self):
        return self._ETCD_NODES
    @ETCD_NODES.setter
    def ETCD_NODES(self, value):
        self._ETCD_NODES = value

    def etcd_member_list(self) -> dict:
        last_error = None
        for endpoint in self.ETCD_NODES:
            try:
                channel = grpc.insecure_channel(endpoint)
                cluster = rpc_pb2_grpc.ClusterStub(channel)
                try:
                    req = rpc_pb2.MemberListRequest()
                    resp = cluster.MemberList(req, timeout=2)
                    return {
                            "members": [
                                {
                                    "id": m.ID,
                                    "name": m.name,
                                    "peer_urls": list(m.peerURLs),
                                    "client_urls": list(m.clientURLs),
                                    "is_learner": m.isLearner,
                                }
                                for m in resp.members
                            ]
                    }
                finally:
                    channel.close()
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"MemberList через {endpoint} не удался: {e.details()}")
                continue
        raise last_error

    def etcd_member_list_active(self):
        members = self.etcd_member_list()["members"]

        # Probe every registered member by its client URL. Iterating only the
        # static ETCD_NODES hides dynamically added nodes (e.g. etcd-node).
        endpoints = []
        for member in members:
            for client_url in member["client_urls"]:
                parsed = urlparse(client_url)
                if not parsed.hostname or not parsed.port:
                    continue
                endpoint = f"{parsed.hostname}:{parsed.port}"
                if endpoint not in endpoints:
                    endpoints.append(endpoint)

        active = []
        for endpoint in endpoints:
            try:
                channel = grpc.insecure_channel(endpoint)
                try:
                    maintenance = rpc_pb2_grpc.MaintenanceStub(channel)
                    status = maintenance.Status(rpc_pb2.StatusRequest(), timeout=1)

                    active.append({
                        "endpoint": endpoint,
                        "id": status.header.member_id,
                        "raft_term": status.header.raft_term,
                        "revision": status.header.revision,
                        "leader": status.leader,
                        "db_size": status.dbSize,
                        "is_learner": status.isLearner,
                        "errors": list(status.errors),
                    })
                finally:
                    channel.close()
            except grpc.RpcError as e:
                self.logger.warning(f"MemberList через {endpoint} не удался: {e.details()}")
                continue

        return {
            "total_registered": len(members),
            "active_count": len(active),
            "active_nodes": active,
        }

    def etcd_member_add(self, peer_url: str, is_learner: bool = True) -> dict:
        last_error = None
        for endpoint in self.ETCD_NODES:
            try:
                channel = grpc.insecure_channel(endpoint)
                cluster = rpc_pb2_grpc.ClusterStub(channel)
                try:
                    req = rpc_pb2.MemberAddRequest()
                    req.peerURLs.extend([peer_url])
                    req.isLearner = is_learner
                    resp = cluster.MemberAdd(req, timeout=2)
                    return {
                        "id": resp.member.ID,
                        "name": resp.member.name,
                        "peer_urls": list(resp.member.peerURLs),
                        "is_learner": resp.member.isLearner,
                    }
                finally:
                    channel.close()
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"MemberAdd через {endpoint} не удался: {e.details()}")
                continue
        raise last_error

    def etcd_put(self, key: str, value: dict, lease_id: int | None = None) -> dict:
        """Записывает JSON-значение по ключу в etcd.

        lease_id != None привязывает ключ к аренде: когда аренда истекает,
        etcd сам удаляет ключ.
        """
        last_error = None
        for endpoint in self.ETCD_NODES:
            try:
                channel = grpc.insecure_channel(endpoint)
                kv = rpc_pb2_grpc.KVStub(channel)
                try:
                    req = rpc_pb2.PutRequest(
                        key=key.encode("utf-8"),
                        value=json.dumps(value, ensure_ascii=False).encode("utf-8"),
                        lease=lease_id or 0,
                    )
                    resp = kv.Put(req, timeout=2)
                    return {"key": key, "revision": resp.header.revision}
                finally:
                    channel.close()
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"Put через {endpoint} не удался: {e.details()}")
                continue
        raise last_error

    def etcd_get(self, key: str) -> dict | None:
        """Возвращает JSON-значение по точному ключу или None, если ключа нет."""
        last_error = None
        for endpoint in self.ETCD_NODES:
            try:
                channel = grpc.insecure_channel(endpoint)
                kv = rpc_pb2_grpc.KVStub(channel)
                try:
                    req = rpc_pb2.RangeRequest(key=key.encode("utf-8"))
                    resp = kv.Range(req, timeout=2)
                    if not resp.kvs:
                        return None
                    item = resp.kvs[0]
                    try:
                        return json.loads(item.value.decode("utf-8"))
                    except (UnicodeDecodeError, json.JSONDecodeError):
                        self.logger.warning(
                            f"Некорректное значение ключа {item.key!r}"
                        )
                        return None
                finally:
                    channel.close()
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"Range через {endpoint} не удался: {e.details()}")
                continue
        raise last_error

    def etcd_get_prefix_entries(self, prefix: str) -> list:
        """Возвращает пары ключ/значение вместе с ID аренды для префикса."""
        last_error = None
        for endpoint in self.ETCD_NODES:
            try:
                channel = grpc.insecure_channel(endpoint)
                kv = rpc_pb2_grpc.KVStub(channel)
                try:
                    req = rpc_pb2.RangeRequest(
                        key=prefix.encode("utf-8"),
                        range_end=_prefix_range_end(prefix),
                    )
                    resp = kv.Range(req, timeout=2)
                    entries = []
                    for item in resp.kvs:
                        try:
                            value = json.loads(item.value.decode("utf-8"))
                        except (UnicodeDecodeError, json.JSONDecodeError):
                            self.logger.warning(
                                f"Пропущено некорректное значение ключа {item.key!r}"
                            )
                            continue
                        entries.append({
                            "key": item.key.decode("utf-8"),
                            "value": value,
                            "lease": item.lease,
                        })
                    return entries
                finally:
                    channel.close()
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"Range через {endpoint} не удался: {e.details()}")
                continue
        raise last_error

    def etcd_get_prefix(self, prefix: str) -> list:
        """Возвращает все JSON-значения, ключи которых начинаются с prefix."""
        return [entry["value"] for entry in self.etcd_get_prefix_entries(prefix)]

    def etcd_delete(self, key: str) -> dict:
        """Удаляет ключ из etcd."""
        last_error = None
        for endpoint in self.ETCD_NODES:
            try:
                channel = grpc.insecure_channel(endpoint)
                kv = rpc_pb2_grpc.KVStub(channel)
                try:
                    req = rpc_pb2.DeleteRangeRequest(key=key.encode("utf-8"))
                    resp = kv.DeleteRange(req, timeout=2)
                    return {"key": key, "deleted": resp.deleted}
                finally:
                    channel.close()
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"DeleteRange через {endpoint} не удался: {e.details()}")
                continue
        raise last_error

    def etcd_lease_grant(self, ttl: int) -> int:
        """Создаёт etcd-аренду с заданным TTL и возвращает её ID."""
        last_error = None
        for endpoint in self.ETCD_NODES:
            channel = None
            try:
                channel = grpc.insecure_channel(endpoint)
                lease = rpc_pb2_grpc.LeaseStub(channel)
                resp = lease.LeaseGrant(
                    rpc_pb2.LeaseGrantRequest(TTL=ttl),
                    timeout=2,
                )
                if resp.error:
                    raise RuntimeError(f"LeaseGrant через {endpoint}: {resp.error}")
                if not resp.ID:
                    raise RuntimeError(f"LeaseGrant через {endpoint} вернул пустой ID")
                return resp.ID
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"LeaseGrant через {endpoint} не удался: {e.details()}")
                continue
            finally:
                if channel is not None:
                    channel.close()
        if last_error is not None:
            raise last_error
        raise RuntimeError("Не удалось создать etcd-аренду ни на одном узле")

    def etcd_lease_keepalive(self, lease_id: int) -> int:
        """Продлевает аренду и возвращает оставшийся TTL.

        Возвращает 0, если аренда уже истекла/не существует.
        """
        last_error = None
        for endpoint in self.ETCD_NODES:
            channel = None
            try:
                channel = grpc.insecure_channel(endpoint)
                lease = rpc_pb2_grpc.LeaseStub(channel)
                responses = lease.LeaseKeepAlive(
                    iter([rpc_pb2.LeaseKeepAliveRequest(ID=lease_id)]),
                    timeout=2,
                )
                try:
                    for response in responses:
                        return response.TTL
                finally:
                    responses.cancel()
                return 0
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(
                    f"LeaseKeepAlive через {endpoint} не удался: {e.details()}"
                )
                continue
            finally:
                if channel is not None:
                    channel.close()
        if last_error is not None:
            raise last_error
        return 0

    def _heartbeat_loop(
        self,
        name: str,
        instance: dict,
        ttl: int,
        lease_id: int | None,
        stop_event: threading.Event,
    ) -> None:
        """Держит etcd-аренду активного экземпляра живой."""
        nodes_key = f"{APP_NODES_PREFIX}{name}"
        active_key = f"{APP_INSTANCES_PREFIX}{name}"
        interval = max(1.0, ttl / 3.0)

        while not stop_event.is_set():
            try:
                if lease_id is None:
                    lease_id = self.etcd_lease_grant(ttl)
                    if stop_event.is_set():
                        break
                    self.etcd_put(nodes_key, instance)
                    if stop_event.is_set():
                        break
                    self.etcd_put(active_key, instance, lease_id=lease_id)
                    self.logger.info(
                        f"Heartbeat: для {name} создана новая аренда {lease_id}"
                    )
                else:
                    remaining = self.etcd_lease_keepalive(lease_id)
                    if remaining <= 0:
                        self.logger.warning(
                            f"Heartbeat: аренда {lease_id} для {name} истекла"
                        )
                        lease_id = None
            except Exception as e:
                self.logger.warning(f"Heartbeat {name}: {e}")
                lease_id = None
                if stop_event.wait(1.0):
                    break
                continue

            if stop_event.wait(interval):
                break

    def _start_instance_heartbeat(
        self,
        name: str,
        instance: dict,
        ttl: int,
        lease_id: int,
    ) -> None:
        stop_event = threading.Event()
        thread = threading.Thread(
            target=self._heartbeat_loop,
            args=(name, instance, ttl, lease_id, stop_event),
            name=f"etcd-heartbeat-{name}",
            daemon=True,
        )
        with self._heartbeat_lock:
            self._heartbeat_stop[name] = stop_event
            self._heartbeat_threads[name] = thread
        thread.start()

    def stop_instance_heartbeat(self, name: str, timeout: float = 3.0) -> None:
        """Останавливает heartbeat, не удаляя ключи вручную.

        Активный ключ исчезнет только после истечения TTL аренды.
        """
        with self._heartbeat_lock:
            stop_event = self._heartbeat_stop.pop(name, None)
            thread = self._heartbeat_threads.pop(name, None)

        if stop_event is not None:
            stop_event.set()
        if thread is not None and thread.is_alive():
            thread.join(timeout=timeout)

    def etcd_instance_register(
        self,
        name: str,
        address: str,
        metadata: dict | None = None,
        ttl: int | None = None,
    ) -> dict:
        """Инициализирующая регистрация экземпляра приложения."""
        ttl = int(ttl or DEFAULT_INSTANCE_TTL)
        if ttl <= 0:
            ttl = DEFAULT_INSTANCE_TTL

        self.stop_instance_heartbeat(name)

        instance = {
            "name": name,
            "address": address,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "metadata": metadata or {},
        }

        # Постоянный ключ: список всех узлов не зависит от жизни процесса.
        # Существующую запись не перезаписываем, чтобы список не менялся
        # при перезапуске узла.
        nodes_key = f"{APP_NODES_PREFIX}{name}"
        existing = self.etcd_get(nodes_key)
        if existing is None:
            self.etcd_put(nodes_key, instance)
        else:
            instance = existing

        # Активный ключ живёт только пока жива аренда.
        lease_id = self.etcd_lease_grant(ttl)
        self.etcd_put(
            f"{APP_INSTANCES_PREFIX}{name}",
            instance,
            lease_id=lease_id,
        )
        self._start_instance_heartbeat(name, instance, ttl, lease_id)

        return {**instance, "lease_id": lease_id, "ttl": ttl}

    def etcd_instance_list(self) -> dict:
        """Возвращает список всех зарегистрированных экземпляров приложения."""
        nodes = self.etcd_get_prefix(APP_NODES_PREFIX)
        return {
            "nodes_count": len(nodes),
            "nodes": nodes,
            # Совместимость с прежним именем полей /instances.
            "instances_count": len(nodes),
            "instances": nodes,
        }

    def etcd_instance_list_active(self) -> dict:
        """Возвращает список активных экземпляров приложения."""
        entries = self.etcd_get_prefix_entries(APP_INSTANCES_PREFIX)
        active = [entry["value"] for entry in entries if entry["lease"] > 0]
        return {
            "active_count": len(active),
            "active_nodes": active,
        }

    def etcd_instance_deregister(self, name: str) -> dict:
        """Останавливает heartbeat экземпляра.

        Ключи не удаляются вручную: активный ключ должен исчезнуть по истечении
        аренды, а не в результате graceful shutdown.
        """
        self.stop_instance_heartbeat(name)
        return {
            "name": name,
            "deregistered": False,
            "reason": "active key is removed by etcd lease expiry",
        }


# if __name__ == "__main__":
#     cluster = [
#     "localhost:12371",
#     "localhost:12372",
#     "localhost:12373",
#     ]
#     etcd_cluster = ETCD_CLUSTER(cluster)
#     try:
#         comp_response = etcd_cluster.etcd_member_list_active()
#         print(comp_response)
#     except Exception as e:
#         print("Johnny we f**d up!")
