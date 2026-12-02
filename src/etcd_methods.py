# The coed intended on completion of task 3
# import base64
import json
import logging
import os
import re
import urllib.request
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlparse

import grpc
from dotenv import dotenv_values
from etcd.api.etcdserverpb import rpc_pb2, rpc_pb2_grpc

APP_INSTANCES_PREFIX = "/services/blogapp/instances/"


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

    def etcd_put(self, key: str, value: dict) -> dict:
        """Записывает JSON-значение по ключу в etcd."""
        last_error = None
        for endpoint in self.ETCD_NODES:
            try:
                channel = grpc.insecure_channel(endpoint)
                kv = rpc_pb2_grpc.KVStub(channel)
                try:
                    req = rpc_pb2.PutRequest(
                        key=key.encode("utf-8"),
                        value=json.dumps(value, ensure_ascii=False).encode("utf-8"),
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

    def etcd_get_prefix(self, prefix: str) -> list:
        """Возвращает все JSON-значения, ключи которых начинаются с prefix."""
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
                    values = []
                    for item in resp.kvs:
                        try:
                            values.append(json.loads(item.value.decode("utf-8")))
                        except (UnicodeDecodeError, json.JSONDecodeError):
                            self.logger.warning(
                                f"Пропущено некорректное значение ключа {item.key!r}"
                            )
                    return values
                finally:
                    channel.close()
            except grpc.RpcError as e:
                last_error = e
                self.logger.warning(f"Range через {endpoint} не удался: {e.details()}")
                continue
        raise last_error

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

    def etcd_instance_register(self, name: str, address: str, metadata: dict | None = None) -> dict:
        """Регистрирует экземпляр приложения в etcd."""
        instance = {
            "name": name,
            "address": address,
            "started_at": datetime.now(timezone.utc).isoformat(),
            "metadata": metadata or {},
        }
        self.etcd_put(f"{APP_INSTANCES_PREFIX}{name}", instance)
        return instance

    def etcd_instance_list(self) -> dict:
        """Возвращает список зарегистрированных экземпляров приложения."""
        instances = self.etcd_get_prefix(APP_INSTANCES_PREFIX)
        return {
            "instances_count": len(instances),
            "instances": instances,
        }

    def etcd_instance_deregister(self, name: str) -> dict:
        """Удаляет экземпляр приложения из etcd."""
        return self.etcd_delete(f"{APP_INSTANCES_PREFIX}{name}")

   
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