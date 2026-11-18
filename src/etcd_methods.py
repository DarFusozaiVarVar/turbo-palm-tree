# The coed intended on completion of task 3
# import base64
import json
import logging
import os
import re
import urllib.request
import urllib.error
from datetime import datetime
from pathlib import Path

import grpc
from dotenv import dotenv_values
from etcd.api.etcdserverpb import rpc_pb2, rpc_pb2_grpc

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
        active = []
        for endpoint in self.ETCD_NODES:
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

    # def etcd_member_add(self, peer_url: str) -> dict:
    #     last_error = None
    #     for endpoint in self.ETCD_NODES:
    #         try:
    #             channel = grpc.insecure_channel(endpoint)
    #             cluster = rpc_pb2_grpc.ClusterStub(channel)
    #             try:
    #                 req = rpc_pb2.MemberAddRequest()
    #                 req.peerURLs.extend([peer_url])
    #                 req.isLearner = True
    #                 resp = cluster.MemberAdd(req, timeout=2)
    #                 return {
    #                     "id": resp.member.ID,
    #                     "name": resp.member.name,
    #                     "peer_urls": list(resp.member.peerURLs),
    #                 }
    #             finally:
    #                 channel.close()
    #         except grpc.RpcError as e:
    #             last_error = e
    #             logger.warning(f"MemberAdd через {endpoint} не удался: {e.details()}")
    #             continue
    #     raise last_error

   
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