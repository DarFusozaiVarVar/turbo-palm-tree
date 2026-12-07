import os
import webbrowser

url = "http://localhost:8080/docs#/"
webbrowser.open(url)
#http://etcd-node:2380

print("Awaiting for \"c\" to continue")
inp = input()

if inp == "c":
    os.system("docker run -d --name etcd-node --hostname etcd-node \
  --network turbo-palm-tree_default \
  -v etcd_node_data:/etcd-data \
  quay.io/coreos/etcd:v3.7.1 /usr/local/bin/etcd \
  --name=etcd-node \
  --data-dir=/etcd-data \
  --initial-advertise-peer-urls=http://etcd-node:2380 \
  --listen-peer-urls=http://0.0.0.0:2380 \
  --advertise-client-urls=http://etcd-node:2379 \
  --listen-client-urls=http://0.0.0.0:2379 \
  --initial-cluster=etcd-1=http://etcd-1:2380,etcd-2=http://etcd-2:2380,etcd-3=http://etcd-3:2380,etcd-node=http://etcd-node:2380 \
  --initial-cluster-state=existing")

print("press Enter to continue")
inp= input()
os.system("docker compose exec etcd-1 etcdctl member list -w table")

print("Awaiting for id of the new node to continue")
inp = input()

os.system(f"docker compose exec etcd-1 etcdctl member promote {inp}")