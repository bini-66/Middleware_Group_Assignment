import os
import subprocess
import sys
import time
from collections import deque

from fastapi import FastAPI, HTTPException, Query
from pydantic import BaseModel, Field
from fastapi.middleware.cors import CORSMiddleware
import grpc

from client.chat_client import ChatClient
from middleware import config
from middleware import node_pb2 as pb
from middleware import node_pb2_grpc as pb_grpc

app = FastAPI(title="Distributed Chat Middleware API")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)


def get_node_status(node_id, address):

    try:
        channel = grpc.insecure_channel(address)

        stub = pb_grpc.NodeStub(channel)

        response = stub.GetStatus(
            pb.Empty(),
            timeout=1.0
        )

        result = {
            "node_id": response.node_id,
            "status": "ONLINE",
            "role": response.role,
            "term": response.term,
            "leader_id": response.leader_id,
            "log_length": response.log_length,
            "lamport": response.lamport,
            "alive_peers": list(response.alive_peers),
            "clock_offset": response.clock_offset,
            "commit_index": response.commit_index,
            "wall_time": response.wall_time,
            "drop_rate": response.drop_rate,
            "delay_ms": response.delay_ms,
            "blocked": list(response.blocked),
        }

        channel.close()
        return result

    except grpc.RpcError:

        return {
            "node_id": node_id,
            "status": "OFFLINE",
            "role": "UNKNOWN",
            "term": 0,
            "leader_id": "",
            "log_length": 0,
            "lamport": 0,
            "alive_peers": [],
            "clock_offset": 0
        }


@app.get("/")
def home():
    return {
        "message": "Distributed Chat Middleware API is running"
    }


@app.get("/api/cluster/status")
def cluster_status():

    nodes = []

    for node_id, address in config.HOST_NODES.items():

        status = get_node_status(node_id, address)

        nodes.append(status)

    online = sum(
        1 for node in nodes
        if node["status"] == "ONLINE"
    )

    return {
        "total_nodes": len(nodes),
        "online_nodes": online,
        "offline_nodes": len(nodes) - online,
        "nodes": nodes
    }


# ---- group chat: each user goes through the same ChatClient as the CLI ----
clients = {}
read_counts = {}
NAME = r"^[A-Za-z0-9_-]{1,20}$"    # the name becomes part of a log file name


def client_for(name):
    if name not in clients:
        clients[name] = ChatClient(name)
    return clients[name]


class Message(BaseModel):
    name: str = Field(pattern=NAME)
    text: str = Field(min_length=1, max_length=500)
    message_id: str = Field(min_length=8, max_length=40)


@app.post("/api/chat/send")
def send_message(msg: Message):
    began = time.perf_counter()
    reply = client_for(msg.name).send(msg.text, msg.message_id)
    if reply is None:
        metrics["failed"] += 1
    else:
        metrics["sent"] += 1
        metrics["times"].append((time.perf_counter() - began) * 1000)
    return {"ok": reply is not None}


@app.get("/api/chat/messages")
def messages(name: str = Query(pattern=NAME), node: str = "auto"):
    if node == "auto":
        # the online node that has committed the most
        online = [n for n in cluster_status()["nodes"] if n["status"] == "ONLINE"]
        if not online:
            raise HTTPException(503, "No node is reachable")
        node = max(online, key=lambda n: n["commit_index"])["node_id"]
    if node not in config.HOST_NODES:
        raise HTTPException(404, "Unknown node")

    client = client_for(name)
    try:
        reply = client._stub(node).ReadMessages(pb.ReadRequest(from_index=1), timeout=1.0)
    except grpc.RpcError as e:
        client._log(op="READ", target=node, result="ERROR", detail=e.code().name)
        raise HTTPException(503, f"{node} is not reachable")

    # log a read only when what this user sees changes
    if read_counts.get((name, node)) != len(reply.entries):
        read_counts[(name, node)] = len(reply.entries)
        client._log(op="READ", target=node, result="OK", count=len(reply.entries))

    return {"node": node, "messages": [
        {"index": e.index, "sender": e.sender, "text": e.text, "lamport": e.lamport}
        for e in reply.entries if e.sender    # skip the leader's empty no-op entries
    ]}


@app.get("/api/logs/{node}")
def node_log(node: str):
    if node not in config.HOST_NODES:
        raise HTTPException(404, "Unknown node")
    path = os.path.join(config.LOG_DIR, f"{node}.log")
    if not os.path.exists(path):
        return {"lines": []}
    with open(path, encoding="utf-8", errors="replace") as f:
        return {"lines": [line.rstrip() for line in deque(
            (x for x in f if "detector:" not in x or "RTT=" not in x), maxlen=20)]}


# ---- measurements for messages sent from the web chat ----
metrics = {"sent": 0, "failed": 0, "times": deque(maxlen=200)}


@app.get("/api/metrics")
def get_metrics():
    times = metrics["times"]
    return {"sent": metrics["sent"], "failed": metrics["failed"],
            "average_ms": round(sum(times) / len(times), 1) if times else None}


# ---- demo controls (local demo only) ----
class Control(BaseModel):
    action: str = Field(pattern="^(kill|start|split|heal)$")
    node: str = Field(default="node1", pattern="^node[0-9]$")


@app.post("/api/control")
def control(c: Control):
    if c.node not in config.HOST_NODES:
        raise HTTPException(404, "Unknown node")
    others = ",".join(n for n in config.HOST_NODES if n != c.node)
    command = {"kill": ["tools.cluster", "kill", c.node],
               "start": ["tools.cluster", "start", c.node],
               "split": ["tools.fault", "partition", c.node, others],
               "heal": ["tools.fault", "heal"]}[c.action]
    result = subprocess.run([sys.executable, "-m", *command], timeout=30,
                            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    return {"ok": result.returncode == 0}
