
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
import grpc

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
