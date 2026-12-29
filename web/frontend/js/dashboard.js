
const API_URL = "http://127.0.0.1:8000/api/cluster/status";

async function loadDashboard() {

    const refreshBtn = document.getElementById("refreshBtn");

    try {

        refreshBtn.disabled = true;

        const response = await fetch(API_URL);

        if (!response.ok) {
            throw new Error("Unable to retrieve cluster status");
        }

        const data = await response.json();

        // Update overview statistics
        document.getElementById("totalNodes").textContent =
            data.total_nodes;

        document.getElementById("onlineNodes").textContent =
            data.online_nodes;

        document.getElementById("offlineNodes").textContent =
            data.offline_nodes;

        // Find the current leader from actual node information
        const leader = data.nodes.find(
            node => node.status === "ONLINE" &&
                    node.role.toLowerCase() === "leader"
        );

        document.getElementById("leaderNode").textContent =
            leader ? leader.node_id : "Unknown";

        // Display individual node cards
        const container = document.getElementById("nodeContainer");

        container.innerHTML = "";

        data.nodes.forEach(node => {

            const isOnline = node.status === "ONLINE";

            const card = document.createElement("div");

            card.className = "node-card";

            card.innerHTML = `
                <div class="node-header">

                    <span class="node-name">
                        ${node.node_id.toUpperCase()}
                    </span>

                    <span class="status ${isOnline ? "online" : "offline"}">
                        ${node.status}
                    </span>

                </div>

                <div class="role">
                    ${isOnline ? node.role : "Unavailable"}
                </div>

                <div class="node-details">

                    <div class="detail">
                        <span>Current Term</span>
                        <strong>${isOnline ? node.term : "--"}</strong>
                    </div>

                    <div class="detail">
                        <span>Leader</span>
                        <strong>${isOnline ? node.leader_id : "--"}</strong>
                    </div>

                    <div class="detail">
                        <span>Log Entries</span>
                        <strong>${isOnline ? node.log_length : "--"}</strong>
                    </div>

                    <div class="detail">
                        <span>Lamport Clock</span>
                        <strong>${isOnline ? node.lamport : "--"}</strong>
                    </div>

                    <div class="detail">
                        <span>Alive Peers</span>
                        <strong>${isOnline ? node.alive_peers.length : "--"}</strong>
                    </div>

                    <div class="detail">
                        <span>Clock Offset</span>
                        <strong>${isOnline ? node.clock_offset + " s" : "--"}</strong>
                    </div>

                </div>
            `;

            container.appendChild(card);

        });

        // Update replication information
        data.nodes.forEach(node => {

            const element = document.getElementById(
                "log" + node.node_id.charAt(0).toUpperCase()
                + node.node_id.slice(1)
            );

            if (element) {
                element.textContent =
                    node.status === "ONLINE"
                        ? node.log_length
                        : "--";
            }

        });

        // Update last refreshed time
        document.getElementById("lastUpdated").textContent =
            "Last updated: " + new Date().toLocaleTimeString();

    }

    catch (error) {

        console.error("Dashboard error:", error);

        document.getElementById("lastUpdated").textContent =
            "Connection error - check backend";

    }

    finally {

        refreshBtn.disabled = false;

    }

}


// Manual refresh
document.getElementById("refreshBtn").addEventListener(
    "click",
    loadDashboard
);


// Initial loading
loadDashboard();


// Automatic refresh every 3 seconds
setInterval(loadDashboard, 3000);
