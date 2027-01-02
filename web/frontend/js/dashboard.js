const API_URL = "http://127.0.0.1:8000/api/cluster/status";

let loading = false;

function setConnected(ok) {
    document.body.classList.toggle("disconnected", !ok);
    document.getElementById("liveText").textContent =
        ok ? "LIVE MONITORING" : "DISCONNECTED";
}

function faultBadges(node) {
    const faults = [];
    if (node.blocked.length) faults.push("Blocked: " + node.blocked.join(", "));
    if (node.drop_rate) faults.push(`Dropping ${Math.round(node.drop_rate * 100)}%`);
    if (node.delay_ms) faults.push(`Delay ${node.delay_ms} ms`);
    if (node.clock_offset) faults.push(`Clock skew ${node.clock_offset} s`);
    return faults.map(f => `<span class="fault">${f}</span>`).join("");
}

async function loadDashboard() {

    // never let a slow request overlap the next one
    if (loading) return;
    loading = true;

    const refreshBtn = document.getElementById("refreshBtn");

    try {

        refreshBtn.disabled = true;

        const response = await fetch(API_URL, { signal: AbortSignal.timeout(8000) });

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

        // A cut-off old leader may still claim the role: trust the highest term
        const leaders = data.nodes
            .filter(n => n.status === "ONLINE" && n.role.toLowerCase() === "leader")
            .sort((x, y) => y.term - x.term);
        const leader = leaders[0];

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
                    ${leaders.indexOf(node) > 0 ? '<span class="fault">Stale leader</span>' : ""}
                </div>

                <div class="faults">${isOnline ? faultBadges(node) : ""}</div>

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
                        <strong>${isOnline ? node.alive_peers.join(", ") || "None" : "--"}</strong>
                    </div>

                    <div class="detail">
                        <span>Clock Offset</span>
                        <strong>${isOnline ? node.clock_offset + " s" : "--"}</strong>
                    </div>

                    <div class="detail">
                        <span>Node Time</span>
                        <strong>${isOnline ? new Date(node.wall_time * 1000).toLocaleTimeString() : "--"}</strong>
                    </div>

                </div>
            `;

            container.appendChild(card);

        });

        // Update replication information
        document.getElementById("replicationContainer").innerHTML =
            data.nodes.map(node => {
                const online = node.status === "ONLINE";
                return `<div class="replication-card">
                    <span>${node.node_id} committed / total</span>
                    <h2>${online ? `${node.commit_index} / ${node.log_length}` : "--"}</h2>
                </div>`;
            }).join("");

        noteChanges(data.nodes);
        setConnected(true);

        // Update last refreshed time
        document.getElementById("lastUpdated").textContent =
            "Last updated: " + new Date().toLocaleTimeString();

    }

    catch (error) {

        console.error("Dashboard error:", error);
        setConnected(false);

        document.getElementById("lastUpdated").textContent =
            "Connection lost - showing last received data";

    }

    finally {

        refreshBtn.disabled = false;
        loading = false;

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

async function loadLog() {
    const box = document.getElementById("logBox");
    const node = document.getElementById("logNode").value;
    try {
        const res = await fetch(new URL("/api/logs/" + node, API_URL));
        if (!res.ok) throw new Error();
        const lines = (await res.json()).lines;
        box.replaceChildren(...lines.map(text => {
            const row = document.createElement("div");
            row.textContent = text;
            if (/DOWN|quorum|ERROR/.test(text)) row.className = "log-bad";
            else if (/Elected|UP again|caught up/.test(text)) row.className = "log-good";
            return row;
        }));
        if (!lines.length) box.textContent = "No log lines yet";
    } catch {
        box.textContent = "Cannot load the log";
    }
}
document.getElementById("logNode").addEventListener("change", loadLog);
loadLog();
setInterval(loadLog, 3000);

const previous = {};
const events = [];
function noteChanges(nodes) {
    for (const n of nodes) {
        const now = n.status === "ONLINE" ? n.role.toLowerCase() : "offline";
        if (previous[n.node_id] && previous[n.node_id] !== now) {
            const what = now === "offline" ? "went offline"
                : previous[n.node_id] === "offline" ? `came back as ${now}` : `became ${now}`;
            events.unshift(`${new Date().toLocaleTimeString()}  ${n.node_id} ${what}`);
        }
        previous[n.node_id] = now;
    }
    if (events.length) {
        document.getElementById("events").replaceChildren(...events.slice(0, 6).map(text => {
            const item = document.createElement("li");
            item.textContent = text;
            return item;
        }));
    }
}

document.querySelectorAll("[data-action]").forEach(button => button.addEventListener("click", async () => {
    const out = document.getElementById("controlResult");
    const body = { action: button.dataset.action, node: document.getElementById("target").value };
    button.disabled = true;
    out.textContent = "Working...";
    try {
        const res = await fetch(new URL("/api/control", API_URL), {
            method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body)
        });
        out.textContent = res.ok && (await res.json()).ok ? "Done" : "That did not work";
    } catch {
        out.textContent = "Cannot reach the web server";
    }
    button.disabled = false;
    loadDashboard();
}));

async function loadMetrics() {
    try {
        const m = await (await fetch(new URL("/api/metrics", API_URL))).json();
        document.getElementById("metrics").textContent =
            `Web chat: ${m.sent} sent, ${m.failed} not confirmed, average write ${m.average_ms ?? "--"} ms`;
    } catch { /* the header already shows that we are disconnected */ }
}
loadMetrics();
setInterval(loadMetrics, 3000);
