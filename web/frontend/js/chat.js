const API = "http://127.0.0.1:8000/api/chat";
const $ = id => document.getElementById(id);
let pending = null;   // kept until confirmed, so a retry reuses the same id
let shown = "";
let sending = false;
let lastIndex = null;   // newest message seen, to spot new ones
let unread = 0;

const validName = () => /^[A-Za-z0-9_-]{1,20}$/.test($("name").value);

async function loadMessages() {
    if (!validName()) {
        $("status").textContent = "Name: use letters, numbers, - or _";
        return;
    }
    try {
        const query = new URLSearchParams({ name: $("name").value, node: $("node").value });
        const res = await fetch(`${API}/messages?${query}`, { signal: AbortSignal.timeout(8000) });
        const data = await res.json();
        if (!res.ok) throw new Error(data.detail);
        $("status").textContent = "Showing messages from " + data.node;

        const key = JSON.stringify([$("name").value, data.messages]);
        if (key === shown) return;
        shown = key;
        const box = $("messages");
        const atBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 60;
        const first = lastIndex === null;
        const fresh = first ? [] : data.messages.filter(m => m.index > lastIndex);
        box.replaceChildren(...data.messages.map(m => {
            const div = document.createElement("div");
            const info = document.createElement("small");
            const body = document.createElement("span");
            div.className = "msg";
            if (m.sender === $("name").value) div.classList.add("mine");
            if (fresh.includes(m)) div.classList.add("fresh");
            // a steady colour for each sender
            const hue = [...m.sender].reduce((n, c) => n * 31 + c.charCodeAt(0), 0) % 360;
            div.style.setProperty("--hue", hue);
            info.textContent = `${m.sender}, #${m.index}, Lamport ${m.lamport}`;
            body.textContent = m.text;
            div.title = "Click to reply";
            div.addEventListener("click", () => {
                if (String(getSelection())) return;   // let people select and copy
                insert(`@${m.sender} `);
            });
            div.append(info, body);
            return div;
        }));
        lastIndex = Math.max(lastIndex ?? 0, ...data.messages.map(m => m.index));
        filterMessages();
        if (first || atBottom) toBottom();
        else unread += fresh.length;
        showJump();
    } catch (error) {
        $("status").textContent = "Cannot load messages: " + error.message;
    }
}

async function send() {
    const text = $("text").value.trim();
    const name = $("name").value;
    if (!text || !validName() || sending) return;

    if (!pending || pending.text !== text || pending.name !== name) {
        const id = Date.now().toString(36) + Math.random().toString(36).slice(2, 8);
        pending = { name, text, message_id: id };
    }
    sending = true;
    $("notice").hidden = true;
    $("send").textContent = "Sending";
    updateComposer();
    try {
        const res = await fetch(`${API}/send`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify(pending)
        });
        if (!res.ok || !(await res.json()).ok) throw new Error();
        pending = null;
        if ($("text").value.trim() === text) $("text").value = "";
        await loadMessages();
        toBottom();
    } catch {
        $("notice").textContent = "Not confirmed. Press Send again to retry; it will not be duplicated.";
        $("notice").hidden = false;
    } finally {
        sending = false;
        $("send").textContent = "Send";
        updateComposer();
    }
}

$("send").addEventListener("click", send);
$("text").addEventListener("keydown", e => { if (e.key === "Enter" && !e.isComposing) send(); });

function updateComposer() {
    $("send").disabled = sending || !$("text").value.trim();
    $("count").textContent = `${$("text").value.length}/500`;
}

function insert(extra) {
    const input = $("text");
    if (input.value.length + extra.length <= 500) {
        input.setRangeText(extra, input.selectionStart, input.selectionEnd, "end");
    }
    input.focus();
    updateComposer();
}

function filterMessages() {
    const term = $("search").value.toLowerCase();
    for (const div of $("messages").children) {
        div.hidden = !div.textContent.toLowerCase().includes(term);
    }
}

function toBottom() {
    $("messages").scrollTop = $("messages").scrollHeight;
    unread = 0;
    showJump();
}

function showJump() {
    $("jump").hidden = !unread;
    $("jump").textContent = `${unread} new message${unread === 1 ? "" : "s"}`;
}

$("text").addEventListener("input", updateComposer);
$("search").addEventListener("input", filterMessages);
$("jump").addEventListener("click", toBottom);
$("messages").addEventListener("scroll", () => {
    const box = $("messages");
    if (unread && box.scrollHeight - box.scrollTop - box.clientHeight < 60) toBottom();
});
document.querySelectorAll(".emoji-bar button").forEach(b =>
    b.addEventListener("click", () => insert(b.textContent)));
for (const id of ["name", "node"]) {
    $(id).addEventListener("change", loadMessages);
}
updateComposer();

async function poll() {
    await loadMessages();
    setTimeout(poll, 2000);
}
poll();