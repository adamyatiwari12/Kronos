const get = (id) => document.getElementById(id);
const statuses = {
    submitted: "Queued", claimed: "Assigned", started: "Running",
    requeued_by_watchdog: "Requeued after worker loss", succeeded: "Ready",
};

function render(record, elapsed) {
    let completed = 0;
    let recovered = 0;
    let interrupted = false;
    const rows = record.jobs.map((job) => {
        const events = job.events.filter((event) => event.elapsed_ms <= elapsed);
        const current = events.at(-1);
        const requeued = events.some((event) => event.event === "requeued_by_watchdog");
        if (requeued) interrupted = true;
        if (current?.event === "succeeded") {
            completed += 1;
            if (requeued) recovered += 1;
        }
        const status = requeued && current.event === "succeeded" ? "Ready after recovery"
            : statuses[current?.event] || "Waiting to submit";
        const row = document.createElement("tr");
        const worker = requeued && current.event === "succeeded"
            ? `${record.stopped_worker} → ${current.worker}` : current?.worker || "—";
        for (const value of [job.property, job.admin, `#${job.job_id}`, status, worker]) {
            const cell = document.createElement("td");
            cell.textContent = value;
            row.append(cell);
        }
        return row;
    });
    get("triage-rows").replaceChildren(...rows);
    get("triage-completed").textContent = `${completed} / ${record.admins}`;
    const status = completed === record.admins
        ? `${recovered} interrupted jobs recovered. StaySync saved ${record.saved_recommendations} recommendations.`
        : interrupted ? "A worker stopped. Its interrupted jobs are back in the queue."
            : "Free workers are taking jobs from the shared queue.";
    const message = get("triage-replay-status");
    if (message.textContent !== status) message.textContent = status;
}

async function loadReplay() {
    const response = await fetch("staysync-burst.json");
    if (!response.ok) throw new Error("Recording unavailable");
    const record = await response.json();
    const replay = get("replay-triage");
    get("triage-properties").textContent = record.properties;
    get("triage-workers").textContent = `${record.workers} × ${record.slots_per_worker} slots`;
    get("triage-peak").textContent = record.peak_running;
    get("triage-summary").hidden = false;
    get("triage-table").hidden = false;
    render(record, Infinity);
    replay.hidden = false;
    replay.addEventListener("click", () => {
        replay.disabled = true;
        const started = performance.now();
        render(record, 0);
        const interval = setInterval(() => {
            const elapsed = performance.now() - started;
            render(record, elapsed);
            if (elapsed >= record.elapsed_ms) {
                clearInterval(interval);
                replay.disabled = false;
            }
        }, 125);
    });
}

loadReplay().catch(() => {
    get("triage-replay-status").textContent = "The recorded workload is unavailable.";
});
