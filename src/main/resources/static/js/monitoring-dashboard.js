(() => {
    const dashboard = document.querySelector("[data-metrics-url]");
    if (!dashboard) {
        return;
    }

    const numberFormat = new Intl.NumberFormat(undefined, { maximumFractionDigits: 2 });
    const bytesFormat = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
    const values = (name) => dashboard.querySelector(`[data-metric="${name}"]`);
    let refreshing = false;

    const display = (name, value) => {
        const element = values(name);
        if (element) {
            element.textContent = value;
        }
    };

    const formatRate = (value) => numberFormat.format(value);
    const formatBytes = (bytes) => {
        if (!Number.isFinite(bytes) || bytes < 0) {
            return "N/A";
        }
        if (bytes < 1024) {
            return `${bytes} B`;
        }
        const units = ["KiB", "MiB", "GiB", "TiB"];
        let value = bytes;
        let unit = -1;
        do {
            value /= 1024;
            unit += 1;
        } while (value >= 1024 && unit < units.length - 1);
        return `${bytesFormat.format(value)} ${units[unit]}`;
    };
    const formatTime = (value) => {
        if (!value) {
            return "N/A";
        }
        const date = new Date(value);
        return Number.isNaN(date.getTime()) ? "N/A" : date.toLocaleTimeString();
    };
    const setMeter = (name, value) => {
        const meter = dashboard.querySelector(`[data-meter="${name}"]`);
        if (!meter) {
            return;
        }
        const percent = Number.isFinite(value) ? Math.min(100, Math.max(0, value)) : 0;
        meter.style.width = `${percent}%`;
        const container = meter.parentElement;
        if (container) {
            container.setAttribute("aria-valuenow", String(percent));
        }
    };

    const refresh = async () => {
        if (refreshing) {
            return;
        }
        refreshing = true;
        try {
            const response = await fetch(dashboard.dataset.metricsUrl, {
                headers: { Accept: "application/json" },
                cache: "no-store"
            });
            if (!response.ok) {
                throw new Error(`Metrics endpoint returned ${response.status}`);
            }
            const metrics = await response.json();

            display("messagesToday", numberFormat.format(metrics.messagesToday));
            display("consumerLag", metrics.consumerLag == null ? "N/A" : numberFormat.format(metrics.consumerLag));
            const lagLabels = {
                OK: "Connected",
                WAITING: "Waiting for offsets",
                NO_COMMITTED_OFFSETS: "No offsets yet",
                INCOMPLETE_OFFSETS: "Incomplete offsets",
                UNAVAILABLE: "Unavailable"
            };
            const lagStatus = values("lagStatusLabel");
            if (lagStatus) {
                lagStatus.textContent = lagLabels[metrics.lagStatus] || "Unavailable";
                lagStatus.dataset.state = metrics.lagStatus || "UNAVAILABLE";
            }
            display("lagMessage", metrics.lagMessage || "Kafka lag is not available.");
            display("producedPerSecond", formatRate(metrics.producedPerSecond));
            display("consumedPerSecond", formatRate(metrics.consumedPerSecond));
            display("transactionTps", formatRate(metrics.transactionTps));
            display("failedTransactions", numberFormat.format(metrics.failedTransactionsLastMinute));
            display("successRate", metrics.successRatePercent == null
                ? "N/A"
                : numberFormat.format(metrics.successRatePercent));
            display("dlqMessages", numberFormat.format(metrics.dlqMessages));
            display("totalTransactionsProcessed", numberFormat.format(metrics.totalTransactionsProcessed));
            display("accountEvents", numberFormat.format(metrics.accountEventsToday));
            display("kafkaErrorRate", metrics.kafkaErrorRatePercent == null
                ? "N/A"
                : numberFormat.format(metrics.kafkaErrorRatePercent));
            display("applicationReadiness", metrics.applicationReady ? "Ready" : "Not ready");
            display("processCpuPercent", metrics.processCpuPercent == null
                ? "N/A"
                : numberFormat.format(metrics.processCpuPercent));
            display("heapPercent", numberFormat.format(metrics.heapPercent));
            display("heapUsed", formatBytes(metrics.heapUsedBytes));
            display("heapMax", formatBytes(metrics.heapMaxBytes));
            display("sampledAt", formatTime(metrics.sampledAt));

            setMeter("cpu", metrics.processCpuPercent);
            setMeter("heap", metrics.heapPercent);
            display("refreshState", `Live · updated ${formatTime(metrics.sampledAt)}`);
        } catch (error) {
            console.error("Unable to refresh monitoring metrics.", error);
            display("refreshState", "Refresh failed · showing the last sample");
        } finally {
            refreshing = false;
        }
    };

    refresh();
    window.setInterval(refresh, 10_000);
})();
