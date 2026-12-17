package cn.iinti.sekiro3.open.core.monitor;

import lombok.Getter;

import java.util.List;

/**
 * 设备维度（group + clientId）的调用统计快照，供控制台展示设备调用情况。
 */
@Getter
public class ClientStatsSnapshot {
    private final String group;
    private final String clientId;
    private final long started;
    private final long success;
    private final long failed;
    private final long risk;
    private final long invalid;
    private final long running;
    private final long completed;
    private final long totalDuration;
    private final long maxDuration;
    private final long responseBytes;
    private final long lastAt;
    private final List<Long> latencies;
    private final List<ActionCount> actions;

    public ClientStatsSnapshot(
            String group,
            String clientId,
            long started,
            long success,
            long failed,
            long risk,
            long invalid,
            long running,
            long completed,
            long totalDuration,
            long maxDuration,
            long responseBytes,
            long lastAt,
            List<Long> latencies,
            List<ActionCount> actions
    ) {
        this.group = group;
        this.clientId = clientId;
        this.started = started;
        this.success = success;
        this.failed = failed;
        this.risk = risk;
        this.invalid = invalid;
        this.running = running;
        this.completed = completed;
        this.totalDuration = totalDuration;
        this.maxDuration = maxDuration;
        this.responseBytes = responseBytes;
        this.lastAt = lastAt;
        this.latencies = latencies;
        this.actions = actions;
    }

    public double getAvgMs() {
        return completed == 0 ? 0 : (double) totalDuration / completed;
    }

    public double getP95Ms() {
        if (latencies.isEmpty()) {
            return 0;
        }
        int index = (int) Math.ceil(latencies.size() * 0.95D) - 1;
        return latencies.get(Math.max(0, Math.min(index, latencies.size() - 1)));
    }

    public double getSuccessRate() {
        return completed == 0 ? 0 : (double) success * 100D / completed;
    }

    /**
     * 设备上某个 action 的调用次数明细。
     */
    @Getter
    public static class ActionCount {
        private final String action;
        private final long started;
        private final long success;
        private final long failed;
        private final long risk;
        private final long invalid;

        public ActionCount(String action, long started, long success, long failed, long risk, long invalid) {
            this.action = action;
            this.started = started;
            this.success = success;
            this.failed = failed;
            this.risk = risk;
            this.invalid = invalid;
        }
    }
}
