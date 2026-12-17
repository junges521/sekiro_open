package cn.iinti.sekiro3.open.core.monitor;

import lombok.Getter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

public class ActionStats {
    private static final int MAX_LATENCIES = 512;

    @Getter
    private final String group;
    @Getter
    private final String action;

    private long started;
    private long success;
    private long failed;
    private long risk;
    private long invalid;
    private long totalDuration;
    private long maxDuration;
    private long lastAt;
    private final ArrayDeque<Long> latencies = new ArrayDeque<>();

    public ActionStats(String group, String action) {
        this.group = group;
        this.action = action;
    }

    public synchronized void start() {
        started++;
    }

    /**
     * @param ok      响应状态是否为 0
     * @param risk    返回内容是否命中风控规则
     * @param invalid status=0 但不满足有效成功条件（无 ok 或 ok != true）
     */
    public synchronized void complete(boolean ok, boolean risk, boolean invalid, long duration) {
        if (risk) {
            this.risk++;
        } else if (invalid) {
            this.invalid++;
        } else if (ok) {
            success++;
        } else {
            failed++;
        }
        if (duration >= 0) {
            totalDuration += duration;
            maxDuration = Math.max(maxDuration, duration);
            latencies.addLast(duration);
            if (latencies.size() > MAX_LATENCIES) {
                latencies.removeFirst();
            }
        }
        lastAt = System.currentTimeMillis();
    }

    public synchronized ActionStatsSnapshot snapshot() {
        List<Long> copiedLatencies = new ArrayList<>(latencies);
        if (!copiedLatencies.isEmpty()) {
            Collections.sort(copiedLatencies);
        }
        return new ActionStatsSnapshot(
                group,
                action,
                started,
                success,
                failed,
                risk,
                invalid,
                success + failed + risk + invalid,
                totalDuration,
                maxDuration,
                copiedLatencies,
                lastAt
        );
    }
}
