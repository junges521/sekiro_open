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

    public synchronized void complete(boolean ok, long duration) {
        if (ok) {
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
                success + failed,
                totalDuration,
                maxDuration,
                copiedLatencies,
                lastAt
        );
    }
}
