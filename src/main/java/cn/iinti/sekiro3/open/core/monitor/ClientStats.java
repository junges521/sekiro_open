package cn.iinti.sekiro3.open.core.monitor;

import lombok.Getter;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 设备维度的调用统计：同一个 group 下每个 clientId 的调用次数、成功/失败、耗时与流量。
 * 统计生命周期跟随进程，设备下线后历史数据仍然保留，便于排查"哪台设备在掉调用"。
 */
public class ClientStats {
    private static final int MAX_LATENCIES = 512;
    private static final int MAX_ACTIONS = 64;
    private static final String OTHER_ACTION = "__other__";

    @Getter
    private final String group;
    @Getter
    private final String clientId;

    private long started;
    private long success;
    private long failed;
    private long running;
    private long totalDuration;
    private long maxDuration;
    private long responseBytes;
    private long lastAt;

    private final ArrayDeque<Long> latencies = new ArrayDeque<>();
    /**
     * action -> [started, success, failed]
     */
    private final Map<String, long[]> actionCounters = new LinkedHashMap<>();

    public ClientStats(String group, String clientId) {
        this.group = group;
        this.clientId = clientId;
    }

    public synchronized void start(String action) {
        started++;
        running++;
        actionCounter(action)[0]++;
    }

    public synchronized void complete(String action, boolean ok, long duration, long bytes) {
        running = Math.max(0, running - 1);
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
        responseBytes += Math.max(0, bytes);
        lastAt = System.currentTimeMillis();

        long[] counter = actionCounter(action);
        if (ok) {
            counter[1]++;
        } else {
            counter[2]++;
        }
    }

    public synchronized ClientStatsSnapshot snapshot() {
        List<Long> copiedLatencies = new ArrayList<>(latencies);
        if (!copiedLatencies.isEmpty()) {
            Collections.sort(copiedLatencies);
        }

        List<ClientStatsSnapshot.ActionCount> actions = new ArrayList<>();
        for (Map.Entry<String, long[]> entry : actionCounters.entrySet()) {
            long[] counter = entry.getValue();
            actions.add(new ClientStatsSnapshot.ActionCount(
                    entry.getKey(), counter[0], counter[1], counter[2]));
        }
        actions.sort(Comparator.comparingLong(ClientStatsSnapshot.ActionCount::getStarted).reversed());

        return new ClientStatsSnapshot(
                group,
                clientId,
                started,
                success,
                failed,
                running,
                success + failed,
                totalDuration,
                maxDuration,
                responseBytes,
                lastAt,
                copiedLatencies,
                actions
        );
    }

    private long[] actionCounter(String action) {
        String key = (action == null || action.isEmpty()) ? "unknown" : action;
        long[] counter = actionCounters.get(key);
        if (counter != null) {
            return counter;
        }
        if (actionCounters.size() >= MAX_ACTIONS) {
            // 维度数量封顶，避免异常流量下内存无限增长
            key = OTHER_ACTION;
            counter = actionCounters.get(key);
            if (counter == null) {
                counter = new long[3];
                actionCounters.put(key, counter);
            }
            return counter;
        }
        counter = new long[3];
        actionCounters.put(key, counter);
        return counter;
    }
}
