package com.amazonaws.services.kinesisanalytics.orchestrator;

import com.amazonaws.services.kinesisanalytics.orchestrator.model.ScoreResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class EventCorrelator {

    private static final Logger LOG = LoggerFactory.getLogger(EventCorrelator.class);

    private final ConcurrentHashMap<String, CorrelationGroup> activeGroups;
    private final int maxGroupSize;
    private final long groupTimeoutMs;
    private final AtomicLong totalCorrelated;
    private final AtomicLong totalOrphaned;
    private final List<CorrelationGroup> completedGroups;
    private final int maxCompletedGroups;

    public EventCorrelator(int expectedVersions, long groupTimeoutMs) {
        this.maxGroupSize = expectedVersions;
        this.groupTimeoutMs = groupTimeoutMs;
        this.activeGroups = new ConcurrentHashMap<>();
        this.totalCorrelated = new AtomicLong(0);
        this.totalOrphaned = new AtomicLong(0);
        this.completedGroups = Collections.synchronizedList(new ArrayList<>());
        this.maxCompletedGroups = 5000;
    }

    public String createCorrelationId(String rawEventKey) {
        return rawEventKey + "_" + UUID.randomUUID().toString().substring(0, 8);
    }

    public String createCorrelationId() {
        return UUID.randomUUID().toString();
    }

    public void registerScore(ScoreResult result) {
        String corrId = result.getCorrelationId();
        CorrelationGroup group = activeGroups.computeIfAbsent(corrId,
                k -> new CorrelationGroup(corrId, maxGroupSize, groupTimeoutMs));

        group.addScore(result);

        if (group.isComplete()) {
            totalCorrelated.incrementAndGet();
            completedGroups.add(group);
            if (completedGroups.size() > maxCompletedGroups) {
                synchronized (completedGroups) {
                    if (completedGroups.size() > maxCompletedGroups) {
                        int excess = completedGroups.size() - maxCompletedGroups / 2;
                        for (int i = 0; i < excess; i++) {
                            completedGroups.remove(0);
                        }
                    }
                }
            }
            activeGroups.remove(corrId);
        }
    }

    public Map<String, Double> getCorrelatedScores(String correlationId) {
        CorrelationGroup group = activeGroups.get(correlationId);
        if (group == null) {
            for (CorrelationGroup completed : completedGroups) {
                if (completed.getCorrelationId().equals(correlationId)) {
                    return completed.getScoresByVersion();
                }
            }
            return Collections.emptyMap();
        }
        return group.getScoresByVersion();
    }

    public List<CorrelationGroup> getRecentCompletedGroups(int count) {
        synchronized (completedGroups) {
            int start = Math.max(0, completedGroups.size() - count);
            return new ArrayList<>(completedGroups.subList(start, completedGroups.size()));
        }
    }

    public void cleanupExpiredGroups() {
        long now = System.currentTimeMillis();
        activeGroups.entrySet().removeIf(entry -> {
            if (entry.getValue().isExpired(now)) {
                totalOrphaned.incrementAndGet();
                return true;
            }
            return false;
        });
    }

    public long getTotalCorrelated() { return totalCorrelated.get(); }
    public long getTotalOrphaned() { return totalOrphaned.get(); }
    public int getActiveGroupCount() { return activeGroups.size(); }

    public static class CorrelationGroup {

        private final String correlationId;
        private final Map<String, ScoreResult> scoresByVersion;
        private final int expectedSize;
        private final long createdAt;
        private final long timeoutMs;
        private volatile boolean complete;

        public CorrelationGroup(String correlationId, int expectedSize, long timeoutMs) {
            this.correlationId = correlationId;
            this.expectedSize = expectedSize;
            this.timeoutMs = timeoutMs;
            this.scoresByVersion = new HashMap<>();
            this.createdAt = System.currentTimeMillis();
            this.complete = false;
        }

        public synchronized void addScore(ScoreResult result) {
            if (complete) return;
            scoresByVersion.put(result.getVersionId(), result);
            if (scoresByVersion.size() >= expectedSize) {
                complete = true;
            }
        }

        public boolean isComplete() { return complete; }

        public boolean isExpired(long now) {
            return !complete && (now - createdAt) > timeoutMs;
        }

        public String getCorrelationId() { return correlationId; }

        public Map<String, Double> getScoresByVersion() {
            Map<String, Double> result = new HashMap<>();
            for (Map.Entry<String, ScoreResult> entry : scoresByVersion.entrySet()) {
                result.put(entry.getKey(), entry.getValue().getAnomalyScore());
            }
            return result;
        }

        public List<ScoreResult> getAllScores() {
            return new ArrayList<>(scoresByVersion.values());
        }

        public long getCreatedAt() { return createdAt; }
    }
}
