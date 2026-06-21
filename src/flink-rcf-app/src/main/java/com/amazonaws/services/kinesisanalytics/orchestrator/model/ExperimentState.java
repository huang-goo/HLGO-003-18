package com.amazonaws.services.kinesisanalytics.orchestrator.model;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ExperimentState implements Serializable {

    private static final long serialVersionUID = 1L;

    private String experimentId;
    private ExperimentStatus status;
    private long checkpointTimestamp;
    private long totalEventsProcessed;
    private Map<String, Long> eventsPerVersion;
    private Map<String, Double> scoreSumPerVersion;
    private Map<String, Double> scoreSumSqPerVersion;
    private Map<String, Double> minScorePerVersion;
    private Map<String, Double> maxScorePerVersion;
    private List<ScoreResult> recentScores;
    private Map<String, Map<String, Double>> correlatedScores;
    private Map<String, byte[]> serializedForests;

    public ExperimentState() {
        this.eventsPerVersion = new HashMap<>();
        this.scoreSumPerVersion = new HashMap<>();
        this.scoreSumSqPerVersion = new HashMap<>();
        this.minScorePerVersion = new HashMap<>();
        this.maxScorePerVersion = new HashMap<>();
        this.recentScores = new ArrayList<>();
        this.correlatedScores = new HashMap<>();
        this.serializedForests = new HashMap<>();
    }

    public ExperimentState(String experimentId) {
        this();
        this.experimentId = experimentId;
    }

    public String getExperimentId() { return experimentId; }
    public void setExperimentId(String experimentId) { this.experimentId = experimentId; }

    public ExperimentStatus getStatus() { return status; }
    public void setStatus(ExperimentStatus status) { this.status = status; }

    public long getCheckpointTimestamp() { return checkpointTimestamp; }
    public void setCheckpointTimestamp(long checkpointTimestamp) { this.checkpointTimestamp = checkpointTimestamp; }

    public long getTotalEventsProcessed() { return totalEventsProcessed; }
    public void setTotalEventsProcessed(long totalEventsProcessed) { this.totalEventsProcessed = totalEventsProcessed; }

    public Map<String, Long> getEventsPerVersion() { return eventsPerVersion; }
    public void setEventsPerVersion(Map<String, Long> eventsPerVersion) { this.eventsPerVersion = eventsPerVersion; }

    public Map<String, Double> getScoreSumPerVersion() { return scoreSumPerVersion; }
    public void setScoreSumPerVersion(Map<String, Double> scoreSumPerVersion) { this.scoreSumPerVersion = scoreSumPerVersion; }

    public Map<String, Double> getScoreSumSqPerVersion() { return scoreSumSqPerVersion; }
    public void setScoreSumSqPerVersion(Map<String, Double> scoreSumSqPerVersion) { this.scoreSumSqPerVersion = scoreSumSqPerVersion; }

    public Map<String, Double> getMinScorePerVersion() { return minScorePerVersion; }
    public void setMinScorePerVersion(Map<String, Double> minScorePerVersion) { this.minScorePerVersion = minScorePerVersion; }

    public Map<String, Double> getMaxScorePerVersion() { return maxScorePerVersion; }
    public void setMaxScorePerVersion(Map<String, Double> maxScorePerVersion) { this.maxScorePerVersion = maxScorePerVersion; }

    public List<ScoreResult> getRecentScores() { return recentScores; }
    public void setRecentScores(List<ScoreResult> recentScores) { this.recentScores = recentScores; }

    public Map<String, Map<String, Double>> getCorrelatedScores() { return correlatedScores; }
    public void setCorrelatedScores(Map<String, Map<String, Double>> correlatedScores) { this.correlatedScores = correlatedScores; }

    public Map<String, byte[]> getSerializedForests() { return serializedForests; }
    public void setSerializedForests(Map<String, byte[]> serializedForests) { this.serializedForests = serializedForests; }

    public synchronized void recordScore(ScoreResult result) {
        totalEventsProcessed++;
        String vid = result.getVersionId();
        eventsPerVersion.merge(vid, 1L, Long::sum);
        scoreSumPerVersion.merge(vid, result.getAnomalyScore(), Double::sum);
        scoreSumSqPerVersion.merge(vid, result.getAnomalyScore() * result.getAnomalyScore(), Double::sum);
        minScorePerVersion.merge(vid, result.getAnomalyScore(), Double::min);
        maxScorePerVersion.merge(vid, result.getAnomalyScore(), Double::max);

        correlatedScores.computeIfAbsent(result.getCorrelationId(), k -> new HashMap<>())
                .put(vid, result.getAnomalyScore());

        recentScores.add(result);
        if (recentScores.size() > 10000) {
            recentScores = new ArrayList<>(recentScores.subList(recentScores.size() - 5000, recentScores.size()));
        }
    }
}
