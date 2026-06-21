package com.amazonaws.services.kinesisanalytics.orchestrator.model;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

public class ScoreResult implements Serializable {

    private static final long serialVersionUID = 1L;

    private String correlationId;
    private String experimentId;
    private String versionId;
    private double anomalyScore;
    private long timestamp;
    private Map<String, String> metadata;

    public ScoreResult() {
        this.metadata = new HashMap<>();
    }

    public ScoreResult(String correlationId, String experimentId, String versionId,
                       double anomalyScore, long timestamp) {
        this.correlationId = correlationId;
        this.experimentId = experimentId;
        this.versionId = versionId;
        this.anomalyScore = anomalyScore;
        this.timestamp = timestamp;
        this.metadata = new HashMap<>();
    }

    public String getCorrelationId() { return correlationId; }
    public void setCorrelationId(String correlationId) { this.correlationId = correlationId; }

    public String getExperimentId() { return experimentId; }
    public void setExperimentId(String experimentId) { this.experimentId = experimentId; }

    public String getVersionId() { return versionId; }
    public void setVersionId(String versionId) { this.versionId = versionId; }

    public double getAnomalyScore() { return anomalyScore; }
    public void setAnomalyScore(double anomalyScore) { this.anomalyScore = anomalyScore; }

    public long getTimestamp() { return timestamp; }
    public void setTimestamp(long timestamp) { this.timestamp = timestamp; }

    public Map<String, String> getMetadata() { return metadata; }
    public void setMetadata(Map<String, String> metadata) { this.metadata = metadata; }

    public void addMetadata(String key, String value) { metadata.put(key, value); }

    @Override
    public String toString() {
        return "ScoreResult{correlationId='" + correlationId + "', versionId='" + versionId
                + "', score=" + anomalyScore + ", ts=" + timestamp + "}";
    }
}
