package com.amazonaws.services.kinesisanalytics.orchestrator.model;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

public class ExperimentConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private String experimentId;
    private String experimentName;
    private String description;
    private ExperimentStatus status;
    private long createdAt;
    private long startedAt;
    private long stoppedAt;
    private List<RCFVersionConfig> versionConfigs;
    private List<TrafficRule> trafficRules;
    private String baselineVersionId;
    private int checkpointIntervalMs;

    public ExperimentConfig() {
        this.versionConfigs = new ArrayList<>();
        this.trafficRules = new ArrayList<>();
        this.status = ExperimentStatus.CREATED;
        this.checkpointIntervalMs = 60000;
    }

    public String getExperimentId() { return experimentId; }
    public void setExperimentId(String experimentId) { this.experimentId = experimentId; }

    public String getExperimentName() { return experimentName; }
    public void setExperimentName(String experimentName) { this.experimentName = experimentName; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public ExperimentStatus getStatus() { return status; }
    public void setStatus(ExperimentStatus status) { this.status = status; }

    public long getCreatedAt() { return createdAt; }
    public void setCreatedAt(long createdAt) { this.createdAt = createdAt; }

    public long getStartedAt() { return startedAt; }
    public void setStartedAt(long startedAt) { this.startedAt = startedAt; }

    public long getStoppedAt() { return stoppedAt; }
    public void setStoppedAt(long stoppedAt) { this.stoppedAt = stoppedAt; }

    public List<RCFVersionConfig> getVersionConfigs() { return versionConfigs; }
    public void setVersionConfigs(List<RCFVersionConfig> versionConfigs) { this.versionConfigs = versionConfigs; }

    public List<TrafficRule> getTrafficRules() { return trafficRules; }
    public void setTrafficRules(List<TrafficRule> trafficRules) { this.trafficRules = trafficRules; }

    public String getBaselineVersionId() { return baselineVersionId; }
    public void setBaselineVersionId(String baselineVersionId) { this.baselineVersionId = baselineVersionId; }

    public int getCheckpointIntervalMs() { return checkpointIntervalMs; }
    public void setCheckpointIntervalMs(int checkpointIntervalMs) { this.checkpointIntervalMs = checkpointIntervalMs; }

    @Override
    public String toString() {
        return "ExperimentConfig{experimentId='" + experimentId + "', name='" + experimentName
                + "', status=" + status + ", versions=" + versionConfigs.size()
                + ", baseline='" + baselineVersionId + "'}";
    }
}
