package com.amazonaws.services.kinesisanalytics.orchestrator.model;

import java.io.Serializable;

public class TrafficRule implements Serializable {

    private static final long serialVersionUID = 1L;

    public enum SplitStrategy {
        PERCENTAGE,
        HASH_BASED,
        STICKY_SESSION
    }

    private String versionId;
    private double weight;
    private SplitStrategy strategy;
    private String hashKey;

    public TrafficRule() {}

    public TrafficRule(String versionId, double weight, SplitStrategy strategy) {
        this.versionId = versionId;
        this.weight = weight;
        this.strategy = strategy;
    }

    public String getVersionId() { return versionId; }
    public void setVersionId(String versionId) { this.versionId = versionId; }

    public double getWeight() { return weight; }
    public void setWeight(double weight) { this.weight = weight; }

    public SplitStrategy getStrategy() { return strategy; }
    public void setStrategy(SplitStrategy strategy) { this.strategy = strategy; }

    public String getHashKey() { return hashKey; }
    public void setHashKey(String hashKey) { this.hashKey = hashKey; }

    @Override
    public String toString() {
        return "TrafficRule{versionId='" + versionId + "', weight=" + weight
                + ", strategy=" + strategy + "}";
    }
}
