package com.amazonaws.services.kinesisanalytics.orchestrator.model;

import java.io.Serializable;

public class RCFVersionConfig implements Serializable {

    private static final long serialVersionUID = 1L;

    private String versionId;
    private String description;
    private int numberOfTrees;
    private int sampleSize;
    private int dimensions;
    private double lambda;
    private int randomSeed;
    private int shingleSize;
    private boolean shingleCyclic;

    public RCFVersionConfig() {}

    public RCFVersionConfig(String versionId, int numberOfTrees, int sampleSize,
                            int dimensions, double lambda, int randomSeed,
                            int shingleSize, boolean shingleCyclic) {
        this.versionId = versionId;
        this.numberOfTrees = numberOfTrees;
        this.sampleSize = sampleSize;
        this.dimensions = dimensions;
        this.lambda = lambda;
        this.randomSeed = randomSeed;
        this.shingleSize = shingleSize;
        this.shingleCyclic = shingleCyclic;
    }

    public String getVersionId() { return versionId; }
    public void setVersionId(String versionId) { this.versionId = versionId; }

    public String getDescription() { return description; }
    public void setDescription(String description) { this.description = description; }

    public int getNumberOfTrees() { return numberOfTrees; }
    public void setNumberOfTrees(int numberOfTrees) { this.numberOfTrees = numberOfTrees; }

    public int getSampleSize() { return sampleSize; }
    public void setSampleSize(int sampleSize) { this.sampleSize = sampleSize; }

    public int getDimensions() { return dimensions; }
    public void setDimensions(int dimensions) { this.dimensions = dimensions; }

    public double getLambda() { return lambda; }
    public void setLambda(double lambda) { this.lambda = lambda; }

    public int getRandomSeed() { return randomSeed; }
    public void setRandomSeed(int randomSeed) { this.randomSeed = randomSeed; }

    public int getShingleSize() { return shingleSize; }
    public void setShingleSize(int shingleSize) { this.shingleSize = shingleSize; }

    public boolean isShingleCyclic() { return shingleCyclic; }
    public void setShingleCyclic(boolean shingleCyclic) { this.shingleCyclic = shingleCyclic; }

    @Override
    public String toString() {
        return "RCFVersionConfig{versionId='" + versionId + "', numberOfTrees=" + numberOfTrees
                + ", sampleSize=" + sampleSize + ", dimensions=" + dimensions
                + ", lambda=" + lambda + ", randomSeed=" + randomSeed
                + ", shingleSize=" + shingleSize + ", shingleCyclic=" + shingleCyclic + "}";
    }
}
