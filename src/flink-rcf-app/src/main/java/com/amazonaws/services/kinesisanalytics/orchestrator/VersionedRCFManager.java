package com.amazonaws.services.kinesisanalytics.orchestrator;

import com.amazon.randomcutforest.RandomCutForest;
import com.amazon.randomcutforest.util.ShingleBuilder;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.RCFVersionConfig;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ScoreResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class VersionedRCFManager {

    private static final Logger LOG = LoggerFactory.getLogger(VersionedRCFManager.class);

    private final Map<String, RandomCutForest> forests;
    private final Map<String, ShingleBuilder> shingleBuilders;
    private final Map<String, RCFVersionConfig> configs;
    private final String experimentId;

    public VersionedRCFManager(String experimentId) {
        this.experimentId = experimentId;
        this.forests = new ConcurrentHashMap<>();
        this.shingleBuilders = new ConcurrentHashMap<>();
        this.configs = new ConcurrentHashMap<>();
    }

    public void registerVersion(RCFVersionConfig config, int baseDimensions) {
        configs.put(config.getVersionId(), config);

        int shingledDimensions = baseDimensions * config.getShingleSize();
        RandomCutForest forest = RandomCutForest.builder()
                .numberOfTrees(config.getNumberOfTrees())
                .sampleSize(config.getSampleSize())
                .dimensions(shingledDimensions)
                .lambda(config.getLambda())
                .randomSeed(config.getRandomSeed())
                .build();

        ShingleBuilder shingleBuilder = new ShingleBuilder(
                baseDimensions,
                config.getShingleSize(),
                config.isShingleCyclic()
        );

        forests.put(config.getVersionId(), forest);
        shingleBuilders.put(config.getVersionId(), shingleBuilder);
        LOG.info("Registered RCF version: {} with {} trees, sample size {}, dimensions {}",
                config.getVersionId(), config.getNumberOfTrees(),
                config.getSampleSize(), shingledDimensions);
    }

    public List<ScoreResult> scoreAllVersions(String correlationId, double[] point) {
        List<ScoreResult> results = new ArrayList<>();
        long timestamp = System.currentTimeMillis();

        for (Map.Entry<String, RandomCutForest> entry : forests.entrySet()) {
            String versionId = entry.getKey();
            RandomCutForest forest = entry.getValue();
            ShingleBuilder shingleBuilder = shingleBuilders.get(versionId);

            double[] pointCopy = new double[point.length];
            System.arraycopy(point, 0, pointCopy, 0, point.length);

            shingleBuilder.addPoint(pointCopy);

            double score;
            if (shingleBuilder.isFull()) {
                double[] shingle = new double[shingleBuilder.getShingledPointSize()];
                shingleBuilder.getShingle(shingle);
                score = forest.getAnomalyScore(shingle);
                forest.update(shingle);
            } else {
                score = 0.0;
            }

            ScoreResult result = new ScoreResult(correlationId, experimentId, versionId, score, timestamp);
            results.add(result);
        }

        return results;
    }

    public ScoreResult scoreSingleVersion(String versionId, String correlationId, double[] point) {
        RandomCutForest forest = forests.get(versionId);
        ShingleBuilder shingleBuilder = shingleBuilders.get(versionId);

        if (forest == null || shingleBuilder == null) {
            throw new IllegalArgumentException("Unknown RCF version: " + versionId);
        }

        long timestamp = System.currentTimeMillis();
        double[] pointCopy = new double[point.length];
        System.arraycopy(point, 0, pointCopy, 0, point.length);

        shingleBuilder.addPoint(pointCopy);

        double score;
        if (shingleBuilder.isFull()) {
            double[] shingle = new double[shingleBuilder.getShingledPointSize()];
            shingleBuilder.getShingle(shingle);
            score = forest.getAnomalyScore(shingle);
            forest.update(shingle);
        } else {
            score = 0.0;
        }

        return new ScoreResult(correlationId, experimentId, versionId, score, timestamp);
    }

    public RandomCutForest getForest(String versionId) {
        return forests.get(versionId);
    }

    public ShingleBuilder getShingleBuilder(String versionId) {
        return shingleBuilders.get(versionId);
    }

    public List<String> getRegisteredVersions() {
        return new ArrayList<>(forests.keySet());
    }

    public RCFVersionConfig getConfig(String versionId) {
        return configs.get(versionId);
    }

    public boolean hasVersion(String versionId) {
        return forests.containsKey(versionId);
    }

    public void removeVersion(String versionId) {
        forests.remove(versionId);
        shingleBuilders.remove(versionId);
        configs.remove(versionId);
        LOG.info("Removed RCF version: {}", versionId);
    }

    public Map<String, byte[]> serializeForests() {
        Map<String, byte[]> serialized = new HashMap<>();
        for (Map.Entry<String, RandomCutForest> entry : forests.entrySet()) {
            try {
                ByteArrayOutputStream baos = new ByteArrayOutputStream();
                ObjectOutputStream oos = new ObjectOutputStream(baos);
                oos.writeObject(entry.getValue());
                oos.close();
                serialized.put(entry.getKey(), baos.toByteArray());
            } catch (IOException e) {
                LOG.error("Failed to serialize forest for version: {}", entry.getKey(), e);
            }
        }
        return serialized;
    }

    @SuppressWarnings("unchecked")
    public void deserializeForests(Map<String, byte[]> serializedForests) {
        for (Map.Entry<String, byte[]> entry : serializedForests.entrySet()) {
            String versionId = entry.getKey();
            try {
                ByteArrayInputStream bais = new ByteArrayInputStream(entry.getValue());
                ObjectInputStream ois = new ObjectInputStream(bais);
                RandomCutForest forest = (RandomCutForest) ois.readObject();
                forests.put(versionId, forest);
                LOG.info("Recovered RCF forest for version: {}", versionId);
            } catch (IOException | ClassNotFoundException e) {
                LOG.error("Failed to deserialize forest for version: {}", versionId, e);
            }
        }
    }

    public int getVersionCount() {
        return forests.size();
    }
}
