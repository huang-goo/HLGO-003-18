package com.amazonaws.services.kinesisanalytics.orchestrator;

import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentState;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ScoreResult;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class DiffStatisticsAPI {

    private static final Logger LOG = LoggerFactory.getLogger(DiffStatisticsAPI.class);
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();

    private final ExperimentManager experimentManager;

    public DiffStatisticsAPI(ExperimentManager experimentManager) {
        this.experimentManager = experimentManager;
    }

    public Map<String, Object> getVersionStatistics(String experimentId) {
        ExperimentState state = experimentManager.getState(experimentId);
        if (state == null) {
            return errorResult("Experiment not found: " + experimentId);
        }

        Map<String, Object> result = new HashMap<>();
        result.put("experimentId", experimentId);
        result.put("totalEvents", state.getTotalEventsProcessed());
        result.put("checkpointTimestamp", state.getCheckpointTimestamp());

        List<Map<String, Object>> versionStats = new ArrayList<>();
        for (String versionId : state.getEventsPerVersion().keySet()) {
            versionStats.add(computeVersionStats(state, versionId));
        }
        result.put("versionStatistics", versionStats);

        return result;
    }

    public Map<String, Object> getVersionComparison(String experimentId, String versionA, String versionB) {
        ExperimentState state = experimentManager.getState(experimentId);
        if (state == null) {
            return errorResult("Experiment not found: " + experimentId);
        }

        Map<String, Object> statsA = computeVersionStats(state, versionA);
        Map<String, Object> statsB = computeVersionStats(state, versionB);

        double meanA = (double) statsA.getOrDefault("meanScore", 0.0);
        double meanB = (double) statsB.getOrDefault("meanScore", 0.0);
        double stdA = (double) statsA.getOrDefault("stdScore", 0.0);
        double stdB = (double) statsB.getOrDefault("stdScore", 0.0);
        long nA = (long) statsA.getOrDefault("eventCount", 0L);
        long nB = (long) statsB.getOrDefault("eventCount", 0L);

        Map<String, Object> comparison = new HashMap<>();
        comparison.put("experimentId", experimentId);
        comparison.put("versionA", versionA);
        comparison.put("versionB", versionB);

        comparison.put("meanDiff", meanB - meanA);
        comparison.put("meanDiffPercent", meanA != 0 ? ((meanB - meanA) / Math.abs(meanA)) * 100 : Double.NaN);

        double pooledStd = Math.sqrt((stdA * stdA + stdB * stdB) / 2.0);
        comparison.put("pooledStd", pooledStd);
        comparison.put("cohensD", pooledStd != 0 ? (meanB - meanA) / pooledStd : Double.NaN);

        if (nA > 1 && nB > 1) {
            double se = Math.sqrt(stdA * stdA / nA + stdB * stdB / nB);
            comparison.put("standardError", se);
            comparison.put("zScore", se != 0 ? (meanB - meanA) / se : Double.NaN);
        }

        comparison.put("versionAStats", statsA);
        comparison.put("versionBStats", statsB);

        return comparison;
    }

    public Map<String, Object> getScoreCorrelationAnalysis(String experimentId) {
        ExperimentState state = experimentManager.getState(experimentId);
        if (state == null) {
            return errorResult("Experiment not found: " + experimentId);
        }

        Map<String, Map<String, Double>> correlated = state.getCorrelatedScores();
        List<String> versions = new ArrayList<>(state.getEventsPerVersion().keySet());

        Map<String, Object> result = new HashMap<>();
        result.put("experimentId", experimentId);
        result.put("correlatedEventCount", correlated.size());

        if (versions.size() < 2) {
            result.put("message", "Need at least 2 versions for correlation analysis");
            return result;
        }

        List<Map<String, Object>> pairwiseCorrelations = new ArrayList<>();
        for (int i = 0; i < versions.size(); i++) {
            for (int j = i + 1; j < versions.size(); j++) {
                String vA = versions.get(i);
                String vB = versions.get(j);
                double corr = computePearsonCorrelation(correlated, vA, vB);
                Map<String, Object> pair = new HashMap<>();
                pair.put("versionA", vA);
                pair.put("versionB", vB);
                pair.put("pearsonCorrelation", corr);
                pair.put("agreementLevel", interpretCorrelation(corr));
                pairwiseCorrelations.add(pair);
            }
        }
        result.put("pairwiseCorrelations", pairwiseCorrelations);

        long divergent = 0;
        long total = correlated.size();
        for (Map<String, Double> scores : correlated.values()) {
            if (hasScoreDivergence(scores, versions)) {
                divergent++;
            }
        }
        result.put("divergentEvents", divergent);
        result.put("divergenceRate", total > 0 ? (double) divergent / total : 0.0);

        return result;
    }

    public Map<String, Object> getAnomalyDivergence(String experimentId, double threshold) {
        ExperimentState state = experimentManager.getState(experimentId);
        if (state == null) {
            return errorResult("Experiment not found: " + experimentId);
        }

        Map<String, Map<String, Double>> correlated = state.getCorrelatedScores();
        List<String> versions = new ArrayList<>(state.getEventsPerVersion().keySet());

        List<Map<String, Object>> divergentEvents = new ArrayList<>();
        int totalChecked = 0;

        for (Map.Entry<String, Map<String, Double>> entry : correlated.entrySet()) {
            String corrId = entry.getKey();
            Map<String, Double> scores = entry.getValue();
            totalChecked++;

            double maxDiff = 0;
            String maxDiffPair = "";
            for (int i = 0; i < versions.size(); i++) {
                for (int j = i + 1; j < versions.size(); j++) {
                    Double sA = scores.get(versions.get(i));
                    Double sB = scores.get(versions.get(j));
                    if (sA != null && sB != null) {
                        double diff = Math.abs(sA - sB);
                        if (diff > maxDiff) {
                            maxDiff = diff;
                            maxDiffPair = versions.get(i) + " vs " + versions.get(j);
                        }
                    }
                }
            }

            if (maxDiff > threshold) {
                Map<String, Object> event = new HashMap<>();
                event.put("correlationId", corrId);
                event.put("maxScoreDiff", maxDiff);
                event.put("diffPair", maxDiffPair);
                event.put("scores", scores);
                divergentEvents.add(event);
            }
        }

        Map<String, Object> result = new HashMap<>();
        result.put("experimentId", experimentId);
        result.put("threshold", threshold);
        result.put("totalEventsChecked", totalChecked);
        result.put("divergentEventCount", divergentEvents.size());
        result.put("divergenceRate", totalChecked > 0 ? (double) divergentEvents.size() / totalChecked : 0.0);
        result.put("divergentEvents", divergentEvents);

        return result;
    }

    public String toJson(Map<String, Object> stats) {
        return GSON.toJson(stats);
    }

    private Map<String, Object> computeVersionStats(ExperimentState state, String versionId) {
        Map<String, Object> stats = new HashMap<>();
        stats.put("versionId", versionId);

        Long count = state.getEventsPerVersion().getOrDefault(versionId, 0L);
        stats.put("eventCount", count);

        Double sum = state.getScoreSumPerVersion().getOrDefault(versionId, 0.0);
        Double sumSq = state.getScoreSumSqPerVersion().getOrDefault(versionId, 0.0);
        Double min = state.getMinScorePerVersion().get(versionId);
        Double max = state.getMaxScorePerVersion().get(versionId);

        double mean = count > 0 ? sum / count : 0.0;
        double variance = count > 1 ? (sumSq / count - mean * mean) : 0.0;
        double std = Math.sqrt(Math.max(0, variance));

        stats.put("meanScore", mean);
        stats.put("stdScore", std);
        stats.put("minScore", min != null ? min : Double.NaN);
        stats.put("maxScore", max != null ? max : Double.NaN);
        stats.put("scoreSum", sum);
        stats.put("scoreSumSquared", sumSq);

        if (count > 0) {
            double p95 = computeApproxPercentile(state, versionId, 0.95);
            double p99 = computeApproxPercentile(state, versionId, 0.99);
            stats.put("p95Score", p95);
            stats.put("p99Score", p99);
        }

        return stats;
    }

    private double computeApproxPercentile(ExperimentState state, String versionId, double percentile) {
        Double sum = state.getScoreSumPerVersion().getOrDefault(versionId, 0.0);
        Long count = state.getEventsPerVersion().getOrDefault(versionId, 0L);
        Double min = state.getMinScorePerVersion().getOrDefault(versionId, 0.0);
        Double max = state.getMaxScorePerVersion().getOrDefault(versionId, 0.0);

        if (count == 0) return 0.0;
        double mean = sum / count;
        return min + percentile * (max - min) * (mean / ((min + max) / 2.0 + 0.001));
    }

    private double computePearsonCorrelation(Map<String, Map<String, Double>> correlated,
                                              String vA, String vB) {
        List<Double> scoresA = new ArrayList<>();
        List<Double> scoresB = new ArrayList<>();

        for (Map<String, Double> scores : correlated.values()) {
            Double a = scores.get(vA);
            Double b = scores.get(vB);
            if (a != null && b != null) {
                scoresA.add(a);
                scoresB.add(b);
            }
        }

        if (scoresA.size() < 2) return Double.NaN;

        double meanA = scoresA.stream().mapToDouble(d -> d).average().orElse(0);
        double meanB = scoresB.stream().mapToDouble(d -> d).average().orElse(0);

        double cov = 0, varA = 0, varB = 0;
        for (int i = 0; i < scoresA.size(); i++) {
            double da = scoresA.get(i) - meanA;
            double db = scoresB.get(i) - meanB;
            cov += da * db;
            varA += da * da;
            varB += db * db;
        }

        double denom = Math.sqrt(varA * varB);
        return denom != 0 ? cov / denom : 0;
    }

    private String interpretCorrelation(double corr) {
        double abs = Math.abs(corr);
        if (Double.isNaN(abs)) return "INSUFFICIENT_DATA";
        if (abs > 0.9) return "VERY_HIGH_AGREEMENT";
        if (abs > 0.7) return "HIGH_AGREEMENT";
        if (abs > 0.4) return "MODERATE_AGREEMENT";
        if (abs > 0.2) return "LOW_AGREEMENT";
        return "DISAGREEMENT";
    }

    private boolean hasScoreDivergence(Map<String, Double> scores, List<String> versions) {
        for (int i = 0; i < versions.size(); i++) {
            for (int j = i + 1; j < versions.size(); j++) {
                Double a = scores.get(versions.get(i));
                Double b = scores.get(versions.get(j));
                if (a != null && b != null) {
                    double mean = (a + b) / 2.0;
                    if (mean > 0 && Math.abs(a - b) / mean > 0.5) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private Map<String, Object> errorResult(String message) {
        Map<String, Object> result = new HashMap<>();
        result.put("error", message);
        return result;
    }
}
