package com.amazonaws.services.kinesisanalytics.orchestrator;

import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentConfig;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentState;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentStatus;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ScoreResult;
import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.StringWriter;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class ExperimentReporter {

    private static final Logger LOG = LoggerFactory.getLogger(ExperimentReporter.class);
    private static final Gson GSON = new GsonBuilder().setPrettyPrinting().create();
    private static final SimpleDateFormat DATE_FMT = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss.SSSZ");

    private final ExperimentManager experimentManager;
    private final DiffStatisticsAPI diffStatisticsAPI;

    public ExperimentReporter(ExperimentManager experimentManager, DiffStatisticsAPI diffStatisticsAPI) {
        this.experimentManager = experimentManager;
        this.diffStatisticsAPI = diffStatisticsAPI;
    }

    public String generateReport(String experimentId) {
        ExperimentManager.ExperimentContext ctx = experimentManager.getContext(experimentId);
        ExperimentState state = experimentManager.getState(experimentId);

        if (ctx == null || state == null) {
            return GSON.toJson(errorReport(experimentId, "Experiment not found"));
        }

        Map<String, Object> report = new HashMap<>();
        report.put("reportType", "EXPERIMENT_AUDIT_REPORT");
        report.put("generatedAt", DATE_FMT.format(new Date()));
        report.put("reportVersion", "1.0");

        Map<String, Object> experimentInfo = buildExperimentInfo(ctx, state);
        report.put("experiment", experimentInfo);

        Map<String, Object> versionSummary = diffStatisticsAPI.getVersionStatistics(experimentId);
        report.put("versionStatistics", versionSummary);

        Map<String, Object> correlationAnalysis = diffStatisticsAPI.getScoreCorrelationAnalysis(experimentId);
        report.put("correlationAnalysis", correlationAnalysis);

        List<Map<String, Object>> pairwiseComparisons = buildPairwiseComparisons(experimentId, ctx);
        report.put("pairwiseComparisons", pairwiseComparisons);

        Map<String, Object> divergenceAnalysis = diffStatisticsAPI.getAnomalyDivergence(experimentId, 1.0);
        report.put("anomalyDivergence", divergenceAnalysis);

        List<String> auditEntries = experimentManager.getAuditLog().stream()
                .filter(e -> e.contains(experimentId))
                .collect(java.util.stream.Collectors.toList());
        report.put("auditTrail", auditEntries);
        report.put("auditTrailSize", auditEntries.size());

        Map<String, Object> conclusion = buildConclusion(ctx, state, pairwiseComparisons);
        report.put("conclusion", conclusion);

        String jsonReport = GSON.toJson(report);
        LOG.info("Generated audit report for experiment: {}, size: {} bytes",
                experimentId, jsonReport.length());
        return jsonReport;
    }

    public String generateSummaryReport(String experimentId) {
        ExperimentState state = experimentManager.getState(experimentId);
        if (state == null) {
            return GSON.toJson(errorReport(experimentId, "Experiment not found"));
        }

        Map<String, Object> summary = new HashMap<>();
        summary.put("reportType", "SUMMARY_REPORT");
        summary.put("generatedAt", DATE_FMT.format(new Date()));
        summary.put("experimentId", experimentId);
        summary.put("status", state.getStatus());
        summary.put("totalEvents", state.getTotalEventsProcessed());
        summary.put("versions", state.getEventsPerVersion());
        summary.put("meanScores", computeMeanScores(state));
        summary.put("lastCheckpoint", state.getCheckpointTimestamp());

        return GSON.toJson(summary);
    }

    public String generateComparisonReport(String experimentId, String versionA, String versionB) {
        Map<String, Object> comparison = diffStatisticsAPI.getVersionComparison(experimentId, versionA, versionB);

        Map<String, Object> report = new HashMap<>();
        report.put("reportType", "VERSION_COMPARISON_REPORT");
        report.put("generatedAt", DATE_FMT.format(new Date()));
        report.put("experimentId", experimentId);
        report.put("comparison", comparison);

        return GSON.toJson(report);
    }

    private Map<String, Object> buildExperimentInfo(ExperimentManager.ExperimentContext ctx,
                                                     ExperimentState state) {
        ExperimentConfig config = ctx.getConfig();
        Map<String, Object> info = new HashMap<>();
        info.put("experimentId", config.getExperimentId());
        info.put("experimentName", config.getExperimentName());
        info.put("description", config.getDescription());
        info.put("status", config.getStatus().toString());
        info.put("createdAt", DATE_FMT.format(new Date(config.getCreatedAt())));
        if (config.getStartedAt() > 0) {
            info.put("startedAt", DATE_FMT.format(new Date(config.getStartedAt())));
        }
        if (config.getStoppedAt() > 0) {
            info.put("stoppedAt", DATE_FMT.format(new Date(config.getStoppedAt())));
        }
        if (config.getStartedAt() > 0 && config.getStoppedAt() > 0) {
            long durationMs = config.getStoppedAt() - config.getStartedAt();
            info.put("durationSeconds", durationMs / 1000);
        }
        info.put("baselineVersionId", config.getBaselineVersionId());

        List<Map<String, Object>> versions = new ArrayList<>();
        for (var vcfg : config.getVersionConfigs()) {
            Map<String, Object> v = new HashMap<>();
            v.put("versionId", vcfg.getVersionId());
            v.put("description", vcfg.getDescription());
            v.put("numberOfTrees", vcfg.getNumberOfTrees());
            v.put("sampleSize", vcfg.getSampleSize());
            v.put("dimensions", vcfg.getDimensions());
            v.put("lambda", vcfg.getLambda());
            v.put("shingleSize", vcfg.getShingleSize());
            versions.add(v);
        }
        info.put("versionConfigs", versions);

        List<Map<String, Object>> trafficRules = new ArrayList<>();
        for (var rule : config.getTrafficRules()) {
            Map<String, Object> r = new HashMap<>();
            r.put("versionId", rule.getVersionId());
            r.put("weight", rule.getWeight());
            r.put("strategy", rule.getStrategy().toString());
            trafficRules.add(r);
        }
        info.put("trafficRules", trafficRules);

        info.put("totalEventsProcessed", state.getTotalEventsProcessed());

        return info;
    }

    private List<Map<String, Object>> buildPairwiseComparisons(String experimentId,
                                                                 ExperimentManager.ExperimentContext ctx) {
        List<Map<String, Object>> comparisons = new ArrayList<>();
        List<String> versions = ctx.getRcfManager().getRegisteredVersions();

        for (int i = 0; i < versions.size(); i++) {
            for (int j = i + 1; j < versions.size(); j++) {
                Map<String, Object> comp = diffStatisticsAPI.getVersionComparison(
                        experimentId, versions.get(i), versions.get(j));
                comparisons.add(comp);
            }
        }

        return comparisons;
    }

    private Map<String, Object> buildConclusion(ExperimentManager.ExperimentContext ctx,
                                                  ExperimentState state,
                                                  List<Map<String, Object>> comparisons) {
        Map<String, Object> conclusion = new HashMap<>();

        String bestVersion = ctx.getConfig().getBaselineVersionId();
        double bestScore = Double.MAX_VALUE;

        for (Map.Entry<String, Long> entry : state.getEventsPerVersion().entrySet()) {
            Double sum = state.getScoreSumPerVersion().get(entry.getKey());
            if (sum != null && entry.getValue() > 0) {
                double mean = sum / entry.getValue();
                if (mean < bestScore) {
                    bestScore = mean;
                    bestVersion = entry.getKey();
                }
            }
        }

        conclusion.put("recommendedVersion", bestVersion);
        conclusion.put("baselineVersion", ctx.getConfig().getBaselineVersionId());
        conclusion.put("isBaselineBest", bestVersion.equals(ctx.getConfig().getBaselineVersionId()));

        List<String> findings = new ArrayList<>();
        for (Map<String, Object> comp : comparisons) {
            Double meanDiff = (Double) comp.getOrDefault("meanDiff", 0.0);
            String vA = (String) comp.get("versionA");
            String vB = (String) comp.get("versionB");
            if (meanDiff != null && Math.abs(meanDiff) > 0.1) {
                findings.add(String.format("Version %s vs %s: mean diff=%.4f", vA, vB, meanDiff));
            }
        }
        conclusion.put("findings", findings);

        return conclusion;
    }

    private Map<String, Double> computeMeanScores(ExperimentState state) {
        Map<String, Double> meanScores = new HashMap<>();
        for (Map.Entry<String, Long> entry : state.getEventsPerVersion().entrySet()) {
            Double sum = state.getScoreSumPerVersion().get(entry.getKey());
            if (sum != null && entry.getValue() > 0) {
                meanScores.put(entry.getKey(), sum / entry.getValue());
            }
        }
        return meanScores;
    }

    private Map<String, Object> errorReport(String experimentId, String message) {
        Map<String, Object> error = new HashMap<>();
        error.put("error", message);
        error.put("experimentId", experimentId);
        return error;
    }
}
