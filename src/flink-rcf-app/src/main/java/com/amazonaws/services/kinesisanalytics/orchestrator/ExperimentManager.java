package com.amazonaws.services.kinesisanalytics.orchestrator;

import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentConfig;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentState;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentStatus;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.RCFVersionConfig;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ScoreResult;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.TrafficRule;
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

public class ExperimentManager {

    private static final Logger LOG = LoggerFactory.getLogger(ExperimentManager.class);

    private final Map<String, ExperimentContext> experiments;
    private final Map<String, ExperimentState> experimentStates;
    private final List<String> auditLog;

    public ExperimentManager() {
        this.experiments = new ConcurrentHashMap<>();
        this.experimentStates = new ConcurrentHashMap<>();
        this.auditLog = Collections.synchronizedList(new ArrayList<>());
    }

    public ExperimentContext createExperiment(ExperimentConfig config, int baseDimensions) {
        String expId = config.getExperimentId();
        if (experiments.containsKey(expId)) {
            throw new IllegalStateException("Experiment already exists: " + expId);
        }

        VersionedRCFManager rcfManager = new VersionedRCFManager(expId);
        for (RCFVersionConfig vcfg : config.getVersionConfigs()) {
            rcfManager.registerVersion(vcfg, baseDimensions);
        }

        TrafficSplitter splitter = new TrafficSplitter();
        splitter.configure(config.getTrafficRules());

        EventCorrelator correlator = new EventCorrelator(
                config.getVersionConfigs().size(),
                300000
        );

        ExperimentContext context = new ExperimentContext(
                config, rcfManager, splitter, correlator
        );

        experiments.put(expId, context);
        experimentStates.put(expId, new ExperimentState(expId));

        config.setCreatedAt(System.currentTimeMillis());
        config.setStatus(ExperimentStatus.CREATED);

        audit("CREATE", expId, "Experiment created with " + config.getVersionConfigs().size() + " versions");
        LOG.info("Created experiment: {}", expId);

        return context;
    }

    public void startExperiment(String experimentId) {
        ExperimentContext ctx = getExperimentOrThrow(experimentId);
        ExperimentConfig config = ctx.getConfig();
        ExperimentState state = experimentStates.get(experimentId);

        if (config.getStatus() != ExperimentStatus.CREATED
                && config.getStatus() != ExperimentStatus.PAUSED
                && config.getStatus() != ExperimentStatus.RECOVERED) {
            throw new IllegalStateException(
                    "Cannot start experiment in state: " + config.getStatus());
        }

        config.setStatus(ExperimentStatus.RUNNING);
        config.setStartedAt(System.currentTimeMillis());
        state.setStatus(ExperimentStatus.RUNNING);

        audit("START", experimentId, "Experiment started");
        LOG.info("Started experiment: {}", experimentId);
    }

    public void pauseExperiment(String experimentId) {
        ExperimentContext ctx = getExperimentOrThrow(experimentId);
        ExperimentConfig config = ctx.getConfig();
        ExperimentState state = experimentStates.get(experimentId);

        if (config.getStatus() != ExperimentStatus.RUNNING) {
            throw new IllegalStateException(
                    "Cannot pause experiment in state: " + config.getStatus());
        }

        config.setStatus(ExperimentStatus.PAUSED);
        state.setStatus(ExperimentStatus.PAUSED);

        audit("PAUSE", experimentId, "Experiment paused");
        LOG.info("Paused experiment: {}", experimentId);
    }

    public ExperimentState stopExperiment(String experimentId) {
        ExperimentContext ctx = getExperimentOrThrow(experimentId);
        ExperimentConfig config = ctx.getConfig();
        ExperimentState state = experimentStates.get(experimentId);

        if (config.getStatus() != ExperimentStatus.RUNNING
                && config.getStatus() != ExperimentStatus.PAUSED) {
            throw new IllegalStateException(
                    "Cannot stop experiment in state: " + config.getStatus());
        }

        Map<String, byte[]> serialized = ctx.getRcfManager().serializeForests();
        state.setSerializedForests(serialized);

        config.setStatus(ExperimentStatus.STOPPED);
        config.setStoppedAt(System.currentTimeMillis());
        state.setStatus(ExperimentStatus.STOPPED);
        state.setCheckpointTimestamp(System.currentTimeMillis());

        audit("STOP", experimentId,
                "Experiment stopped, forests serialized (" + serialized.size() + " versions)");
        LOG.info("Stopped experiment: {}", experimentId);

        return state;
    }

    public ExperimentContext recoverExperiment(String experimentId, ExperimentState savedState) {
        if (experiments.containsKey(experimentId)) {
            throw new IllegalStateException("Experiment already active: " + experimentId);
        }

        ExperimentConfig config = new ExperimentConfig();
        config.setExperimentId(experimentId);
        config.setStatus(ExperimentStatus.RECOVERED);

        VersionedRCFManager rcfManager = new VersionedRCFManager(experimentId);
        rcfManager.deserializeForests(savedState.getSerializedForests());

        TrafficSplitter splitter = new TrafficSplitter();

        EventCorrelator correlator = new EventCorrelator(
                savedState.getSerializedForests().size(),
                300000
        );

        ExperimentContext context = new ExperimentContext(
                config, rcfManager, splitter, correlator
        );

        experiments.put(experimentId, context);
        experimentStates.put(experimentId, savedState);

        config.setStatus(ExperimentStatus.RECOVERED);

        audit("RECOVER", experimentId,
                "Experiment recovered with " + savedState.getSerializedForests().size() + " forest versions");
        LOG.info("Recovered experiment: {}", experimentId);

        return context;
    }

    public ExperimentState completeExperiment(String experimentId) {
        ExperimentState state = stopExperiment(experimentId);
        ExperimentContext ctx = experiments.get(experimentId);
        ctx.getConfig().setStatus(ExperimentStatus.COMPLETED);
        state.setStatus(ExperimentStatus.COMPLETED);

        audit("COMPLETE", experimentId, "Experiment completed, total events: "
                + state.getTotalEventsProcessed());
        LOG.info("Completed experiment: {}", experimentId);

        return state;
    }

    public void recordScore(String experimentId, ScoreResult result) {
        ExperimentState state = experimentStates.get(experimentId);
        if (state != null) {
            state.recordScore(result);
        }

        ExperimentContext ctx = experiments.get(experimentId);
        if (ctx != null) {
            ctx.getCorrelator().registerScore(result);
        }
    }

    public List<ScoreResult> scoreEvent(String experimentId, String correlationId, double[] point) {
        ExperimentContext ctx = getExperimentOrThrow(experimentId);
        if (ctx.getConfig().getStatus() != ExperimentStatus.RUNNING) {
            return Collections.emptyList();
        }

        List<String> targetVersions = ctx.getSplitter().routeAllVersions();
        List<ScoreResult> allResults = new ArrayList<>();

        for (String versionId : targetVersions) {
            try {
                ScoreResult result = ctx.getRcfManager().scoreSingleVersion(
                        versionId, correlationId, point);
                allResults.add(result);
                recordScore(experimentId, result);
            } catch (Exception e) {
                LOG.error("Error scoring version {} for experiment {}",
                        versionId, experimentId, e);
            }
        }

        return allResults;
    }

    public List<ScoreResult> scoreEventWithRouting(String experimentId,
                                                    String eventKey,
                                                    String correlationId,
                                                    double[] point) {
        ExperimentContext ctx = getExperimentOrThrow(experimentId);
        if (ctx.getConfig().getStatus() != ExperimentStatus.RUNNING) {
            return Collections.emptyList();
        }

        String targetVersion = ctx.getSplitter().route(eventKey);
        List<ScoreResult> allResults = ctx.getRcfManager().scoreAllVersions(correlationId, point);

        for (ScoreResult result : allResults) {
            result.addMetadata("routingTarget", targetVersion);
            recordScore(experimentId, result);
        }

        return allResults;
    }

    public ExperimentState getState(String experimentId) {
        return experimentStates.get(experimentId);
    }

    public ExperimentContext getContext(String experimentId) {
        return experiments.get(experimentId);
    }

    public List<String> listExperiments() {
        return new ArrayList<>(experiments.keySet());
    }

    public List<String> getAuditLog() {
        return Collections.unmodifiableList(auditLog);
    }

    public ExperimentState checkpoint(String experimentId) {
        ExperimentContext ctx = getExperimentOrThrow(experimentId);
        ExperimentState state = experimentStates.get(experimentId);

        Map<String, byte[]> serialized = ctx.getRcfManager().serializeForests();
        state.setSerializedForests(serialized);
        state.setCheckpointTimestamp(System.currentTimeMillis());

        audit("CHECKPOINT", experimentId, "State checkpointed");
        LOG.info("Checkpointed experiment: {}", experimentId);

        return state;
    }

    public byte[] serializeState(String experimentId) throws IOException {
        ExperimentState state = experimentStates.get(experimentId);
        if (state == null) {
            throw new IllegalArgumentException("No state for experiment: " + experimentId);
        }

        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        ObjectOutputStream oos = new ObjectOutputStream(baos);
        oos.writeObject(state);
        oos.close();
        return baos.toByteArray();
    }

    public ExperimentState deserializeState(byte[] data) throws IOException, ClassNotFoundException {
        ByteArrayInputStream bais = new ByteArrayInputStream(data);
        ObjectInputStream ois = new ObjectInputStream(bais);
        return (ExperimentState) ois.readObject();
    }

    private ExperimentContext getExperimentOrThrow(String experimentId) {
        ExperimentContext ctx = experiments.get(experimentId);
        if (ctx == null) {
            throw new IllegalArgumentException("Unknown experiment: " + experimentId);
        }
        return ctx;
    }

    private void audit(String action, String experimentId, String message) {
        String entry = String.format("[%s][%s][%s] %s",
                System.currentTimeMillis(), action, experimentId, message);
        auditLog.add(entry);
    }

    public static class ExperimentContext {

        private final ExperimentConfig config;
        private final VersionedRCFManager rcfManager;
        private final TrafficSplitter splitter;
        private final EventCorrelator correlator;

        public ExperimentContext(ExperimentConfig config,
                                 VersionedRCFManager rcfManager,
                                 TrafficSplitter splitter,
                                 EventCorrelator correlator) {
            this.config = config;
            this.rcfManager = rcfManager;
            this.splitter = splitter;
            this.correlator = correlator;
        }

        public ExperimentConfig getConfig() { return config; }
        public VersionedRCFManager getRcfManager() { return rcfManager; }
        public TrafficSplitter getSplitter() { return splitter; }
        public EventCorrelator getCorrelator() { return correlator; }
    }
}
