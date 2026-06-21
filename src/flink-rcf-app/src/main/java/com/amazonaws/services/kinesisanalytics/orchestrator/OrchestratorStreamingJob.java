package com.amazonaws.services.kinesisanalytics.orchestrator;

import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentConfig;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentState;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ExperimentStatus;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.RCFVersionConfig;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.ScoreResult;
import com.amazonaws.services.kinesisanalytics.orchestrator.model.TrafficRule;
import com.amazonaws.services.kinesisanalytics.runtime.KinesisAnalyticsRuntime;
import com.amazonaws.services.kinesisanalytics.utils.ParameterToolUtils;
import com.amazonaws.services.timestream.TimestreamInitializer;
import com.amazonaws.services.timestream.TimestreamPoint;
import com.amazonaws.services.timestream.TimestreamSink;
import com.amazonaws.services.timestreamwrite.model.MeasureValueType;
import com.google.gson.Gson;
import com.google.gson.JsonElement;

import org.apache.flink.api.common.functions.RichMapFunction;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.LocalStreamEnvironment;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.connectors.kinesis.FlinkKinesisConsumer;
import org.apache.flink.streaming.connectors.kinesis.config.AWSConfigConstants;
import org.apache.flink.streaming.connectors.kinesis.config.ConsumerConfigConstants;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

public class OrchestratorStreamingJob {

    private static final String DEFAULT_STREAM_NAME = "tep-ingest";
    private static final String DEFAULT_REGION_NAME = "eu-central-1";

    public static DataStream<String> createKinesisSource(StreamExecutionEnvironment env,
                                                          ParameterTool parameter) throws Exception {
        Properties kinesisConsumerConfig = new Properties();
        kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_REGION,
                parameter.get("KinesisRegion", DEFAULT_REGION_NAME));
        kinesisConsumerConfig.setProperty(AWSConfigConstants.AWS_CREDENTIALS_PROVIDER, "AUTO");

        String adaptiveReadSettingStr = parameter.get("SHARD_USE_ADAPTIVE_READS", "false");
        if (adaptiveReadSettingStr.equals("true")) {
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_USE_ADAPTIVE_READS, "true");
        } else {
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_INTERVAL_MILLIS,
                    parameter.get("SHARD_GETRECORDS_INTERVAL_MILLIS", "1000"));
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.SHARD_GETRECORDS_MAX,
                    parameter.get("SHARD_GETRECORDS_MAX", "10000"));
            kinesisConsumerConfig.setProperty(ConsumerConfigConstants.STREAM_INITIAL_POSITION, "LATEST");
        }

        return env.addSource(new FlinkKinesisConsumer<>(
                parameter.get("InputStreamName", DEFAULT_STREAM_NAME),
                new SimpleStringSchema(),
                kinesisConsumerConfig)).name("KinesisSource");
    }

    private static ExperimentConfig buildExperimentConfig(ParameterTool parameter) {
        String expId = parameter.get("ExperimentId", "exp-default");
        String expName = parameter.get("ExperimentName", "Default A/B Experiment");
        String baselineVersion = parameter.get("BaselineVersionId", "v1");

        ExperimentConfig config = new ExperimentConfig();
        config.setExperimentId(expId);
        config.setExperimentName(expName);
        config.setBaselineVersionId(baselineVersion);

        String versionConfigsStr = parameter.get("VersionConfigs",
                "v1:50:256:4:0.00001220703125:42:1:false,"
                        + "v2:100:512:4:0.0000244140625:123:1:false");

        String[] versionParts = versionConfigsStr.split(";");
        if (versionParts.length == 1 && versionParts[0].contains(",")) {
            versionParts = versionParts[0].split("(?<=\\D),(?=\\w+:)");
        }

        for (String vStr : versionParts) {
            String[] parts = vStr.trim().split(":");
            if (parts.length >= 8) {
                RCFVersionConfig vcfg = new RCFVersionConfig(
                        parts[0].trim(),
                        Integer.parseInt(parts[1].trim()),
                        Integer.parseInt(parts[2].trim()),
                        Integer.parseInt(parts[3].trim()),
                        Double.parseDouble(parts[4].trim()),
                        Integer.parseInt(parts[5].trim()),
                        Integer.parseInt(parts[6].trim()),
                        Boolean.parseBoolean(parts[7].trim())
                );
                config.getVersionConfigs().add(vcfg);
            }
        }

        String trafficRulesStr = parameter.get("TrafficRules", "v1:0.5:PERCENTAGE,v2:0.5:PERCENTAGE");
        String[] ruleParts = trafficRulesStr.split(",");
        for (String rStr : ruleParts) {
            String[] parts = rStr.trim().split(":");
            if (parts.length >= 3) {
                TrafficRule rule = new TrafficRule(
                        parts[0].trim(),
                        Double.parseDouble(parts[1].trim()),
                        TrafficRule.SplitStrategy.valueOf(parts[2].trim())
                );
                config.getTrafficRules().add(rule);
            }
        }

        return config;
    }

    @SuppressWarnings("serial")
    public static class OrchestratorMapFunction extends RichMapFunction<String, List<TimestreamPoint>> {

        private final ExperimentConfig experimentConfig;
        private transient ExperimentManager experimentManager;
        private transient DiffStatisticsAPI diffStatisticsAPI;
        private transient ExperimentReporter experimentReporter;
        private transient Gson gson;

        public OrchestratorMapFunction(ExperimentConfig config) {
            this.experimentConfig = config;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            experimentManager = new ExperimentManager();
            diffStatisticsAPI = new DiffStatisticsAPI(experimentManager);
            experimentReporter = new ExperimentReporter(experimentManager, diffStatisticsAPI);
            gson = new Gson();

            int baseDimensions = experimentConfig.getVersionConfigs().get(0).getDimensions()
                    / experimentConfig.getVersionConfigs().get(0).getShingleSize();

            experimentManager.createExperiment(experimentConfig, baseDimensions);
            experimentManager.startExperiment(experimentConfig.getExperimentId());

            com.amazonaws.services.kinesisanalytics.operators.AnomalyJsonToTimestreamPayloadFn
                    .tepMeasureVariables(null);
        }

        @Override
        public List<TimestreamPoint> map(String jsonString) throws Exception {
            String expId = experimentConfig.getExperimentId();

            HashMap<String, Object> map = gson.fromJson(jsonString,
                    new com.google.common.reflect.TypeToken<HashMap<String, JsonElement>>() {
                    }.getType());

            Map<String, String> timestreamMeasures = new HashMap<>(map.size());
            TimestreamPoint container = new TimestreamPoint();
            container.setTime(Instant.now().toEpochMilli());
            container.setTimeUnit("MILLISECONDS");
            container.addDimension("factory", "test-factory-1");
            container.addDimension("experiment_id", expId);

            List<String> measureKeys = new ArrayList<>();
            List<Double> measureValues = new ArrayList<>();

            for (Map.Entry<String, Object> entry : map.entrySet()) {
                String key = entry.getKey();
                String value = entry.getValue().toString();
                try {
                    double dval = Double.parseDouble(value);
                    measureKeys.add(key);
                    measureValues.add(dval);
                    timestreamMeasures.put(key, value);
                } catch (NumberFormatException e) {
                    container.addDimension(key, value);
                }
            }

            double[] point = new double[measureValues.size()];
            for (int i = 0; i < measureValues.size(); i++) {
                point[i] = measureValues.get(i);
            }

            String correlationId = java.util.UUID.randomUUID().toString();
            String eventKey = container.getDimensions().toString();

            List<ScoreResult> results = experimentManager.scoreEventWithRouting(
                    expId, eventKey, correlationId, point);

            for (ScoreResult result : results) {
                String scoreKey = "anomaly_score_" + result.getVersionId();
                timestreamMeasures.put(scoreKey, String.valueOf(result.getAnomalyScore()));
                timestreamMeasures.put("correlation_id_" + result.getVersionId(), result.getCorrelationId());
            }

            return timestreamMeasures.entrySet().stream()
                    .map(measure -> new TimestreamPoint(container, measure.getKey(),
                            measure.getValue(), MeasureValueType.DOUBLE))
                    .collect(Collectors.toList());
        }

        @Override
        public void close() throws Exception {
            if (experimentManager != null && experimentConfig != null) {
                String expId = experimentConfig.getExperimentId();
                try {
                    experimentManager.completeExperiment(expId);
                } catch (Exception e) {
                    // ignore
                }
            }
            super.close();
        }

        public DiffStatisticsAPI getDiffStatisticsAPI() {
            return diffStatisticsAPI;
        }

        public ExperimentReporter getExperimentReporter() {
            return experimentReporter;
        }

        public ExperimentManager getExperimentManager() {
            return experimentManager;
        }
    }

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setRestartStrategy(RestartStrategies.fixedDelayRestart(
                5, Time.of(10, TimeUnit.SECONDS)));

        ParameterTool parameter;
        if (env instanceof LocalStreamEnvironment) {
            parameter = ParameterToolUtils.fromArgsAndApplicationProperties(args);
        } else {
            Map<String, Properties> applicationProperties = KinesisAnalyticsRuntime.getApplicationProperties();
            Properties flinkProperties = applicationProperties.get("FlinkApplicationProperties");
            if (flinkProperties == null) {
                throw new RuntimeException("Unable to load FlinkApplicationProperties from KDA Runtime.");
            }
            parameter = ParameterToolUtils.fromApplicationProperties(flinkProperties);
        }

        ArrayList<String> params = new ArrayList<>();
        String nl = "\n";
        params.add(nl + "InputStreamName: " + parameter.get("InputStreamName") + nl);
        params.add("TimeStreamRegion: " + parameter.get("TimeStreamRegion") + nl);
        params.add("TimeStreamDbName: " + parameter.get("TimeStreamDbName") + nl);
        params.add("TimeStreamTableName: " + parameter.get("TimeStreamTableName") + nl);
        params.add("ExperimentId: " + parameter.get("ExperimentId") + nl);
        params.add("VersionConfigs: " + parameter.get("VersionConfigs") + nl);
        params.add("TrafficRules: " + parameter.get("TrafficRules") + nl);
        System.out.println("ORCHESTRATOR PARAMETERS: " + nl + params);

        String region = parameter.get("TimeStreamRegion", "eu-central-1").toString();
        String databaseName = parameter.get("TimeStreamDbName", "kdaflink").toString();
        String tableName = parameter.get("TimeStreamTableName", "kinesisdata1").toString();
        int batchSize = Integer.parseInt(parameter.get("TimeStreamIngestBatchSize", "50"));

        TimestreamInitializer timestreamInitializer = new TimestreamInitializer(region);
        timestreamInitializer.createDatabase(databaseName);
        timestreamInitializer.createTable(databaseName, tableName);

        ExperimentConfig experimentConfig = buildExperimentConfig(parameter);

        DataStream<String> input = createKinesisSource(env, parameter);

        DataStream<List<TimestreamPoint>> scoredStream = input
                .map(new OrchestratorMapFunction(experimentConfig))
                .name("OrchestratorScorer");

        scoredStream.addSink(new TimestreamSink(region, databaseName, tableName, batchSize))
                .name("TimeStreamSink");

        System.out.println(env.getExecutionPlan());
        env.execute("Model Version Orchestrator - Multi-Version RCF A/B Experiment");
    }
}
