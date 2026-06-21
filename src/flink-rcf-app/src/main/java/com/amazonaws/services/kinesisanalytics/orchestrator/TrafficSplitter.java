package com.amazonaws.services.kinesisanalytics.orchestrator;

import com.amazonaws.services.kinesisanalytics.orchestrator.model.TrafficRule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.NavigableMap;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;

public class TrafficSplitter {

    private static final Logger LOG = LoggerFactory.getLogger(TrafficSplitter.class);

    private final List<TrafficRule> rules;
    private final NavigableMap<Double, String> percentageRanges;
    private final ConcurrentHashMap<String, String> stickySessions;
    private volatile boolean configChanged;

    public TrafficSplitter() {
        this.rules = new ArrayList<>();
        this.percentageRanges = new TreeMap<>();
        this.stickySessions = new ConcurrentHashMap<>();
        this.configChanged = false;
    }

    public synchronized void configure(List<TrafficRule> newRules) {
        rules.clear();
        percentageRanges.clear();
        rules.addAll(newRules);
        rebuildPercentageRanges();
        configChanged = true;
        LOG.info("Traffic rules reconfigured with {} rules", newRules.size());
    }

    private void rebuildPercentageRanges() {
        percentageRanges.clear();
        double cumulative = 0.0;
        for (TrafficRule rule : rules) {
            if (rule.getStrategy() == TrafficRule.SplitStrategy.PERCENTAGE
                    || rule.getStrategy() == TrafficRule.SplitStrategy.HASH_BASED) {
                cumulative += rule.getWeight();
                percentageRanges.put(cumulative, rule.getVersionId());
            }
        }
        if (cumulative > 0 && Math.abs(cumulative - 1.0) > 0.001) {
            double scale = 1.0 / cumulative;
            NavigableMap<Double, String> scaled = new TreeMap<>();
            cumulative = 0.0;
            for (TrafficRule rule : rules) {
                if (rule.getStrategy() == TrafficRule.SplitStrategy.PERCENTAGE
                        || rule.getStrategy() == TrafficRule.SplitStrategy.HASH_BASED) {
                    cumulative += rule.getWeight() * scale;
                    scaled.put(cumulative, rule.getVersionId());
                }
            }
            percentageRanges.clear();
            percentageRanges.putAll(scaled);
        }
    }

    public String route(String eventKey) {
        if (rules.isEmpty()) {
            return null;
        }

        if (rules.size() == 1) {
            return rules.get(0).getVersionId();
        }

        for (TrafficRule rule : rules) {
            if (rule.getStrategy() == TrafficRule.SplitStrategy.STICKY_SESSION) {
                String assigned = stickySessions.get(eventKey);
                if (assigned != null) {
                    return assigned;
                }
            }
        }

        double hash = Math.abs(hashKey(eventKey));
        double normalized = hash / Integer.MAX_VALUE;

        NavigableMap.Entry<Double, String> entry = percentageRanges.higherEntry(normalized);
        if (entry == null) {
            if (!percentageRanges.isEmpty()) {
                entry = percentageRanges.firstEntry();
            } else {
                return rules.get(0).getVersionId();
            }
        }

        String targetVersion = entry.getValue();

        for (TrafficRule rule : rules) {
            if (rule.getStrategy() == TrafficRule.SplitStrategy.STICKY_SESSION) {
                stickySessions.put(eventKey, targetVersion);
                break;
            }
        }

        return targetVersion;
    }

    public List<String> routeAllVersions() {
        List<String> versions = new ArrayList<>();
        for (TrafficRule rule : rules) {
            versions.add(rule.getVersionId());
        }
        return versions;
    }

    private int hashKey(String key) {
        if (key == null) {
            return 0;
        }
        int hash = 1;
        for (int i = 0; i < key.length(); i++) {
            hash = 31 * hash + key.charAt(i);
        }
        return hash;
    }

    public List<TrafficRule> getRules() {
        return Collections.unmodifiableList(rules);
    }

    public boolean isConfigChanged() {
        boolean changed = configChanged;
        configChanged = false;
        return changed;
    }

    public void clearStickySessions() {
        stickySessions.clear();
    }
}
