package edu.hpdp.pulse.uc1;

import java.io.Serializable;

/** Detector rule, filled from rules/rules_VERSION.json. A new rule_version is a new file, never a code change. */
public record Uc1Config(String ruleVersion, double onThreshold, double offThreshold,
                        long latenessMs, long maxGapMs, long dedupHorizonMs) implements Serializable {
}
