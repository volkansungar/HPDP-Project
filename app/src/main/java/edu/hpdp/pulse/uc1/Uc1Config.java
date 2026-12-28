package edu.hpdp.pulse.uc1;

import java.io.Serializable;

/** Detector rule. A new rule_version is a new instance, never a code change. */
public record Uc1Config(String ruleVersion, double onThreshold, double offThreshold,
                        long latenessMs, long maxGapMs, long dedupHorizonMs) implements Serializable {
    public static Uc1Config v1(long latenessMs) {
        return new Uc1Config("v1", 4.0, 1.5, latenessMs, 1000, 600_000);
    }
}
