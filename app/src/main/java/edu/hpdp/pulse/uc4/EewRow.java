package edu.hpdp.pulse.uc4;

import java.util.*;

/** UC4 features of one PRELIMINARY candidate. */
public class EewRow {
    public String candidateId;
    public long eventMs, thirdChunkArrivalWallMs, readyWallMs;
    public List<String> stations;
    public List<Long> triggerTimes;
    public Map<String, Double> features;

    public EewRow() {}
}
