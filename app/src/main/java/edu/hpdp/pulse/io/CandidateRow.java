package edu.hpdp.pulse.io;

import java.util.List;

/** One lifecycle step of a candidate. stationTimes holds the first trigger time of each station, in trigger order. */
public class CandidateRow {
    public String candidateId, state, catalogEventId;
    public long firstTriggerMs, stateEventMs, emittedWallMs;
    public List<String> stations;
    public List<Long> stationTimes;
    public Integer catalogVersion;

    public CandidateRow() {}

    public CandidateRow(String id, String state, long firstMs, List<String> stations, List<Long> times, long stateMs) {
        this.candidateId = id; this.state = state; this.firstTriggerMs = firstMs;
        this.stations = List.copyOf(stations); this.stationTimes = List.copyOf(times); this.stateEventMs = stateMs;
        this.emittedWallMs = System.currentTimeMillis();
    }
}
