package edu.hpdp.pulse.io;

/** One record of seis.catalog.feed. type: publication, slot_tick or heartbeat; timeMs is its event time. */
public class CatalogMsg {
    public String type, eventId;
    public int version;
    public long timeMs, originMs;
    public double lat, lon, depthKm, magnitude;

    public CatalogMsg() {}
}
