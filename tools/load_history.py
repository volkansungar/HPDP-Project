"""Loads the whole catalog feed (2000 -> 2020-01-15) into seis.catalog.history for UC3 training and evaluation.

The reference producer, unchanged except for the topic name and one heartbeat per 6 h instead of per minute."""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1", "producers"))
import catalog_producer as cp  # noqa: E402
cp.TOPIC, cp.MINUTE = "seis.catalog.history", 6 * 3_600_000
sys.argv += ["--start", "2000-01-01T00:00:00Z", "--end", "2020-01-15T00:00:00Z", "--speed", "max"]
cp.main()
