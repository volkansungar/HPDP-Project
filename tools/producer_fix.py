"""Imports the reference waveform producer with one bug fixed, without editing the course package.

On days with overlapping miniSEED records two chunks can share send time, start and station; heapq then compares
the chunk dicts and crashes (first seen on 2019-07-15). Such chunks now compare by their samples. Both are still
sent, and UC1 counts the second one as a duplicate."""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1", "producers"))
import waveform_producer as wp  # noqa: E402


class Chunk(dict):
    def __lt__(self, other):
        return self["samples"] < other["samples"]


_original = wp.sh.miniseed_to_chunks
wp.sh.miniseed_to_chunks = lambda *a, **k: [Chunk(c) for c in _original(*a, **k)]
