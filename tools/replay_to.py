"""Runs the reference waveform producer unchanged, but into a chosen topic (tests stay out of the canonical one).

usage: replay_to.py TOPIC <waveform_producer arguments>"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "course-assets-v1", "producers"))
import waveform_producer as wp  # noqa: E402

wp.TOPIC = sys.argv.pop(1)
wp.main()
