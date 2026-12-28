"""Runs the reference waveform producer into a chosen topic (tests stay out of the canonical one).

usage: replay_to.py TOPIC <waveform_producer arguments>"""
import sys
from producer_fix import wp

wp.TOPIC = sys.argv.pop(1)
wp.main()
