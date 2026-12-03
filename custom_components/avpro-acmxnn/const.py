"""Constants for the AVPro matrix switch integration."""
from typing import Final

# This is the internal name of the integration, it should also match the directory
# name for the integration.
DOMAIN: Final           = "avpro-acmxnn"
MANUFACTURER: Final     = "AVPro Edge"

WS_STATE_CONNECTED: Final      = "connected"
WS_STATE_DISCONNECTED: Final   = "disconnected"
WS_STATE_STARTING: Final       = "starting"
WS_STATE_STOPPED: Final        = "stopped"
WS_MAX_FAILED_ATTEMPTS: Final  = 5

OUTPUT_TYPE_VIDEO: Final       = "V"
OUTPUT_TYPE_AUDIO: Final       = "A"

DEFAULT_PORT: Final            = 23

TRANSPORT_WEBSOCKET: Final     = "websocket"
TRANSPORT_TELNET: Final        = "telnet"

TELNET_PROBE_TIMEOUT: Final    = 3   # seconds to collect replies while probing
TELNET_POLL_INTERVAL: Final    = 60  # seconds between route polls over telnet
