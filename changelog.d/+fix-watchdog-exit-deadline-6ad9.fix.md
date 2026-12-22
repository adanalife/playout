A watchdog or fatal pipeline error now ends the process within 20 seconds even when the teardown hangs; a clip read that never returned left the pod running, not ready, and never restarted.
