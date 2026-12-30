A taken HTTP port now ends playout with exit code 1 before GStreamer starts, instead of sometimes aborting (SIGABRT) inside GLib on the way out.
