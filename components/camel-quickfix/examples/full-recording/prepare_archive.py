#!/usr/bin/env python3
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements. See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License. You may obtain a copy of the License at
#
# http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
"""Prepare a bounded region ahead of each MappedFixLog writer on Linux."""
import argparse
import fcntl
import mmap
import os
from pathlib import Path
import signal
import struct
import sys
import threading

CHUNK = 2 << 20
LEAD = 8 << 20
MAGIC = 0x4649585441494c01


def prepare(directory, state):
    try:
        guard = (directory / "archive.lock").open("rb")
    except FileNotFoundError:
        return
    with guard:
        # Cooperates with the Java writer's exclusive lock during clean truncation.
        fcntl.lockf(guard, fcntl.LOCK_SH, 1, 1)
        for name in ("sent.fix", "received.fix"):
            path = directory / name
            try:
                record = path.with_suffix(".fix.length").read_bytes()
            except FileNotFoundError:
                continue
            if len(record) < 16 or record == bytes(16):
                continue  # Writer is initialising a new archive.
            magic, pos = struct.unpack("=QQ", record)
            with path.open("r+b", buffering=0) as data:
                stat = os.fstat(data.fileno())
                if magic != MAGIC or pos > stat.st_size:
                    raise ValueError(f"invalid committed length in {path}")
                limit = stat.st_size // mmap.PAGESIZE * mmap.PAGESIZE
                target = min(limit, (pos + LEAD + CHUNK - 1) // CHUNK * CHUNK)
                identity = (stat.st_dev, stat.st_ino)
                previous, end = state.get(path, (identity, 0))
                if previous != identity or end > limit:
                    end = 0
                end = max(end, pos // CHUNK * CHUNK)
                while end < target:
                    size = min(target - end, CHUNK)
                    with mmap.mmap(data.fileno(), size, access=mmap.ACCESS_WRITE, offset=end) as window:
                        window.madvise(getattr(mmap, "MADV_POPULATE_WRITE", 23))
                        window.flush()
                    end += size
                state[path] = identity, end


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("session", type=Path, nargs="+", help="one or more session archive directories")
    args = parser.parse_args()
    if sys.platform != "linux":
        parser.error("requires Linux with MADV_POPULATE_WRITE")
    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    state = {}
    while not stop.is_set():
        for directory in args.session:
            prepare(directory, state)
        stop.wait(.04)


if __name__ == "__main__":
    main()
