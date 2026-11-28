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
import struct
import sys
import tempfile
import unittest
from pathlib import Path

from prepare_archive import CHUNK, LEAD, MAGIC, prepare


@unittest.skipUnless(sys.platform.startswith("linux"), "Linux writable page population")
class PreparationTest(unittest.TestCase):
    def test_bounded_headroom_keeps_contents_and_length(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            (root / "archive.lock").touch()
            path = root / "sent.fix"
            frame = b"8=FIX.4.4\x019=5\x0135=D\x01"
            with path.open("wb") as f:
                f.write(frame)
                f.truncate(4 * LEAD)
            cursor = root / "sent.fix.length"
            cursor.write_bytes(struct.pack("=QQ", MAGIC, len(frame)))
            state = {}
            prepare(root, state)
            self.assertEqual(LEAD + CHUNK, state[path][1])
            cursor.write_bytes(struct.pack("=QQ", MAGIC, CHUNK + 5))
            prepare(root, state)
            self.assertEqual(LEAD + 2 * CHUNK, state[path][1])
            self.assertEqual(4 * LEAD, path.stat().st_size)
            with path.open("rb") as f:
                self.assertEqual(frame, f.read(len(frame)))
            cursor.write_bytes(struct.pack("=QQ", MAGIC, 5 * LEAD))
            with self.assertRaises(ValueError):
                prepare(root, state)
