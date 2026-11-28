/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.camel.component.quickfixj;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import quickfix.Log;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

class MappedFixLogTest {
    @TempDir
    Path directory;

    @Test
    void recoverTheCommittedPrefixAndKeepDirectionsSeparate() throws Exception {
        Log events = mock(Log.class);
        try (MappedFixLog log = new MappedFixLog(directory, events)) {
            log.onOutgoing("35=D\001");
            log.onIncoming("35=8\001");
            log.clear();
            log.onEvent("logon");
            assertThrows(IOException.class, () -> new MappedFixLog(directory, events));
        }
        verify(events).clear();
        verify(events).onEvent("logon");
        // Simulate the unused tail of an uncleanly stopped mapping.
        Files.write(directory.resolve("sent.fix"), new byte[97], StandardOpenOption.APPEND);
        try (MappedFixLog resumed = new MappedFixLog(directory, events)) {
            resumed.onOutgoing("35=5\001");
        }
        assertArrayEquals("35=D\00135=5\001".getBytes(StandardCharsets.US_ASCII),
                Files.readAllBytes(directory.resolve("sent.fix")));
        assertEquals("35=8\001", Files.readString(directory.resolve("received.fix")));
    }

    @Test
    void refuseMissingOrInvalidCommittedLength() throws Exception {
        Files.writeString(directory.resolve("sent.fix"), "recorded");
        assertThrows(IOException.class, () -> new MappedFixLog(directory, mock(Log.class)));
        byte[] invalid = ByteBuffer.allocate(16).order(ByteOrder.nativeOrder())
                .putLong(0x4649585441494c01L).putLong(5000).array();
        Files.write(directory.resolve("sent.fix.length"), invalid);
        assertThrows(IOException.class, () -> new MappedFixLog(directory, mock(Log.class)));
        assertEquals("recorded", Files.readString(directory.resolve("sent.fix")));
    }
}
