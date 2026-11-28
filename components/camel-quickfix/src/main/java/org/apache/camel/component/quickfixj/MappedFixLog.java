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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.nio.ByteOrder;
import java.nio.MappedByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Objects;
import java.util.Set;

import org.quickfixj.CharsetSupport;
import quickfix.Log;

import static java.nio.channels.FileChannel.MapMode.READ_WRITE;
import static java.nio.file.StandardOpenOption.CREATE;
import static java.nio.file.StandardOpenOption.READ;
import static java.nio.file.StandardOpenOption.WRITE;

/**
 * An append-only pair of direction-specific FIX message logs. Supply one directory per complete session identity. The
 * event delegate receives administrative log events and is closed with this log.
 */
public final class MappedFixLog implements Log, Closeable {
    private static final Set<Path> OPEN = new HashSet<>();
    private final Path directory;
    private final FileChannel owner;
    private final Archive received;
    private final Archive sent;
    private final Log events;
    private boolean closed;

    /**
     * Opens both directions in an exclusively owned session directory. Ownership of the supplied event logger transfers
     * on successful construction.
     */
    public MappedFixLog(Path directory, Log events) throws IOException {
        this.directory = Files.createDirectories(directory).toRealPath();
        this.events = Objects.requireNonNull(events);
        synchronized (OPEN) {
            if (!OPEN.add(this.directory)) {
                throw new IOException("FIX archive already open: " + directory);
            }
        }
        try {
            owner = FileChannel.open(this.directory.resolve("archive.lock"), CREATE, READ, WRITE);
            try {
                if (owner.tryLock(0, 1, false) == null) {
                    throw new IOException("FIX archive owned by another process: " + directory);
                }
                received = new Archive(this.directory.resolve("received.fix"));
                try {
                    sent = new Archive(this.directory.resolve("sent.fix"));
                } catch (Throwable e) {
                    received.close();
                    throw e;
                }
            } catch (Throwable e) {
                owner.close();
                throw e;
            }
        } catch (Throwable e) {
            synchronized (OPEN) {
                OPEN.remove(this.directory);
            }
            throw e;
        }
    }

    @Override
    public void onIncoming(String frame) {
        received.append(frame);
    }

    @Override
    public void onOutgoing(String frame) {
        sent.append(frame);
    }

    @Override
    public void onEvent(String event) {
        events.onEvent(event);
    }

    @Override
    public void onErrorEvent(String event) {
        events.onErrorEvent(event);
    }

    @Override
    public void onWarnEvent(String event) {
        events.onWarnEvent(event);
    }

    @Override
    public void clear() {
        // Session resets clear the delegate's events and preserve the append-only message history.
        events.clear();
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        Closeable delegate = events instanceof Closeable closeable ? closeable : null;
        try (owner; delegate; received; sent) {
            try (FileLock guard = owner.lock(1, 1, false)) {
                received.finish();
                sent.finish();
            }
        } finally {
            synchronized (OPEN) {
                OPEN.remove(directory);
            }
        }
    }

    private static final class Archive implements Closeable {
        private static final int CHUNK = 64 << 20;
        private static final long MAGIC = 0x4649585441494c01L;
        private static final VarHandle LONGS
                = MethodHandles.byteBufferViewVarHandle(long[].class, ByteOrder.nativeOrder());
        private final FileChannel data;
        private final FileChannel index;
        private final MappedByteBuffer metadata;
        private MappedByteBuffer mapping;
        private long position;
        private long mappedStart = -1;
        private boolean finished;

        Archive(Path file) throws IOException {
            data = FileChannel.open(file, CREATE, READ, WRITE);
            try {
                index = FileChannel.open(file.resolveSibling(file.getFileName() + ".length"), CREATE, READ, WRITE);
                try {
                    long size = index.size();
                    if ((size == 0 && data.size() != 0) || (size != 0 && size != 16)) {
                        throw new IOException("Missing or invalid committed length for " + file);
                    }
                    metadata = index.map(READ_WRITE, 0, 16);
                    if (size == 0) {
                        LONGS.setRelease(metadata, 8, 0L);
                        LONGS.setRelease(metadata, 0, MAGIC);
                    } else {
                        position = (long) LONGS.getAcquire(metadata, 8);
                        if ((long) LONGS.getAcquire(metadata, 0) != MAGIC || position < 0 || position > data.size()) {
                            throw new IOException("Invalid FIX archive cursor for " + file);
                        }
                    }
                } catch (Throwable e) {
                    index.close();
                    throw e;
                }
            } catch (Throwable e) {
                data.close();
                throw e;
            }
        }

        synchronized void append(String message) {
            if (finished || !data.isOpen()) {
                throw new IllegalStateException("FIX archive is closed");
            }
            byte[] bytes = message.getBytes(CharsetSupport.getCharsetInstance());
            long at = position;
            try {
                for (int offset = 0; offset < bytes.length;) {
                    int within = (int) (at % CHUNK);
                    long start = at - within;
                    if (mappedStart != start) {
                        mapping = data.map(READ_WRITE, start, CHUNK);
                        mappedStart = start;
                    }
                    int count = Math.min(CHUNK - within, bytes.length - offset);
                    mapping.put(within, bytes, offset, count);
                    at += count;
                    offset += count;
                }
                LONGS.setRelease(metadata, 8, at);
                position = at;
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        synchronized void finish() throws IOException {
            finished = true;
            data.truncate(position);
        }

        @Override
        public synchronized void close() throws IOException {
            try (data; index) {
                // The last published length remains valid even if trimming an unused extent failed.
            }
        }
    }
}
