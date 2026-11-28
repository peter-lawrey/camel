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

import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import org.apache.camel.Exchange;
import org.apache.camel.ExchangeTimedOutException;
import quickfix.Message;
import quickfix.SessionID;
import quickfix.field.ClOrdID;

public class MessageCorrelator implements QuickfixjEventListener {
    public static final long DEFAULT_CORRELATION_TIMEOUT = 1000L;
    private final Set<Reply> pending = new LinkedHashSet<>();
    private final Map<String, Reply> byClOrdID = new HashMap<>();
    private Reply[] snapshot;

    public synchronized Callable<Message> getReply(Exchange exchange) {
        MessagePredicate criteria = (MessagePredicate) exchange.getProperty(QuickfixjProducer.CORRELATION_CRITERIA_KEY);
        if (criteria == null) {
            throw new IllegalArgumentException(
                    "An InOut exchange needs the " + QuickfixjProducer.CORRELATION_CRITERIA_KEY
                                               + " exchange property (a MessagePredicate) to match the reply."
                                               + " Set the property, or send the message with the InOnly exchange pattern.");
        }
        long timeout = exchange.getProperty(QuickfixjProducer.CORRELATION_TIMEOUT_KEY, DEFAULT_CORRELATION_TIMEOUT, Long.class);
        Reply reply = new Reply(exchange, criteria, timeout);
        pending.add(reply);
        if (reply.key != null) {
            byClOrdID.putIfAbsent(reply.key, reply);
        }
        snapshot = null;
        return reply;
    }

    public synchronized void cancelReply(Exchange exchange) {
        pending.removeIf(reply -> {
            if (reply.exchange != exchange) {
                return false;
            }
            byClOrdID.remove(reply.key, reply);
            snapshot = null;
            return true;
        });
    }

    synchronized int pendingReplies() {
        return pending.size();
    }

    private synchronized boolean remove(Reply reply) {
        if (!pending.remove(reply)) {
            return false;
        }
        byClOrdID.remove(reply.key, reply);
        snapshot = null;
        return true;
    }

    @Override
    public void onEvent(QuickfixjEventCategory eventCategory, SessionID sessionID, Message message) throws Exception {
        if (message == null) {
            return;
        }
        Reply exact = null;
        Reply[] candidates = null;
        synchronized (this) {
            if (pending.isEmpty()) {
                return;
            }
            if (pending.size() == byClOrdID.size()) {
                if (message.isSetField(ClOrdID.FIELD)) {
                    exact = byClOrdID.get(message.getString(ClOrdID.FIELD));
                }
            } else {
                // A broad predicate, custom evaluate(), or overlapping key must see the same event
                // in registration order. Never invoke user predicates while holding the registry lock.
                if (snapshot == null) {
                    snapshot = pending.toArray(Reply[]::new);
                }
                candidates = snapshot;
            }
        }
        if (candidates != null) {
            for (Reply reply : candidates) {
                reply.match(message);
            }
        } else if (exact != null) {
            exact.match(message);
        }
    }

    private final class Reply extends CountDownLatch implements Callable<Message> {
        private final Exchange exchange;
        private final MessagePredicate criteria;
        private final String key;
        private final long timeout;
        private Message message;

        Reply(Exchange exchange, MessagePredicate criteria, long timeout) {
            super(1);
            this.exchange = exchange;
            this.criteria = criteria;
            this.key = criteria.requiredClOrdID();
            this.timeout = timeout;
        }

        void match(Message candidate) {
            if (criteria.evaluate(candidate) && remove(this)) {
                message = candidate;
                countDown();
            }
        }

        @Override
        public Message call() throws Exception {
            try {
                if (!await(timeout, TimeUnit.MILLISECONDS)) {
                    throw new ExchangeTimedOutException(exchange, timeout);
                }
                return message;
            } finally {
                if (getCount() != 0) {
                    remove(this);
                }
            }
        }
    }
}
