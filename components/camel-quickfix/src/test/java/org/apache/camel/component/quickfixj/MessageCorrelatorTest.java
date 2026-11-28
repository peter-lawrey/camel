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

import java.util.concurrent.Callable;

import org.apache.camel.CamelContext;
import org.apache.camel.Exchange;
import org.apache.camel.ExchangePattern;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.DefaultExchange;
import org.junit.jupiter.api.Test;
import quickfix.Message;
import quickfix.SessionID;
import quickfix.field.ClOrdID;
import quickfix.field.MsgType;
import quickfix.field.SenderCompID;
import quickfix.field.TargetCompID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

class MessageCorrelatorTest {
    private final SessionID session = new SessionID("FIX.4.4", "VENUE", "BUY");
    private final MessageCorrelator correlator = new MessageCorrelator();

    @Test
    void overlappingRulesAndCustomPredicatesStillMatch() throws Exception {
        try (CamelContext context = new DefaultCamelContext()) {
            MessagePredicate exact = new MessagePredicate(session, "8").withField(ClOrdID.FIELD, "one");
            MessagePredicate custom = new MessagePredicate(session, "D") {
                @Override
                public boolean evaluate(Message message) {
                    return true;
                }
            }.withField(ClOrdID.FIELD, "different");
            Callable<Message> a = register(context, exact);
            Callable<Message> b = register(context, custom);
            Callable<Message> c = register(context, exact);
            Message report = report("one", "VENUE");
            correlator.onEvent(QuickfixjEventCategory.AppMessageReceived, session, report);
            assertSame(report, a.call());
            assertSame(report, b.call());
            assertSame(report, c.call());
            assertEquals(0, correlator.pendingReplies());
        }
    }

    @Test
    void indexedReplyStillChecksHeadersAndAdditionalCriteria() throws Exception {
        try (CamelContext context = new DefaultCamelContext()) {
            MessagePredicate criteria = new MessagePredicate(session, "8").withField(ClOrdID.FIELD, "one");
            Callable<Message> reply = register(context, criteria);
            criteria.withField(55, "IBM");
            correlator.onEvent(QuickfixjEventCategory.AppMessageReceived, session, report("two", "VENUE"));
            correlator.onEvent(QuickfixjEventCategory.AppMessageReceived, session, report("one", "OTHER"));
            correlator.onEvent(QuickfixjEventCategory.AppMessageReceived, session, report("one", "VENUE"));
            assertEquals(1, correlator.pendingReplies());
            Message report = report("one", "VENUE");
            report.setString(55, "IBM");
            correlator.onEvent(QuickfixjEventCategory.AppMessageReceived, session, report);
            assertSame(report, reply.call());
            assertEquals(0, correlator.pendingReplies());
        }
    }

    private Callable<Message> register(CamelContext context, MessagePredicate predicate) {
        Exchange exchange = new DefaultExchange(context, ExchangePattern.InOut);
        exchange.setProperty(QuickfixjProducer.CORRELATION_CRITERIA_KEY, predicate);
        return correlator.getReply(exchange);
    }

    private Message report(String id, String sender) {
        Message m = new Message();
        m.getHeader().setString(SenderCompID.FIELD, sender);
        m.getHeader().setString(TargetCompID.FIELD, "BUY");
        m.getHeader().setString(MsgType.FIELD, "8");
        m.setString(ClOrdID.FIELD, id);
        return m;
    }
}
