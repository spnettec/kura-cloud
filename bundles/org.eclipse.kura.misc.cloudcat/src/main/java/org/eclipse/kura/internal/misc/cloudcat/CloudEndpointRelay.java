/*******************************************************************************
 * Copyright (c) 2017, 2026 Eurotech and/or its affiliates and others
 *
 * This program and the accompanying materials are made
 * available under the terms of the Eclipse Public License 2.0
 * which is available at https://www.eclipse.org/legal/epl-2.0/
 *
 * SPDX-License-Identifier: EPL-2.0
 *
 * Contributors:
 *  Eurotech
 *******************************************************************************/
package org.eclipse.kura.internal.misc.cloudcat;

import java.util.List;
import java.util.Map;

import org.eclipse.kura.KuraException;
import org.eclipse.kura.cloudconnection.CloudEndpoint;
import org.eclipse.kura.cloudconnection.message.KuraMessage;
import org.eclipse.kura.cloudconnection.subscriber.listener.CloudSubscriberListener;
import org.eclipse.kura.message.KuraPayload;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class CloudEndpointRelay {

    static final String KAPUA_PASSIVE_SUBSCRIPTIONS = "cloud.endpoint.kapua.passive.subscriptions";

    private static final Logger logger = LoggerFactory.getLogger(CloudEndpointRelay.class);
    private static final String FORWARDED_METRIC = "_fwd";
    private static final int DEFAULT_PRIORITY = 5;

    private final CloudEndpoint source;
    private final String sourceAppId;
    private final CloudEndpoint target;
    private final String targetAppId;
    private final List<CloudCatSubscription> dataSubscriptions;
    private final List<CloudCatSubscription> controlSubscriptions;
    private final CloudSubscriberListener dataDelivery = message -> relay(message, false);
    private final CloudSubscriberListener controlDelivery = message -> relay(message, true);
    private final CloudSubscriberListener transportSubscription = new CloudSubscriberListener() {
        @Override
        public void onMessageArrived(KuraMessage message) {
            // The application-level listeners handle delivery once even when topic filters overlap.
        }
    };

    private volatile boolean running;

    CloudEndpointRelay(CloudEndpoint source, String sourceAppId, CloudEndpoint target, String targetAppId,
            List<CloudCatSubscription> dataSubscriptions, List<CloudCatSubscription> controlSubscriptions) {
        this.source = source;
        this.sourceAppId = sourceAppId;
        this.target = target;
        this.targetAppId = targetAppId;
        this.dataSubscriptions = dataSubscriptions;
        this.controlSubscriptions = controlSubscriptions;
    }

    void start() {
        this.running = true;
        this.source.registerSubscriber(Map.of("APP_ID", this.sourceAppId, "CONTROL", false, "KAPUA_PASSIVE", true),
                this.dataDelivery);
        this.source.registerSubscriber(Map.of("APP_ID", this.sourceAppId, "CONTROL", true, "KAPUA_PASSIVE", true),
                this.controlDelivery);
        subscribe(this.dataSubscriptions, false);
        subscribe(this.controlSubscriptions, true);
    }

    void stop() {
        this.running = false;
        this.source.unregisterSubscriber(this.controlDelivery);
        this.source.unregisterSubscriber(this.dataDelivery);
        this.source.unregisterSubscriber(this.transportSubscription);
    }

    private void subscribe(List<CloudCatSubscription> subscriptions, boolean control) {
        for (CloudCatSubscription subscription : subscriptions) {
            this.source.registerSubscriber(Map.of("APP_ID", this.sourceAppId, "APP_TOPIC", subscription.getTopic(),
                    "QOS", subscription.getQos(), "CONTROL", control), this.transportSubscription);
        }
    }

    private void relay(KuraMessage message, boolean control) {
        KuraPayload payload = message.getPayload();
        Map<String, Object> properties = message.getProperties();
        if (!this.running || payload == null || Boolean.TRUE.equals(payload.getMetric(FORWARDED_METRIC))
                || !(properties.get("appTopic") instanceof String topic)
                || !(properties.get("QOS") instanceof Integer qos)
                || !(properties.get("RETAIN") instanceof Boolean retained)) {
            return;
        }

        KuraPayload forwarded = new KuraPayload();
        forwarded.setTimestamp(payload.getTimestamp());
        forwarded.setPosition(payload.getPosition());
        forwarded.setBody(payload.getBody());
        payload.metrics().forEach(forwarded::addMetric);
        forwarded.addMetric(FORWARDED_METRIC, true);

        try {
            this.target.publish(new KuraMessage(forwarded, Map.of("APP_ID", this.targetAppId, "APP_TOPIC", topic,
                    "QOS", qos, "RETAIN", retained, "PRIORITY", DEFAULT_PRIORITY, "CONTROL", control)));
        } catch (KuraException e) {
            logger.warn("Failed to relay incoming message on application topic {}", topic, e);
        }
    }
}
