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

import static org.eclipse.kura.configuration.ConfigurationService.KURA_SERVICE_PID;
import static org.osgi.framework.Constants.OBJECTCLASS;

import java.util.HashMap;
import java.util.Map;

import org.eclipse.kura.KuraException;
import org.eclipse.kura.cloud.CloudClient;
import org.eclipse.kura.cloud.CloudService;
import org.eclipse.kura.cloudconnection.CloudEndpoint;
import org.eclipse.kura.configuration.ConfigurableComponent;
import org.osgi.framework.BundleContext;
import org.osgi.framework.Filter;
import org.osgi.framework.InvalidSyntaxException;
import org.osgi.framework.ServiceReference;
import org.osgi.service.component.ComponentContext;
import org.osgi.util.tracker.ServiceTracker;
import org.osgi.util.tracker.ServiceTrackerCustomizer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class CloudCat implements ConfigurableComponent {

    private static final Logger logger = LoggerFactory.getLogger(CloudCat.class);

    private final Map<ServiceReference<Object>, Object> services = new HashMap<>();
    private ServiceTracker<Object, Object> tracker;
    private CloudCatOptions options;
    private ServicePair currentPair;
    private Runnable stopRelays;

    private record ServicePair(ServiceReference<Object> first, ServiceReference<Object> second, boolean endpoint) {
    }

    protected void activate(ComponentContext ctx, Map<String, Object> properties) {
        updated(ctx, properties);
    }

    protected void updated(ComponentContext ctx, Map<String, Object> properties) {
        deactivate(ctx);
        try {
            CloudCatOptions configured = CloudCatOptions.parseOptions(properties);
            if (configured.isRelayEnabled()) {
                openTracker(ctx.getBundleContext(), configured);
            }
        } catch (InvalidSyntaxException | NullPointerException | IllegalArgumentException e) {
            logger.error("Invalid CloudCat configuration", e);
        }
    }

    protected void deactivate(ComponentContext ctx) {
        synchronized (this) {
            this.options = null;
            stopCurrentPair();
            this.services.clear();
        }
        if (this.tracker != null) {
            this.tracker.close();
            this.tracker = null;
        }
    }

    private void openTracker(BundleContext context, CloudCatOptions configured) throws InvalidSyntaxException {
        String first = escapeFilterValue(configured.getFirstCloudServicePid());
        String second = escapeFilterValue(configured.getSecondCloudServicePid());
        Filter filter = context.createFilter("(&(|(" + OBJECTCLASS + "=" + CloudService.class.getName() + ")("
                + OBJECTCLASS + "=" + CloudEndpoint.class.getName() + "))(|(" + KURA_SERVICE_PID + "=" + first + ")("
                + KURA_SERVICE_PID + "=" + second + ")))");
        synchronized (this) {
            this.options = configured;
        }
        this.tracker = new ServiceTracker<>(context, filter, new ServiceTrackerCustomizer<>() {

            @Override
            public Object addingService(ServiceReference<Object> reference) {
                Object service = context.getService(reference);
                if (service == null) {
                    return null;
                }
                synchronized (CloudCat.this) {
                    if (CloudCat.this.options == configured) {
                        CloudCat.this.services.put(reference, service);
                        reconcile(configured);
                    }
                }
                return service;
            }

            @Override
            public void modifiedService(ServiceReference<Object> reference, Object service) {
                synchronized (CloudCat.this) {
                    if (CloudCat.this.options == configured) {
                        reconcile(configured);
                    }
                }
            }

            @Override
            public void removedService(ServiceReference<Object> reference, Object service) {
                synchronized (CloudCat.this) {
                    if (CloudCat.this.options == configured) {
                        CloudCat.this.services.remove(reference);
                        reconcile(configured);
                    }
                }
                context.ungetService(reference);
            }
        });
        this.tracker.open();
    }

    private static String escapeFilterValue(String value) {
        return value.replace("\\", "\\\\").replace("*", "\\*").replace("(", "\\(").replace(")", "\\)");
    }

    private ServiceReference<Object> select(String pid, boolean endpoint) {
        return this.services.entrySet().stream()
                .filter(entry -> pid.equals(entry.getKey().getProperty(KURA_SERVICE_PID)))
                .filter(entry -> endpoint
                        ? entry.getValue() instanceof CloudEndpoint && Boolean.TRUE.equals(
                                entry.getKey().getProperty(CloudEndpointRelay.KAPUA_PASSIVE_SUBSCRIPTIONS))
                        : entry.getValue() instanceof CloudService)
                .map(Map.Entry::getKey)
                .max(ServiceReference::compareTo)
                .orElse(null);
    }

    private void reconcile(CloudCatOptions configured) {
        String firstPid = configured.getFirstCloudServicePid();
        String secondPid = configured.getSecondCloudServicePid();
        ServiceReference<Object> first = select(firstPid, true);
        ServiceReference<Object> second = select(secondPid, true);
        boolean endpoint = first != null && second != null;
        if (!endpoint) {
            first = select(firstPid, false);
            second = select(secondPid, false);
        }
        if (first == null || second == null) {
            stopCurrentPair();
            return;
        }

        ServicePair pair = new ServicePair(first, second, endpoint);
        if (pair.equals(this.currentPair)) {
            return;
        }
        stopCurrentPair();
        try {
            if (endpoint) {
                startEndpoints(configured, (CloudEndpoint) this.services.get(first), (CloudEndpoint) this.services.get(second));
            } else {
                startClients(configured, (CloudService) this.services.get(first), (CloudService) this.services.get(second));
            }
            this.currentPair = pair;
            logger.info("CloudCat relay started using {}", endpoint ? "CloudEndpoint" : "CloudService");
        } catch (KuraException | RuntimeException e) {
            stopCurrentPair();
            logger.warn("Could not start CloudCat relay for the configured connection pair", e);
        }
    }

    private void startEndpoints(CloudCatOptions configured, CloudEndpoint first, CloudEndpoint second) {
        CloudEndpointRelay forward = new CloudEndpointRelay(first, configured.getFirstCloudClientAppId(), second,
                configured.getSecondCloudClientAppId(), configured.getFirstCloudClientDataSubscriptions(),
                configured.getFirstCloudClientControlSubscriptions());
        CloudEndpointRelay reverse = new CloudEndpointRelay(second, configured.getSecondCloudClientAppId(), first,
                configured.getFirstCloudClientAppId(), configured.getSecondCloudClientDataSubscriptions(),
                configured.getSecondCloudClientControlSubscriptions());
        this.stopRelays = () -> {
            try {
                forward.stop();
            } finally {
                reverse.stop();
            }
        };
        forward.start();
        reverse.start();
    }

    private void startClients(CloudCatOptions configured, CloudService first, CloudService second) throws KuraException {
        CloudClient firstClient = first.newCloudClient(configured.getFirstCloudClientAppId());
        CloudClient secondClient;
        try {
            secondClient = second.newCloudClient(configured.getSecondCloudClientAppId());
        } catch (KuraException | RuntimeException e) {
            firstClient.release();
            throw e;
        }

        CloudClientRelay forward = new CloudClientRelay(firstClient, secondClient,
                configured.getFirstCloudClientDataSubscriptions(), configured.getFirstCloudClientControlSubscriptions());
        CloudClientRelay reverse = new CloudClientRelay(secondClient, firstClient,
                configured.getSecondCloudClientDataSubscriptions(), configured.getSecondCloudClientControlSubscriptions());
        this.stopRelays = () -> {
            try {
                stopClient(forward, firstClient);
            } finally {
                stopClient(reverse, secondClient);
            }
        };
        startClient(forward);
        startClient(reverse);
    }

    private static void startClient(CloudClientRelay relay) {
        relay.listen();
        if (relay.isConnected()) {
            relay.subscribe();
        }
    }

    private static void stopClient(CloudClientRelay relay, CloudClient client) {
        try {
            relay.unlisten();
            if (relay.isConnected()) {
                relay.unsubscribe();
            }
        } finally {
            client.release();
        }
    }

    private void stopCurrentPair() {
        Runnable stop = this.stopRelays;
        this.currentPair = null;
        this.stopRelays = null;
        if (stop != null) {
            try {
                stop.run();
            } catch (RuntimeException e) {
                logger.warn("Could not stop CloudCat relay cleanly", e);
            }
        }
    }
}
