/*******************************************************************************
 * Copyright (c) 2026 Contributors to the Eclipse Foundation
 *
 * This program and the accompanying materials are made
 * available under the terms of the Eclipse Public License 2.0
 * which is available at https://www.eclipse.org/legal/epl-2.0/
 *
 * SPDX-License-Identifier: EPL-2.0
 *******************************************************************************/
package org.eclipse.kura.core.data.util;

import javax.net.SocketFactory;

import org.eclipse.kura.core.ssl.SSLSocketFactoryWrapper;
import org.eclipse.paho.client.mqttv3.MqttConnectOptions;

public final class MqttSocketFactory {

    private MqttSocketFactory() {
    }

    public static void configure(MqttConnectOptions options, SocketFactory factory) {
        options.setSocketFactory(factory);
        // Kura's wrapper applies its configured hostname policy to each socket.
        options.setHttpsHostnameVerificationEnabled(!(factory instanceof SSLSocketFactoryWrapper));
    }
}
