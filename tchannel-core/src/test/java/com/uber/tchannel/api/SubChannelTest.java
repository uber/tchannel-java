/*
 * Copyright (c) 2015 Uber Technologies, Inc.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to deal
 * in the Software without restriction, including without limitation the rights
 * to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
 * copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
 * OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN
 * THE SOFTWARE.
 */

package com.uber.tchannel.api;

import com.uber.tchannel.api.handlers.JSONRequestHandler;
import com.uber.tchannel.api.handlers.RawRequestHandler;
import com.uber.tchannel.api.handlers.ThriftRequestHandler;
import com.uber.tchannel.headers.ArgScheme;
import com.uber.tchannel.headers.TransportHeaders;
import com.uber.tchannel.messages.JsonRequest;
import com.uber.tchannel.messages.JsonResponse;
import com.uber.tchannel.messages.RawRequest;
import com.uber.tchannel.messages.RawResponse;
import com.uber.tchannel.messages.Request;
import com.uber.tchannel.messages.Response;
import com.uber.tchannel.messages.ThriftRequest;
import com.uber.tchannel.messages.ThriftResponse;
import com.uber.tchannel.messages.generated.HealthStatus;
import com.uber.tchannel.messages.generated.Meta;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.net.InetAddress;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;

/**
 * Tests for the "cn" (caller name) transport header set by {@link SubChannel#send}.
 */
public class SubChannelTest {

    private static final String SERVER_NAME = "server";
    private static final String CLIENT_NAME = "client";
    private static final String EXPLICIT_CALLER = "original-caller";
    private static final long TIMEOUT_MS = 10000;

    private final AtomicReference<String> callerName = new AtomicReference<>();

    private InetAddress host;
    private TChannel server;
    private TChannel client;
    private SubChannel subClient;

    @Before
    public void setUp() throws Exception {
        host = InetAddress.getByName(null);

        server = new TChannel.Builder(SERVER_NAME)
            .setServerHost(host)
            .build();
        server.makeSubChannel(SERVER_NAME)
            .register("raw", new RawRequestHandler() {
                @Override
                public RawResponse handleImpl(RawRequest request) {
                    captureCallerName(request);
                    return new RawResponse.Builder(request).build();
                }
            })
            .register("json", new JSONRequestHandler<String, String>() {
                @Override
                public JsonResponse<String> handleImpl(JsonRequest<String> request) {
                    captureCallerName(request);
                    return new JsonResponse.Builder<String>(request).setBody("ok").build();
                }
            })
            .register("thrift", new ThriftRequestHandler<Meta.health_args, Meta.health_result>() {
                @Override
                public ThriftResponse<Meta.health_result> handleImpl(ThriftRequest<Meta.health_args> request) {
                    captureCallerName(request);
                    return new ThriftResponse.Builder<Meta.health_result>(request)
                        .setBody(new Meta.health_result(new HealthStatus(true)))
                        .build();
                }
            });
        server.listen();

        client = new TChannel.Builder(CLIENT_NAME)
            .setServerHost(host)
            .build();
        subClient = client.makeSubChannel(SERVER_NAME);
    }

    @After
    public void tearDown() {
        if (client != null) {
            client.shutdown();
        }
        if (server != null) {
            server.shutdown();
        }
    }

    @Test
    public void testRawExplicitCallerNameIsPreserved() throws Exception {
        RawRequest request = new RawRequest.Builder(SERVER_NAME, "raw")
            .setTimeout(TIMEOUT_MS)
            .setTransportHeader(TransportHeaders.CALLER_NAME_KEY, EXPLICIT_CALLER)
            .setBody("hello")
            .build();

        assertCallerName(EXPLICIT_CALLER, request, subClient.send(request, host, server.getListeningPort()));
    }

    @Test
    public void testRawDefaultCallerName() throws Exception {
        RawRequest request = new RawRequest.Builder(SERVER_NAME, "raw")
            .setTimeout(TIMEOUT_MS)
            .setBody("hello")
            .build();

        assertCallerName(CLIENT_NAME, request, subClient.send(request, host, server.getListeningPort()));
    }

    @Test
    public void testRawCallerNameFromForwardedTransportHeaders() throws Exception {
        // a proxy forwarding an inbound request replaces the transport headers wholesale
        Map<String, String> forwarded = new HashMap<>();
        forwarded.put(TransportHeaders.ARG_SCHEME_KEY, ArgScheme.RAW.getScheme());
        forwarded.put(TransportHeaders.CALLER_NAME_KEY, EXPLICIT_CALLER);

        RawRequest request = new RawRequest.Builder(SERVER_NAME, "raw")
            .setTimeout(TIMEOUT_MS)
            .setTransportHeaders(forwarded)
            .setBody("hello")
            .build();

        assertCallerName(EXPLICIT_CALLER, request, subClient.send(request, host, server.getListeningPort()));
    }

    @Test
    public void testJsonExplicitCallerNameIsPreserved() throws Exception {
        JsonRequest<String> request = new JsonRequest.Builder<String>(SERVER_NAME, "json")
            .setTimeout(TIMEOUT_MS)
            .setTransportHeader(TransportHeaders.CALLER_NAME_KEY, EXPLICIT_CALLER)
            .setBody("hello")
            .build();

        assertCallerName(EXPLICIT_CALLER, request, subClient.send(request, host, server.getListeningPort()));
    }

    @Test
    public void testJsonDefaultCallerName() throws Exception {
        JsonRequest<String> request = new JsonRequest.Builder<String>(SERVER_NAME, "json")
            .setTimeout(TIMEOUT_MS)
            .setBody("hello")
            .build();

        assertCallerName(CLIENT_NAME, request, subClient.send(request, host, server.getListeningPort()));
    }

    @Test
    public void testThriftExplicitCallerNameIsPreserved() throws Exception {
        ThriftRequest<Meta.health_args> request = new ThriftRequest.Builder<Meta.health_args>(SERVER_NAME, "thrift")
            .setTimeout(TIMEOUT_MS)
            .setTransportHeader(TransportHeaders.CALLER_NAME_KEY, EXPLICIT_CALLER)
            .setBody(new Meta.health_args())
            .build();

        assertCallerName(EXPLICIT_CALLER, request, subClient.send(request, host, server.getListeningPort()));
    }

    @Test
    public void testThriftDefaultCallerName() throws Exception {
        ThriftRequest<Meta.health_args> request = new ThriftRequest.Builder<Meta.health_args>(SERVER_NAME, "thrift")
            .setTimeout(TIMEOUT_MS)
            .setBody(new Meta.health_args())
            .build();

        assertCallerName(CLIENT_NAME, request, subClient.send(request, host, server.getListeningPort()));
    }

    private void captureCallerName(Request request) {
        callerName.set(request.getTransportHeaders().get(TransportHeaders.CALLER_NAME_KEY));
    }

    private void assertCallerName(String expected, Request request, TFuture<? extends Response> future)
            throws Exception {
        Response response = future.get();
        assertEquals(expected, callerName.get());
        assertEquals(expected, request.getTransportHeaders().get(TransportHeaders.CALLER_NAME_KEY));
        response.release();
    }
}
