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
package com.uber.tchannel.handlers;

import com.uber.tchannel.api.ResponseCode;
import com.uber.tchannel.headers.ArgScheme;
import com.uber.tchannel.messages.Response;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.channel.ChannelFuture;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.util.ReferenceCountUtil;
import org.junit.Test;

import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

public class MessageFragmenterTest {

    private static final String OVERSIZED_HEADER_KEY = "key";
    private static final String OVERSIZED_HEADER_VALUE = repeat('a', 256);

    @Test
    public void testResponseWithOversizedTransportHeaderIsRejectedAndReleased() {
        EmbeddedChannel channel = new EmbeddedChannel(new MessageFragmenter());

        ByteBuf arg2 = Unpooled.buffer().writeBytes(new byte[] {1, 2, 3});
        ByteBuf arg3 = Unpooled.buffer().writeBytes(new byte[] {4, 5, 6});
        Map<String, String> headers = new HashMap<>();
        headers.put(OVERSIZED_HEADER_KEY, OVERSIZED_HEADER_VALUE);
        Response response = Response.build(ArgScheme.RAW, 1L, ResponseCode.OK, headers, arg2, arg3);

        ChannelFuture future = channel.writeAndFlush(response);

        assertTrue(future.isDone());
        assertNotNull("Encoding an oversized transport header must fail", future.cause());
        assertNull("No corrupt frame may be written", channel.readOutbound());

        // The response buffers must not leak when the frame is rejected
        assertEquals(0, arg2.refCnt());
        assertEquals(0, arg3.refCnt());

        channel.finishAndReleaseAll();
    }

    @Test
    public void testResponseIsReleasedExactlyOnceOnSuccess() {
        EmbeddedChannel channel = new EmbeddedChannel(new MessageFragmenter());

        ByteBuf arg2 = Unpooled.buffer().writeBytes(new byte[] {1, 2, 3});
        ByteBuf arg3 = Unpooled.buffer().writeBytes(new byte[] {4, 5, 6});
        Map<String, String> headers = new HashMap<>();
        headers.put("key", "value");
        Response response = Response.build(ArgScheme.RAW, 1L, ResponseCode.OK, headers, arg2, arg3);

        ChannelFuture future = channel.writeAndFlush(response);

        assertTrue(future.isDone());
        assertNull(future.cause());
        Object frame = channel.readOutbound();
        assertNotNull(frame);
        assertNull(channel.readOutbound());

        // The frame owns the remaining reference to the args. Once it is released, the response buffers must
        // be fully released: a second release of the response would fail here.
        ReferenceCountUtil.release(frame);
        assertEquals(0, arg2.refCnt());
        assertEquals(0, arg3.refCnt());

        channel.finishAndReleaseAll();
    }

    private static String repeat(char c, int count) {
        char[] chars = new char[count];
        Arrays.fill(chars, c);
        return new String(chars);
    }
}
