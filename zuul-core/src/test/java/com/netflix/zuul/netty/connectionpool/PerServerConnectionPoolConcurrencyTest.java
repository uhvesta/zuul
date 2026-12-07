/*
 * Copyright 2026 Netflix, Inc.
 *
 *      Licensed under the Apache License, Version 2.0 (the "License");
 *      you may not use this file except in compliance with the License.
 *      You may obtain a copy of the License at
 *
 *          http://www.apache.org/licenses/LICENSE-2.0
 *
 *      Unless required by applicable law or agreed to in writing, software
 *      distributed under the License is distributed on an "AS IS" BASIS,
 *      WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *      See the License for the specific language governing permissions and
 *      limitations under the License.
 */

package com.netflix.zuul.netty.connectionpool;

import static org.assertj.core.api.Assertions.assertThat;

import com.netflix.appinfo.InstanceInfo;
import com.netflix.client.config.DefaultClientConfigImpl;
import com.netflix.spectator.api.NoopRegistry;
import com.netflix.spectator.api.Registry;
import com.netflix.zuul.discovery.DiscoveryResult;
import com.netflix.zuul.origins.OriginName;
import io.netty.channel.DefaultEventLoop;
import io.netty.channel.EventLoop;
import java.net.InetSocketAddress;
import java.util.Deque;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.Test;

class PerServerConnectionPoolConcurrencyTest {

    @Test
    void concurrentGetPoolForEventLoopReturnsSameDeque() throws Exception {
        Registry registry = new NoopRegistry();
        OriginName originName = OriginName.fromVipAndApp("whatever", "whatever-secure");
        InstanceInfo instanceInfo = InstanceInfo.Builder.newBuilder()
                .setIPAddr("127.0.0.1")
                .setPort(7001)
                .setAppName("whatever")
                .build();
        DiscoveryResult discoveryResult = DiscoveryResult.from(instanceInfo, true);
        DefaultClientConfigImpl clientConfig = new DefaultClientConfigImpl();
        ConnectionPoolConfig connectionPoolConfig = new ConnectionPoolConfigImpl(originName, clientConfig);

        PerServerConnectionPool pool = new PerServerConnectionPool(
                discoveryResult,
                new InetSocketAddress("127.0.0.1", 7001),
                null,
                null,
                connectionPoolConfig,
                clientConfig,
                registry.counter("c1"),
                registry.counter("c2"),
                registry.counter("c3"),
                registry.counter("c4"),
                registry.counter("c5"),
                registry.counter("c6"),
                registry.counter("c7"),
                registry.counter("c8"),
                registry.timer("t1"),
                new AtomicInteger(),
                new AtomicInteger());

        EventLoop eventLoop = new DefaultEventLoop();
        try {
            CountDownLatch ready = new CountDownLatch(2);
            CountDownLatch go = new CountDownLatch(1);
            AtomicReference<Deque<PooledConnection>> d1 = new AtomicReference<>();
            AtomicReference<Deque<PooledConnection>> d2 = new AtomicReference<>();

            Thread t1 = new Thread(() -> {
                ready.countDown();
                try {
                    go.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                d1.set(pool.getPoolForEventLoop(eventLoop));
            });
            Thread t2 = new Thread(() -> {
                ready.countDown();
                try {
                    go.await();
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
                d2.set(pool.getPoolForEventLoop(eventLoop));
            });

            t1.start();
            t2.start();
            ready.await();
            go.countDown();
            t1.join();
            t2.join();

            assertThat(d1.get()).isNotNull();
            assertThat(d1.get()).isSameAs(d2.get());
        } finally {
            eventLoop.shutdownGracefully().sync();
        }
    }
}
