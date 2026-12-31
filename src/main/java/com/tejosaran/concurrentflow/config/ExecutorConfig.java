package com.tejosaran.concurrentflow.config;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.util.concurrent.*;

@Configuration
public class ExecutorConfig {

    @Value("${app.processing.core-pool-size}")
    private int corePoolSize;

    @Value("${app.processing.max-pool-size}")
    private int maxPoolSize;

    @Value("${app.processing.queue-capacity}")
    private int queueCapacity;

    @Value("${app.processing.keep-alive-seconds}")
    private long keepAliveSeconds;

    @Bean(name = "chunkExecutor", destroyMethod = "shutdown")
    public ExecutorService chunkExecutor() {

        return new ThreadPoolExecutor(
                corePoolSize,
                maxPoolSize,
                keepAliveSeconds,
                TimeUnit.SECONDS,
                new ArrayBlockingQueue<>(queueCapacity),
                Thread.ofPlatform()
                        .name("chunk-worker-", 1)
                        .factory(),
                new ThreadPoolExecutor.CallerRunsPolicy());
    }
}