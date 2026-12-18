package com.study.producer.metrics

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class OrderMetricsTest {

    private val registry = SimpleMeterRegistry()
    private val metrics = OrderMetrics(registry)

    @Test
    fun `cada metodo incrementa o seu contador`() {
        metrics.published()
        metrics.published()
        metrics.publishFailed()

        assertEquals(2.0, registry.counter("orders.published").count())
        assertEquals(1.0, registry.counter("orders.publish.failed").count())
    }

    @Test
    fun `os nomes publicados sao os esperados no Actuator`() {
        assertEquals("orders.published", OrderMetrics.ORDERS_PUBLISHED)
        assertEquals("orders.publish.failed", OrderMetrics.ORDERS_PUBLISH_FAILED)
    }
}
