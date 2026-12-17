package com.study.consumer.metrics

import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class OrderMetricsTest {

    private val registry = SimpleMeterRegistry()
    private val metrics = OrderMetrics(registry)

    @Test
    fun `cada metodo incrementa o seu contador`() {
        metrics.orderSaved()
        metrics.orderSaved()
        metrics.duplicateIgnored()
        metrics.sentToDlt()

        assertEquals(2.0, registry.counter("orders.saved").count())
        assertEquals(1.0, registry.counter("orders.duplicates").count())
        assertEquals(1.0, registry.counter("orders.dlt.published").count())
    }

    @Test
    fun `reprocessamento usa a tag result para separar os resultados`() {
        metrics.dltReprocessed("resent")
        metrics.dltReprocessed("resent")
        metrics.dltReprocessed("limit_reached")

        assertEquals(2.0, registry.counter("orders.dlt.reprocessed", "result", "resent").count())
        assertEquals(1.0, registry.counter("orders.dlt.reprocessed", "result", "limit_reached").count())
        assertEquals(0.0, registry.counter("orders.dlt.reprocessed", "result", "not_replayable").count())
    }

    @Test
    fun `os nomes publicados sao os esperados no Actuator`() {
        assertEquals("orders.saved", OrderMetrics.ORDERS_SAVED)
        assertEquals("orders.duplicates", OrderMetrics.ORDERS_DUPLICATES)
        assertEquals("orders.dlt.published", OrderMetrics.DLT_PUBLISHED)
        assertEquals("orders.dlt.reprocessed", OrderMetrics.DLT_REPROCESSED)
    }
}
