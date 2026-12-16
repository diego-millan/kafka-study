package com.study.producer.config

import org.junit.jupiter.api.Test
import kotlin.test.assertEquals

class KafkaTopicConfigTest {

    @Test
    fun `descreve o topico orders com 3 particoes e 1 replica`() {
        val topic = KafkaTopicConfig("orders").ordersTopic()

        assertEquals("orders", topic.name())
        assertEquals(3, topic.numPartitions())
        assertEquals(1, topic.replicationFactor().toInt())
    }

    @Test
    fun `usa o nome do topico vindo da configuracao`() {
        assertEquals("pedidos-teste", KafkaTopicConfig("pedidos-teste").ordersTopic().name())
    }
}
