package com.study.producer.config

import org.apache.kafka.clients.admin.NewTopic
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder

/**
 * Descreve os tópicos que a aplicação precisa. O NewTopic é só uma "ficha":
 * quem fala com o Kafka é o KafkaAdmin, que o Spring Boot já cria sozinho.
 * Se o tópico já existe, nada acontece; se não existe, ele é criado ao subir a API.
 */
@Configuration
class KafkaTopicConfig(
    @Value("\${app.kafka.topic}") private val topic: String,
) {
    @Bean
    fun ordersTopic(): NewTopic =
        TopicBuilder.name(topic)
            .partitions(3)
            .replicas(1) // só há um broker no Docker
            .build()
}
