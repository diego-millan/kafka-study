package com.study.consumer.dlt

import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.ByteArrayDeserializer
import org.apache.kafka.common.serialization.StringDeserializer
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration

@Configuration
class DltReaderConfig(
    @Value("\${app.kafka.topic}") private val topic: String,
    @Value("\${spring.kafka.bootstrap-servers}") private val bootstrapServers: String,
    @Value("\${app.kafka.dlt.group-id}") private val groupId: String,
) {
    /**
     * Cria um consumer novo a cada leitura. Não é um bean ConsumerFactory de propósito:
     * isso faria o Spring Boot trocar o consumer do @KafkaListener por este (que lê bytes).
     */
    @Bean
    fun dltReader(): DltReader = DltReader(
        consumerSupplier = {
            KafkaConsumer(
                mapOf<String, Any>(
                    ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
                    ConsumerConfig.GROUP_ID_CONFIG to groupId,
                    ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG to false,
                    ConsumerConfig.AUTO_OFFSET_RESET_CONFIG to "earliest",
                ),
                StringDeserializer(),
                ByteArrayDeserializer(),
            )
        },
        dltTopic = "$topic.DLT",
    )
}
