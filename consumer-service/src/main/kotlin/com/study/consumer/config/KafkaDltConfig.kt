package com.study.consumer.config

import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.common.TopicPartition
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.apache.kafka.common.serialization.StringSerializer
import org.springframework.beans.factory.annotation.Value
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.config.TopicBuilder
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaOperations
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.kafka.core.ProducerFactory
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer
import org.springframework.kafka.support.serializer.JacksonJsonSerializer
import org.apache.kafka.clients.admin.NewTopic
import com.study.consumer.model.OrderEvent

/**
 * Dead Letter Topic: o "tópico de mensagens mortas". Mensagem que não deu para processar
 * (retries esgotados ou erro sem retry) é publicada em `orders.DLT` em vez de se perder.
 */
@Configuration
class KafkaDltConfig(
    @Value("\${app.kafka.topic}") private val topic: String,
    @Value("\${spring.kafka.bootstrap-servers}") private val bootstrapServers: String,
) {
    private val dltName = "$topic.DLT"

    /** Tópico das mensagens mortas, criado pelo código (como o `orders` no producer). */
    @Bean
    fun dltTopic(): NewTopic =
        // 3 partições: por padrão a mensagem vai para a MESMA partição de origem, então a DLT precisa ter ao menos tantas quanto `orders`
        TopicBuilder.name(dltName).partitions(3).replicas(1).build()

    /**
     * Template só para a DLT. O valor pode ser de dois tipos:
     *  - ByteArray: JSON inválido (não virou OrderEvent; vai o byte original, sem perder nada);
     *  - OrderEvent: mensagem boa que falhou no banco.
     * Por isso o serializer escolhe pelo tipo do valor.
     */
    @Bean
    fun dltProducerFactory(): ProducerFactory<String, Any> {
        val jsonSerializer = JacksonJsonSerializer<OrderEvent>().apply { isAddTypeInfo = false }
        val valueSerializer = DelegatingByTypeSerializer(
            mapOf(
                ByteArray::class.java to ByteArraySerializer(),
                OrderEvent::class.java to jsonSerializer,
            ),
        )
        return DefaultKafkaProducerFactory(
            mapOf<String, Any>(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG to bootstrapServers,
                ProducerConfig.ACKS_CONFIG to "all",
            ),
            StringSerializer(),
            @Suppress("UNCHECKED_CAST")
            (valueSerializer as org.apache.kafka.common.serialization.Serializer<Any>),
        )
    }

    @Bean
    fun dltKafkaTemplate(dltProducerFactory: ProducerFactory<String, Any>): KafkaTemplate<String, Any> =
        KafkaTemplate(dltProducerFactory)

    @Bean
    fun deadLetterRecoverer(dltKafkaTemplate: KafkaOperations<String, Any>): DeadLetterPublishingRecoverer =
        // O padrão do Spring Kafka 4.x é "<tópico>-dlt"; fixamos o nosso nome e a mesma partição de origem.
        DeadLetterPublishingRecoverer(dltKafkaTemplate) { record, _ -> TopicPartition(dltName, record.partition()) }
}
