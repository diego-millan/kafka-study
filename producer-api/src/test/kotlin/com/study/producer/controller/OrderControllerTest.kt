package com.study.producer.controller

import com.study.producer.model.OrderEvent
import com.study.producer.service.OrderService
import org.junit.jupiter.api.Test
import org.mockito.kotlin.argumentCaptor
import org.mockito.kotlin.never
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.springframework.kafka.KafkaException
import org.mockito.kotlin.any
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest
import org.springframework.http.MediaType
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status
import java.math.BigDecimal
import kotlin.test.assertEquals
import kotlin.test.assertNotNull

@WebMvcTest(OrderController::class)
class OrderControllerTest {

    @Autowired
    lateinit var mockMvc: MockMvc

    @MockitoBean
    lateinit var orderService: OrderService

    private fun postOrder(body: String? = null) = mockMvc.perform(
        post("/orders")
            .contentType(MediaType.APPLICATION_JSON)
            .apply { body?.let { content(it) } }
    )

    @Test
    fun `pedido valido retorna 202 com orderId`() {
        postOrder("""{"customerId":"cli-1","amount":99.90}""")
            .andExpect(status().isAccepted)
            .andExpect(jsonPath("$.orderId").isNotEmpty)
    }

    @Test
    fun `pedido valido publica um evento com os dados do request`() {
        postOrder("""{"customerId":"cli-1","amount":99.90}""").andExpect(status().isAccepted)

        val captor = argumentCaptor<OrderEvent>()
        verify(orderService).publish(captor.capture())
        assertEquals("cli-1", captor.firstValue.customerId)
        assertEquals(BigDecimal("99.90"), captor.firstValue.amount)
        assertNotNull(captor.firstValue.orderId)
    }

    @Test
    fun `pedido invalido nao publica nada`() {
        postOrder("""{"customerId":"","amount":0}""").andExpect(status().isBadRequest)
        postOrder().andExpect(status().isBadRequest)

        verify(orderService, never()).publish(any())
    }

    @Test
    fun `campos invalidos retornam 400 com mensagens de todos os campos`() {
        postOrder("""{"customerId":"","amount":0}""")
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.status").value(400))
            .andExpect(jsonPath("$.errorMessage").value("amount deve ser maior que zero; customerId é obrigatório"))
            .andExpect(jsonPath("$.path").value("/orders"))
            .andExpect(jsonPath("$.timestamp").isNotEmpty)
    }

    @Test
    fun `customerId com mais de 50 caracteres retorna 400`() {
        postOrder("""{"customerId":"${"a".repeat(51)}","amount":10}""")
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.errorMessage").value("customerId deve ter no máximo 50 caracteres"))
    }

    @Test
    fun `sem corpo retorna 400 com mensagem de corpo ausente`() {
        postOrder()
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.errorMessage").value("Corpo da requisição ausente: envie um JSON com customerId e amount"))
    }

    @Test
    fun `objeto vazio retorna 400 citando customerId`() {
        postOrder("{}")
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.errorMessage").value("Campo obrigatório ausente: customerId"))
    }

    @Test
    fun `sem amount retorna 400 citando amount`() {
        postOrder("""{"customerId":"c1"}""")
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.errorMessage").value("Campo obrigatório ausente: amount"))
    }

    @Test
    fun `tipo errado retorna 400 com mensagem generica`() {
        postOrder("""{"customerId":"c1","amount":"abc"}""")
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.errorMessage").value(org.hamcrest.Matchers.startsWith("JSON inválido ou com tipo incorreto")))
    }

    @Test
    fun `JSON quebrado retorna 400`() {
        postOrder("""{"customerId":""")
            .andExpect(status().isBadRequest)
            .andExpect(jsonPath("$.errorMessage").value(org.hamcrest.Matchers.startsWith("JSON inválido")))
    }

    @Test
    fun `Kafka fora do ar retorna 503 com mensagem clara`() {
        whenever(orderService.publish(any())).thenThrow(KafkaException("Send failed"))

        postOrder("""{"customerId":"cli-1","amount":99.90}""")
            .andExpect(status().isServiceUnavailable)
            .andExpect(jsonPath("$.status").value(503))
            .andExpect(jsonPath("$.errorMessage").value("Não foi possível publicar o pedido agora. Tente novamente em instantes."))
    }
}
