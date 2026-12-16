package com.study.producer.controller

import com.study.producer.model.OrderEvent
import com.study.producer.model.OrderRequest
import com.study.producer.service.OrderService
import jakarta.validation.Valid
import org.springframework.http.HttpStatus
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.RequestBody
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.util.UUID

@RestController
@RequestMapping("/orders")
class OrderController(private val orderService: OrderService) {

    @PostMapping
    fun create(@Valid @RequestBody request: OrderRequest): ResponseEntity<OrderAccepted> {
        val event = OrderEvent.from(request)
        orderService.publish(event) // assíncrono: o 202 não espera a confirmação do broker
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(OrderAccepted(event.orderId))
    }
}

/** Resposta do POST: só o id do pedido aceito. */
data class OrderAccepted(val orderId: UUID)
