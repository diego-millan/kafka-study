package com.study.consumer.controller

import com.study.consumer.dlt.DltReprocessor
import com.study.consumer.dlt.ReprocessResult
import org.junit.jupiter.api.Test
import org.mockito.kotlin.verify
import org.mockito.kotlin.whenever
import org.springframework.beans.factory.annotation.Autowired
import org.springframework.boot.webmvc.test.autoconfigure.WebMvcTest
import org.springframework.test.context.bean.override.mockito.MockitoBean
import org.springframework.test.web.servlet.MockMvc
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get
import org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath
import org.springframework.test.web.servlet.result.MockMvcResultMatchers.status

@WebMvcTest(DltController::class)
class DltControllerTest {

    @Autowired
    lateinit var mockMvc: MockMvc

    @MockitoBean
    lateinit var reprocessor: DltReprocessor

    @Test
    fun `POST dlt reprocess devolve 200 com o resumo`() {
        whenever(reprocessor.reprocess()).thenReturn(
            ReprocessResult(read = 4, resent = 2, skippedNotReplayable = 1, skippedLimitReached = 1),
        )

        mockMvc.perform(post("/dlt/reprocess"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.read").value(4))
            .andExpect(jsonPath("$.resent").value(2))
            .andExpect(jsonPath("$.skippedNotReplayable").value(1))
            .andExpect(jsonPath("$.skippedLimitReached").value(1))
        verify(reprocessor).reprocess()
    }

    @Test
    fun `DLT vazia tambem devolve 200`() {
        whenever(reprocessor.reprocess()).thenReturn(ReprocessResult(0, 0, 0, 0))

        mockMvc.perform(post("/dlt/reprocess"))
            .andExpect(status().isOk)
            .andExpect(jsonPath("$.read").value(0))
    }

    @Test
    fun `falha do Kafka devolve 502 com errorMessage`() {
        whenever(reprocessor.reprocess()).thenThrow(IllegalStateException("broker fora"))

        mockMvc.perform(post("/dlt/reprocess"))
            .andExpect(status().isBadGateway)
            .andExpect(jsonPath("$.status").value(502))
            .andExpect(jsonPath("$.errorMessage").value(org.hamcrest.Matchers.containsString("broker fora")))
            .andExpect(jsonPath("$.errorMessage").value(org.hamcrest.Matchers.containsString("continuam na DLT")))
    }

    @Test
    fun `GET nao e permitido, o reprocessamento so por POST`() {
        mockMvc.perform(get("/dlt/reprocess")).andExpect(status().isMethodNotAllowed)
    }
}
