package com.joxette.index;

import com.joxette.api.error.GlobalExceptionHandler;
import com.joxette.api.error.JoxetteException;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class IndexPreviewSessionControllerTest {

    @Test
    void theSessionHeaderReachesTheService_andSupersededIs409WithItsReason() throws Exception {
        IndexPreviewService service = mock(IndexPreviewService.class);
        when(service.preview(eq("feed"), any(), eq("0b9c6a8e-3f7e-4c7a-9f63-1b2a3c4d5e6f"))).thenThrow(IndexPreviewService.superseded());
        MockMvc mvc = MockMvcBuilders.standaloneSetup(new TopicIndexPreviewController(service))
                .setControllerAdvice(new GlobalExceptionHandler()).build();

        mvc.perform(post("/topics/feed/index/preview").header("X-Joxette-Preview-Session", "0b9c6a8e-3f7e-4c7a-9f63-1b2a3c4d5e6f")
                        .contentType(MediaType.APPLICATION_JSON).content("{\"messages\":[]}"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.reason").value("superseded"));
        verify(service).preview(eq("feed"), any(), eq("0b9c6a8e-3f7e-4c7a-9f63-1b2a3c4d5e6f"));
    }

    @Test
    void supersededIsAConflict() {
        JoxetteException e = IndexPreviewService.superseded();
        assertThat(e.status().value()).isEqualTo(409);
        assertThat(e.reason()).isEqualTo("superseded");
    }
}
