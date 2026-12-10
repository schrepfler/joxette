package com.joxette.api.error;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.content;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class ProblemReasonExtensionTest {

    @RestController
    static class Throwing {
        @GetMapping("/superseded")
        void superseded() {
            throw new ConflictException("A newer preview replaced this one").withReason("superseded");
        }

        @GetMapping("/precondition")
        void precondition() {
            throw PreconditionFailedException.listChanged("matchers of fixture/feed", "aaaa", "bbbb");
        }

        @GetMapping("/concurrent")
        void concurrent() {
            throw PreconditionFailedException.concurrentWrite("matchers of fixture/feed");
        }

        @GetMapping("/expired")
        void expired() {
            throw new SampleExpiredException("s-1");
        }

        @GetMapping("/plain")
        void plain() {
            throw new ConflictException("plain");
        }

        @GetMapping("/validation-reason")
        void validationReason() {
            throw ValidationException.field("a", "bad").withReason("some-reason");
        }

        @GetMapping("/indexed")
        void indexed() {
            throw ValidationException.at("entities.fixture[1].idExpression",
                    ValidationException.field("idExpression", "an expression is required for source value"));
        }
    }

    MockMvc mvc;

    @BeforeEach
    void setUp() {
        mvc = MockMvcBuilders.standaloneSetup(new Throwing()).setControllerAdvice(new GlobalExceptionHandler()).build();
    }

    @Test
    void reasonIsRenderedWhenSet() throws Exception {
        mvc.perform(get("/superseded"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.errorCode").value("ERR_CONFLICT"))
                .andExpect(jsonPath("$.reason").value("superseded"));
    }

    @Test
    void reasonIsAbsentWhenUnset() throws Exception {
        mvc.perform(get("/plain"))
                .andExpect(status().isConflict())
                .andExpect(jsonPath("$.reason").doesNotExist());
    }

    @Test
    void preconditionFailedCarriesTheCurrentVersion() throws Exception {
        mvc.perform(get("/precondition"))
                .andExpect(status().isPreconditionFailed())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.title").value("Precondition Failed"))
                .andExpect(jsonPath("$.errorCode").value("ERR_PRECONDITION_FAILED"))
                .andExpect(jsonPath("$.type").value("https://joxette.dev/problems/precondition-failed"))
                .andExpect(jsonPath("$.currentVersion").value("bbbb"));
    }

    @Test
    void aConcurrentWriteIs412WithItsReasonAndNoCurrentVersion() throws Exception {
        mvc.perform(get("/concurrent"))
                .andExpect(status().isPreconditionFailed())
                .andExpect(jsonPath("$.reason").value("concurrent-write"))
                .andExpect(jsonPath("$.currentVersion").doesNotExist());
    }

    @Test
    void sampleExpired_echoesOnlyAWellFormedSampleId() {
        String id = "0b9c6a8e-3f7e-4c7a-9f63-1b2a3c4d5e6f";
        assertThat(new SampleExpiredException(id).detail()).contains("'" + id + "'");
        String hostile = "<script>alert(1)</script>" + "x".repeat(10_000);
        assertThat(new SampleExpiredException(hostile).detail()).doesNotContain("script").hasSizeLessThan(200);
        assertThat(new SampleExpiredException(null).reason()).isEqualTo("sample-expired");
    }

    @Test
    void sampleExpiredIs410WithItsReason() throws Exception {
        mvc.perform(get("/expired"))
                .andExpect(status().isGone())
                .andExpect(content().contentTypeCompatibleWith("application/problem+json"))
                .andExpect(jsonPath("$.title").value("Sample Expired"))
                .andExpect(jsonPath("$.errorCode").value("ERR_SAMPLE_EXPIRED"))
                .andExpect(jsonPath("$.reason").value("sample-expired"));
    }

    @Test
    void anIndexedFieldKeepsTheOriginalDetailAndMessage() throws Exception {
        ValidationException original = ValidationException.field("idExpression", "an expression is required for source value");
        assertThat(ValidationException.at("x", original).detail()).isEqualTo(original.detail());
        mvc.perform(get("/indexed"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.detail").value(original.detail()))
                .andExpect(jsonPath("$.errors[0].field").value("entities.fixture[1].idExpression"))
                .andExpect(jsonPath("$.errors[0].message").value("an expression is required for source value"));
    }

    @Test
    void reasonAndErrorsCoexistOnAValidationException() throws Exception {
        mvc.perform(get("/validation-reason"))
                .andExpect(status().isBadRequest())
                .andExpect(jsonPath("$.reason").value("some-reason"))
                .andExpect(jsonPath("$.errors[0].field").value("a"));
    }

    @Test
    void atWithoutErrorsFallsBackToTheDetail() {
        ValidationException plain = new ValidationException("whole request is bad");
        ValidationException indexed = ValidationException.at("fields[0]", plain);
        assertThat(indexed.detail()).isEqualTo("whole request is bad");
        assertThat(indexed.errors()).containsExactly(java.util.Map.of("field", "fields[0]", "message", "whole request is bad"));
    }
}
