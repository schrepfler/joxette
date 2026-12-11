package com.joxette.telemetry;

import io.micrometer.common.KeyValue;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationHandler;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.http.server.observation.DefaultServerRequestObservationConvention;
import org.springframework.http.server.observation.OpenTelemetryServerRequestObservationConvention;
import org.springframework.http.server.observation.ServerHttpObservationDocumentation;
import org.springframework.http.server.observation.ServerRequestObservationContext;
import org.springframework.http.server.observation.ServerRequestObservationConvention;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.assertj.core.api.Assertions.assertThat;

/** The erased id of a GDPR delete never reaches a span or meter through the server request observation. */
class ErasedEntityIdObservationFilterTest {

    static final String ROUTE = "/v1/cassettes/entities/{entityType}/{entityId}";

    static Stream<Arguments> conventions() {
        return Stream.of(
                Arguments.of("default (uri, http.url)", new DefaultServerRequestObservationConvention()),
                Arguments.of("OpenTelemetry (http.route, url.path)", new OpenTelemetryServerRequestObservationConvention()));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("conventions")
    void theGdprDeleteKeepsItsRouteButNotTheErasedId(String name, ServerRequestObservationConvention convention) {
        List<KeyValue> keyValues = observe(convention, "DELETE", "/v1/cassettes/entities/order/secret-42", ROUTE);

        assertThat(keyValues).noneMatch(kv -> kv.getValue().contains("secret-42"));
        assertThat(keyValues).anyMatch(kv -> kv.getValue().equals("/v1/cassettes/entities/order/{entityId}"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("conventions")
    void anEncodedErasedIdIsRedactedToo(String name, ServerRequestObservationConvention convention) {
        List<KeyValue> keyValues = observe(convention, "DELETE", "/v1/cassettes/entities/order/a%20b%C3%A9", ROUTE);

        assertThat(keyValues).noneMatch(kv -> kv.getValue().contains("a%20b"));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("conventions")
    void replayGetsAreNotRedacted(String name, ServerRequestObservationConvention convention) {
        List<KeyValue> keyValues = observe(convention, "GET", "/v1/cassettes/entities/order/visible-7", ROUTE);

        assertThat(keyValues).anyMatch(kv -> kv.getValue().contains("visible-7"));
    }

    @Test
    void otherDeletesAreNotTouched() {
        List<KeyValue> keyValues = observe(new DefaultServerRequestObservationConvention(), "DELETE",
                "/v1/entities/order/sources/orders.events", "/v1/entities/{type}/sources/{topic}");

        assertThat(keyValues).contains(KeyValue.of(
                ServerHttpObservationDocumentation.HighCardinalityKeyNames.HTTP_URL, "/v1/entities/order/sources/orders.events"));
    }

    private static List<KeyValue> observe(ServerRequestObservationConvention convention, String method, String uri,
                                          String pattern) {
        MockHttpServletRequest request = new MockHttpServletRequest(method, uri);
        MockHttpServletResponse response = new MockHttpServletResponse();
        response.setStatus(204);
        ServerRequestObservationContext context = new ServerRequestObservationContext(request, response);
        context.setPathPattern(pattern);

        AtomicReference<List<KeyValue>> seenOnStop = new AtomicReference<>();
        ObservationRegistry registry = ObservationRegistry.create();
        registry.observationConfig()
                .observationFilter(new ErasedEntityIdObservationFilter())
                .observationHandler(new ObservationHandler<>() {
                    @Override
                    public void onStop(Observation.Context ctx) {
                        List<KeyValue> all = new ArrayList<>();
                        ctx.getLowCardinalityKeyValues().forEach(all::add);
                        ctx.getHighCardinalityKeyValues().forEach(all::add);
                        seenOnStop.set(all);
                    }

                    @Override
                    public boolean supportsContext(Observation.Context ctx) {
                        return true;
                    }
                });
        Observation.createNotStarted(convention, convention, () -> context, registry).start().stop();
        return seenOnStop.get();
    }
}
