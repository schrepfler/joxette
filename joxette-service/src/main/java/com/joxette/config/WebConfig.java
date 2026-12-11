package com.joxette.config;

import com.joxette.replay.DedupPolicy;
import com.joxette.replay.Order;
import com.joxette.replay.ReplayOutputMode;
import com.joxette.replay.ResponseFormat;
import com.joxette.replay.SolOutput;
import com.joxette.replay.StateFoldStrategy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.convert.converter.Converter;
import org.springframework.format.FormatterRegistry;
import org.springframework.web.method.HandlerTypePredicate;
import org.springframework.web.servlet.config.annotation.AsyncSupportConfigurer;
import org.springframework.web.servlet.config.annotation.CorsRegistry;
import org.springframework.web.servlet.config.annotation.PathMatchConfigurer;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;

import java.time.Duration;
import java.util.List;

/**
 * Global CORS configuration.
 *
 * <p>By default allows requests from the Vite dev-server ({@code http://localhost:5173})
 * and the bundled UI served from the same origin as the backend. Same-origin only
 * avoids CORS — every {@code com.joxette} controller is still mounted under the
 * {@code /v1} prefix added by {@link #configurePathMatch}, so callers (including the
 * bundled UI) must still address endpoints as {@code /v1/...}; only unprefixed
 * Spring Boot Actuator endpoints (e.g. {@code /actuator/health}) are exempt.
 * Override {@code joxette.cors.allowed-origins} in your profile-specific
 * {@code application-{profile}.yml} or via the environment variable
 * {@code JOXETTE_CORS_ALLOWED-ORIGINS} for production deployments.</p>
 */
@Configuration
public class WebConfig implements WebMvcConfigurer {

    private final List<String> allowedOrigins;
    private final StreamingResponseInterceptor streamingResponseInterceptor;

    /** How long a timed-out stream may take to write its terminal {@code _error} frame. */
    private static final Duration STREAM_TIMEOUT_FRAME_GRACE = Duration.ofSeconds(5);

    /**
     * @param streamTimeout {@code joxette.replay.stream-timeout}: async timeout of NDJSON
     *                      ({@code StreamingResponseBody}) streams; 0 (default) = none,
     *                      see {@link StreamingResponseInterceptor}
     */
    public WebConfig(
            @Value("${joxette.cors.allowed-origins:http://localhost:5173,http://localhost:4173}")
            List<String> allowedOrigins,
            @Value("${joxette.replay.stream-timeout:0s}") Duration streamTimeout) {
        this.allowedOrigins = allowedOrigins;
        this.streamingResponseInterceptor =
                new StreamingResponseInterceptor(streamTimeout, STREAM_TIMEOUT_FRAME_GRACE);
    }

    @Override
    public void configureAsyncSupport(AsyncSupportConfigurer configurer) {
        configurer.registerCallableInterceptors(streamingResponseInterceptor);
    }

    @Override
    public void addCorsMappings(CorsRegistry registry) {
        registry.addMapping("/**")
                .allowedOrigins(allowedOrigins.toArray(String[]::new))
                .allowedMethods("GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD")
                .allowedHeaders("*")
                .exposedHeaders("ETag")
                .allowCredentials(false)
                .maxAge(3600);
    }

    @Override
    public void configurePathMatch(PathMatchConfigurer configurer) {
        configurer.addPathPrefix("/v1", HandlerTypePredicate.forBasePackage("com.joxette"));
    }

    @Override
    public void addFormatters(FormatterRegistry registry) {
        registry.addConverter(new Converter<String, Order>() {
            @Override
            public Order convert(String source) { return Order.parse(source); }
        });
        registry.addConverter(new Converter<String, SolOutput>() {
            @Override
            public SolOutput convert(String source) { return SolOutput.parse(source); }
        });
        registry.addConverter(new Converter<String, ReplayOutputMode>() {
            @Override
            public ReplayOutputMode convert(String source) { return ReplayOutputMode.parse(source); }
        });
        registry.addConverter(new Converter<String, ResponseFormat>() {
            @Override
            public ResponseFormat convert(String source) { return ResponseFormat.parse(source); }
        });
        registry.addConverter(new Converter<String, StateFoldStrategy>() {
            @Override
            public StateFoldStrategy convert(String source) { return StateFoldStrategy.parse(source); }
        });
        registry.addConverter(new Converter<String, DedupPolicy>() {
            @Override
            public DedupPolicy convert(String source) { return DedupPolicy.parse(source); }
        });
    }
}
