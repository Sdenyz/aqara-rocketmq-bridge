package darkdragon.aqara.bridge.web;

import darkdragon.aqara.bridge.config.BridgeProperties;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import org.springframework.web.server.WebFilter;
import org.springframework.web.server.WebFilterChain;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Set;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicLong;

@Component
public class AuthFilter implements WebFilter {
    private static final Set<String> PUBLIC = Set.of("/health", "/actuator/health", "/actuator/info");
    static final int MAX_SUBSCRIBERS = 8;
    private final Semaphore permits = new Semaphore(MAX_SUBSCRIBERS);
    private final AtomicLong refused = new AtomicLong();
    private final byte[] expected;

    public AuthFilter(BridgeProperties properties) {
        expected = ("Bearer " + properties.getBridgeToken()).getBytes(StandardCharsets.UTF_8);
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, WebFilterChain chain) {
        // Default deny also protects alternative encodings and matrix parameters resolved by WebFlux.
        String path = exchange.getRequest().getPath().value();
        if (PUBLIC.contains(path)) {
            return chain.filter(exchange);
        }
        var headers = exchange.getRequest().getHeaders().get(HttpHeaders.AUTHORIZATION);
        if (headers == null || headers.size() != 1
                || !MessageDigest.isEqual(expected, headers.get(0).getBytes(StandardCharsets.UTF_8))) {
            exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
            return exchange.getResponse().setComplete();
        }
        exchange.getResponse().getHeaders().setCacheControl("no-store");
        if ("/v2/health".equals(path)) {
            return chain.filter(exchange);
        }
        return Mono.defer(() -> {
            if (!permits.tryAcquire()) {
                refused.incrementAndGet();
                exchange.getResponse().setStatusCode(HttpStatus.TOO_MANY_REQUESTS);
                return exchange.getResponse().setComplete();
            }
            return Mono.defer(() -> chain.filter(exchange)).doFinally(signal -> permits.release());
        });
    }

    public int subscribers() { return MAX_SUBSCRIBERS - permits.availablePermits(); }
    public long refused() { return refused.get(); }
}
