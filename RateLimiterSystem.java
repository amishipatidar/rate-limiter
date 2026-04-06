import java.util.*;
import java.util.concurrent.*;

//Config
class RateLimitConfig {
    int limit;
    long windowSizeMillis;

    public RateLimitConfig(int limit, long windowSizeMillis) {
        this.limit = limit;
        this.windowSizeMillis = windowSizeMillis;
    }
}

//Strategy Interface
interface RateLimitStrategy {
    boolean allow(String key);
}

//Fixed Window
class FixedWindowStrategy implements RateLimitStrategy {

    static class Counter {
        int count;
        long windowStart;

        Counter(int count, long windowStart) {
            this.count = count;
            this.windowStart = windowStart;
        }
    }

    private final RateLimitConfig config;
    private final ConcurrentHashMap<String, Counter> map = new ConcurrentHashMap<>();

    public FixedWindowStrategy(RateLimitConfig config) {
        this.config = config;
    }

    @Override
    public synchronized boolean allow(String key) {
        long now = System.currentTimeMillis();

        map.putIfAbsent(key, new Counter(0, now));
        Counter counter = map.get(key);

        if (now - counter.windowStart >= config.windowSizeMillis) {
            counter.count = 0;
            counter.windowStart = now;
        }

        if (counter.count < config.limit) {
            counter.count++;
            return true;
        }

        return false;
    }
}

//Sliding Window
class SlidingWindowStrategy implements RateLimitStrategy {

    private final RateLimitConfig config;
    private final ConcurrentHashMap<String, Deque<Long>> map = new ConcurrentHashMap<>();

    public SlidingWindowStrategy(RateLimitConfig config) {
        this.config = config;
    }

    @Override
    public boolean allow(String key) {
        long now = System.currentTimeMillis();

        map.putIfAbsent(key, new ConcurrentLinkedDeque<>());
        Deque<Long> queue = map.get(key);

        synchronized (queue) {
            while (!queue.isEmpty() &&
                   now - queue.peekFirst() >= config.windowSizeMillis) {
                queue.pollFirst();
            }

            if (queue.size() < config.limit) {
                queue.addLast(now);
                return true;
            }

            return false;
        }
    }
}

//Rate Limiter Service
class RateLimiterService {
    private RateLimitStrategy strategy;

    public RateLimiterService(RateLimitStrategy strategy) {
        this.strategy = strategy;
    }

    public boolean allowRequest(String key) {
        return strategy.allow(key);
    }

    public void setStrategy(RateLimitStrategy strategy) {
        this.strategy = strategy;
    }
}

//Main Class
public class RateLimiterSystem {

    public static void main(String[] args) throws InterruptedException {

        RateLimitConfig config = new RateLimitConfig(5, 10000);

        RateLimitStrategy strategy = new FixedWindowStrategy(config);
        RateLimiterService limiter = new RateLimiterService(strategy);

        String user = "T1";

        System.out.println("Fixed Window:");
        for (int i = 0; i < 7; i++) {
            System.out.println(limiter.allowRequest(user));
        }

        limiter.setStrategy(new SlidingWindowStrategy(config));

        System.out.println("\nSliding Window:");
        for (int i = 0; i < 7; i++) {
            System.out.println(limiter.allowRequest(user));
            Thread.sleep(1000);
        }
    }
}