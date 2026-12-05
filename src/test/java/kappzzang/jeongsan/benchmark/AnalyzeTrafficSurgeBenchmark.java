package kappzzang.jeongsan.benchmark;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import jakarta.servlet.Filter;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Predicate;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import kappzzang.jeongsan.domain.Category;
import kappzzang.jeongsan.dto.ItemSummary;
import kappzzang.jeongsan.dto.response.ParsedReceiptResponse;
import kappzzang.jeongsan.global.client.dto.response.ChatGptResponse;
import kappzzang.jeongsan.global.client.dto.response.GeneralOcrResponse;
import kappzzang.jeongsan.global.client.dto.response.GeneralOcrResponse.ImageResult;
import kappzzang.jeongsan.global.client.dto.response.GeneralOcrResponse.ImageResult.Field;
import kappzzang.jeongsan.global.common.util.JwtUtil;
import kappzzang.jeongsan.repository.CategoryRepository;
import kappzzang.jeongsan.service.ReceiptService;
import okhttp3.mockwebserver.Dispatcher;
import okhttp3.mockwebserver.MockResponse;
import okhttp3.mockwebserver.MockWebServer;
import okhttp3.mockwebserver.RecordedRequest;
import org.apache.coyote.AbstractProtocol;
import org.apache.coyote.ProtocolHandler;
import org.apache.tomcat.util.threads.ThreadPoolExecutor;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.boot.web.embedded.tomcat.TomcatWebServer;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.boot.web.servlet.context.ServletWebServerApplicationContext;
import org.springframework.context.ApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.core.Ordered;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.context.TestPropertySource;
import org.springframework.util.ClassUtils;

/**
 * 영수증 분석 API(/api/receipts/analyze)에 동시 요청이 몰릴 때의 서버 동작을 재현한다.
 * <p>
 * - 벌크헤드(Resilience4j, receiptAnalysis): SURGE_BULKHEAD=off 이면 사실상 끈 상태(허용 수 Integer.MAX_VALUE, 적용 전
 * 기준선), 숫자면 그 값을 동시 허용 수로 사용, 미지정이면 application.yml 설정값
 * <p>
 * - 외부 API: Clova OCR, OpenAI 모두 MockWebServer로 대체 (실제 과금 없음). 지연은 receipt-bench 실측값(OCR p50 약 1.4s,
 * GPT 약 3.3s)을 기본값으로 사용
 * <p>
 * - 서버 설정: 재시도·캐시·타임아웃 모두 운영 코드 그대로 (ApiClientConfig, CacheConfig 포함한 전체 컨텍스트)
 * <p>
 * - 공격: 가상 스레드 N개가 쉬지 않고 분석 요청을 보냄 (closed loop). 클라이언트 타임아웃이 나면 즉시 다시 보냄. 매 요청 이미지는
 * 고유값이라 OCR 캐시를 타지 않음. 503(벌크헤드 거절)을 받으면 SURGE_REJECT_BACKOFF_MS(기본 100ms) 쉬고 재요청 — 공격
 * 클라이언트가 같은 PC에서 돌기 때문에, 쉬지 않고 재요청하면 클라이언트 CPU 사용이 서버 측정을 왜곡하는 것을 막기 위함
 * <p>
 * - 피해자: 같은 서버의 가벼운 API(GET /api/expenses/categories)를 일정 간격으로 호출해 응답 시간을 잼
 * <p>
 * - 관측: Tomcat 스레드/대기열, 서버에서 처리 중인 분석 요청 수, 외부 API 호출 수(요청 ID로 어느 요청의 호출인지 추적)
 * <p>
 * 실행: SURGE_BENCH=true 환경변수를 켜고 이 테스트만 실행. 결과는 benchmark/results 에 summary/CSV로 저장
 */
@EnabledIfEnvironmentVariable(named = "SURGE_BENCH", matches = "(?i)true|1")
@SpringBootTest(
    webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT,
    properties = {
        "logging.level.root=WARN",
        "logging.level.org.springframework=WARN",
        "logging.level.org.hibernate=WARN",
        "logging.level.kappzzang=OFF"
    })
@TestPropertySource(locations = "classpath:application-test.properties")
class AnalyzeTrafficSurgeBenchmark {

    private static final DateTimeFormatter TS = DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss");
    private static final Pattern REQUEST_ID = Pattern.compile(
        "surge-\\d+-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}");

    private static final String ANALYZE_PATH = "/api/receipts/analyze";
    private static final String VICTIM_PATH = "/api/expenses/categories";
    private static final long SAMPLE_INTERVAL_MS = 500;

    // 현재 운영 코드(ClovaApiClient, OpenAiApiClient)의 재시도 설정. 이론 처리량 추정에만 사용
    private static final int OCR_MAX_ATTEMPTS = 2;
    private static final long OCR_BACKOFF_MS = 500;

    // 서버 쪽에서 실제로 처리 중인 분석 요청 수 (Tomcat 대기열에 있는 요청은 포함하지 않음)
    private static final AtomicInteger SERVER_ANALYZE_IN_PROGRESS = new AtomicInteger();
    private static final AtomicInteger SERVER_ANALYZE_COMPLETED = new AtomicInteger();

    // MockWebServer 로거가 GC되지 않도록 강한 참조를 유지 (타임아웃으로 끊긴 연결 로그 억제)
    private static final Logger MOCK_SERVER_LOGGER = Logger.getLogger(
        MockWebServer.class.getName());

    private static final ExternalApiStub STUB = new ExternalApiStub();
    private static MockWebServer externalServer;

    @LocalServerPort
    private int port;

    @Autowired
    private JwtUtil jwtUtil;

    @Autowired
    private CategoryRepository categoryRepository;

    @Autowired
    private ApplicationContext applicationContext;

    @Autowired
    private BulkheadRegistry bulkheadRegistry;

    // 테스트 시작 시 Resilience4j 벌크헤드에 이벤트 리스너를 붙여 통과/거절 수를 센다
    private BulkheadProbe receiptAnalysisBulkhead;

    @Value("${external.api.timeout}")
    private long externalApiTimeoutMs;

    @DynamicPropertySource
    static void externalApiProperties(DynamicPropertyRegistry registry) {
        registry.add("clova.ocr.general.url", () -> externalServer().url("/ocr").toString());
        registry.add("openai.gpt.url", () -> externalServer().url("/gpt").toString());
        // 실제 키가 Mock 서버로라도 나가지 않도록 더미 값으로 덮어씀
        registry.add("clova.ocr.key", () -> "SURGE_BENCH_KEY");
        registry.add("openai.gpt.key", () -> "SURGE_BENCH_KEY");
        registry.add("server.tomcat.threads.max", () -> envInt("SURGE_TOMCAT_THREADS", 200));

        String bulkhead = System.getenv("SURGE_BULKHEAD");
        if (bulkhead != null && !bulkhead.isBlank()) {
            String key = "resilience4j.bulkhead.instances." + ReceiptService.RECEIPT_ANALYSIS_BULKHEAD
                + ".max-concurrent-calls";
            int maxConcurrent = bulkhead.trim().equalsIgnoreCase("off")
                ? Integer.MAX_VALUE : Integer.parseInt(bulkhead.trim());
            registry.add(key, () -> maxConcurrent);
        }
    }

    private static synchronized MockWebServer externalServer() {
        if (externalServer == null) {
            MOCK_SERVER_LOGGER.setLevel(Level.OFF);
            MockWebServer server = new MockWebServer();
            server.setDispatcher(STUB);
            try {
                server.start();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            externalServer = server;
        }
        return externalServer;
    }

    @AfterAll
    static void shutdownExternalServer() throws IOException {
        if (externalServer != null) {
            externalServer.shutdown();
        }
    }

    @Test
    void reproduceTrafficSurge() throws Exception {
        Config config = Config.fromEnv();
        Files.createDirectories(config.outDir());
        receiptAnalysisBulkhead = BulkheadProbe.of(
            bulkheadRegistry.bulkhead(ReceiptService.RECEIPT_ANALYSIS_BULKHEAD));

        categoryRepository.save(new Category("식비", "#FFB800"));
        String token = jwtUtil.createAccessToken(1L);
        String baseUrl = "http://localhost:" + port;
        TomcatProbe tomcat = tomcatProbe();

        log("Tomcat 스레드 최대 %d, 외부 API 타임아웃 %dms, 공격 클라이언트 %d, 클라이언트 타임아웃 %dms, 벌크헤드 %s",
            tomcat.pool().getMaximumPoolSize(), externalApiTimeoutMs, config.attackers(),
            config.clientTimeoutMs(), bulkheadLabel());

        warmUp(baseUrl, token);

        List<ScenarioResult> results = new ArrayList<>();
        for (Scenario scenario : scenarios(config)) {
            log("시나리오 시작: [%s] %s", scenario.key(), scenario.title());
            ScenarioResult result = runScenario(scenario, config, baseUrl, token, tomcat);
            results.add(result);
            log("시나리오 종료: [%s] 분석 요청 %d건, 서버 정리까지 %.1fs", scenario.key(),
                result.analyzeSamples().size(), result.drainMs() / 1000.0);
        }

        String prefix = "analyze-surge-bench-" + bulkheadTag() + "-" + LocalDateTime.now().format(TS);
        Path summary = config.outDir().resolve(prefix + "-summary.txt");
        Path timelineCsv = config.outDir().resolve(prefix + "-timeline.csv");
        Path victimCsv = config.outDir().resolve(prefix + "-victim.csv");
        Path analyzeCsv = config.outDir().resolve(prefix + "-analyze.csv");

        String summaryText = buildSummary(results, config, tomcat.pool().getMaximumPoolSize());
        Files.writeString(summary, summaryText, StandardCharsets.UTF_8);
        writeTimelineCsv(timelineCsv, results);
        writeVictimCsv(victimCsv, results);
        writeAnalyzeCsv(analyzeCsv, results);

        System.out.println(summaryText);
        log("summary  : %s", summary.toAbsolutePath());
        log("timeline : %s", timelineCsv.toAbsolutePath());
        log("victim   : %s", victimCsv.toAbsolutePath());
        log("analyze  : %s", analyzeCsv.toAbsolutePath());
    }

    // ------------------------------------------------------------------ 시나리오

    private List<Scenario> scenarios(Config c) {
        List<Scenario> all = List.of(
            new Scenario("baseline", "부하 없음 (기준선)",
                c.ocrDelayMs(), c.gptDelayMs(), 0, c.baselineDurationMs()),
            new Scenario("slow", "외부 API 정상 지연 + 동시 요청 폭주",
                c.ocrDelayMs(), c.gptDelayMs(), c.attackers(), c.durationMs()),
            new Scenario("outage", "OCR 응답이 타임아웃보다 느림(장애) + 동시 요청 폭주",
                c.outageOcrDelayMs(), c.gptDelayMs(), c.attackers(), c.durationMs())
        );
        return all.stream().filter(s -> c.scenarioKeys().contains(s.key())).toList();
    }

    private ScenarioResult runScenario(Scenario s, Config c, String baseUrl, String token,
        TomcatProbe tomcat) throws InterruptedException {
        STUB.configure(s.ocrDelayMs(), s.gptDelayMs());
        STUB.reset();
        SERVER_ANALYZE_IN_PROGRESS.set(0);
        SERVER_ANALYZE_COMPLETED.set(0);
        long permittedBefore = receiptAnalysisBulkhead.getPermittedCount();
        long rejectedBefore = receiptAnalysisBulkhead.getRejectedCount();

        long t0 = System.nanoTime();
        Recorder rec = new Recorder();
        AtomicBoolean loadRunning = new AtomicBoolean(true);
        AtomicInteger clientInflight = new AtomicInteger();
        AtomicReference<String> phase = new AtomicReference<>("LOAD");
        AtomicLong seq = new AtomicLong();

        HttpClient attackClient = newHttpClient();
        HttpClient victimClient = newHttpClient();
        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
        ExecutorService probes = Executors.newVirtualThreadPerTaskExecutor();
        ExecutorService attackers = Executors.newVirtualThreadPerTaskExecutor();

        scheduler.scheduleAtFixedRate(() -> rec.timeline.add(new TimelineSample(phase.get(),
                elapsedMs(t0), tomcat.snapshot(), SERVER_ANALYZE_IN_PROGRESS.get(),
                receiptAnalysisBulkhead.getInUse(), clientInflight.get(), STUB.ocrCalls.get(),
                STUB.gptCalls.get())),
            0, SAMPLE_INTERVAL_MS, TimeUnit.MILLISECONDS);
        scheduler.scheduleAtFixedRate(() -> probes.submit(
                () -> probeVictim(victimClient, baseUrl, token, phase.get(), t0, c.victimTimeoutMs(),
                    rec)),
            0, c.probeIntervalMs(), TimeUnit.MILLISECONDS);

        for (int i = 0; i < s.attackers(); i++) {
            attackers.submit(() -> attackLoop(attackClient, baseUrl, token, loadRunning,
                clientInflight, seq, t0, c.clientTimeoutMs(), c.rejectBackoffMs(), rec));
        }

        Thread.sleep(s.durationMs());
        loadRunning.set(false);
        long loadEndMs = elapsedMs(t0);
        phase.set("DRAIN");

        // 1) 공격 클라이언트가 마지막 요청을 끝내거나 포기할 때까지 대기
        attackers.shutdown();
        attackers.awaitTermination(c.clientTimeoutMs() + 10_000, TimeUnit.MILLISECONDS);
        long clientsDoneMs = elapsedMs(t0);

        // 2) 클라이언트가 다 떠난 뒤에도 서버가 붙잡고 있는 분석 요청이 끝날 때까지 대기
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(c.drainTimeoutMs());
        while (System.nanoTime() < deadline
            && (SERVER_ANALYZE_IN_PROGRESS.get() > 0 || tomcat.snapshot().queued() > 0)) {
            Thread.sleep(100);
        }
        long serverIdleMs = elapsedMs(t0);
        boolean drained = SERVER_ANALYZE_IN_PROGRESS.get() == 0 && tomcat.snapshot().queued() == 0;

        Thread.sleep(SAMPLE_INTERVAL_MS * 2);
        scheduler.shutdownNow();
        probes.shutdown();
        probes.awaitTermination(c.victimTimeoutMs() + 5_000, TimeUnit.MILLISECONDS);
        attackClient.shutdownNow();
        victimClient.shutdownNow();

        return new ScenarioResult(s, loadEndMs, clientsDoneMs, serverIdleMs, drained,
            SERVER_ANALYZE_COMPLETED.get(),
            receiptAnalysisBulkhead.getPermittedCount() - permittedBefore,
            receiptAnalysisBulkhead.getRejectedCount() - rejectedBefore,
            List.copyOf(rec.analyze), List.copyOf(rec.victim),
            List.copyOf(rec.timeline), STUB.snapshotCalls(t0));
    }

    private void attackLoop(HttpClient client, String baseUrl, String token,
        AtomicBoolean running, AtomicInteger inflight, AtomicLong seq, long t0, long timeoutMs,
        long rejectBackoffMs, Recorder rec) {
        while (running.get()) {
            String id = "surge-" + seq.incrementAndGet() + "-" + UUID.randomUUID();
            inflight.incrementAndGet();
            AnalyzeSample sample;
            try {
                sample = sendAnalyze(client, baseUrl, token, id, t0, timeoutMs);
            } finally {
                inflight.decrementAndGet();
            }
            if (sample == null) {
                return;
            }
            rec.analyze.add(sample);
            if (rejectBackoffMs > 0 && sample.outcome().equals("HTTP_503")) {
                try {
                    Thread.sleep(rejectBackoffMs);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    /**
     * 분석 요청 1건을 보내고 결과를 돌려준다. 인터럽트되면 null
     */
    private AnalyzeSample sendAnalyze(HttpClient client, String baseUrl, String token, String id,
        long t0, long timeoutMs) {
        String body = "{\"format\":\"jpg\",\"data\":\"" + id + "\",\"name\":\"surge\"}";
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + ANALYZE_PATH))
            .timeout(Duration.ofMillis(timeoutMs))
            .header("Authorization", "Bearer " + token)
            .header("Content-Type", "application/json")
            .POST(HttpRequest.BodyPublishers.ofString(body))
            .build();

        long startMs = elapsedMs(t0);
        String outcome;
        try {
            HttpResponse<Void> response = client.send(request,
                HttpResponse.BodyHandlers.discarding());
            outcome = "HTTP_" + response.statusCode();
        } catch (HttpTimeoutException e) {
            outcome = "CLIENT_TIMEOUT";
        } catch (IOException e) {
            outcome = "IO_ERROR";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
        }
        return new AnalyzeSample(id, startMs, elapsedMs(t0), outcome);
    }

    private void probeVictim(HttpClient client, String baseUrl, String token, String phase,
        long t0, long timeoutMs, Recorder rec) {
        HttpRequest request = HttpRequest.newBuilder(URI.create(baseUrl + VICTIM_PATH))
            .timeout(Duration.ofMillis(timeoutMs))
            .header("Authorization", "Bearer " + token)
            .GET()
            .build();
        long startMs = elapsedMs(t0);
        long startNanos = System.nanoTime();
        String outcome;
        try {
            HttpResponse<Void> response = client.send(request,
                HttpResponse.BodyHandlers.discarding());
            outcome = "HTTP_" + response.statusCode();
        } catch (HttpTimeoutException e) {
            outcome = "CLIENT_TIMEOUT";
        } catch (IOException e) {
            outcome = "IO_ERROR";
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return;
        }
        double latencyMs = (System.nanoTime() - startNanos) / 1_000_000.0;
        rec.victim.add(new VictimSample(phase, startMs, latencyMs, outcome));
    }

    private void warmUp(String baseUrl, String token) throws InterruptedException {
        STUB.configure(0, 0);
        HttpClient client = newHttpClient();
        Recorder warm = new Recorder();
        long t0 = System.nanoTime();
        int okAnalyze = 0;
        for (int i = 0; i < 20; i++) {
            probeVictim(client, baseUrl, token, "WARMUP", t0, 10_000, warm);
            AnalyzeSample a = sendAnalyze(client, baseUrl, token,
                "surge-" + (1_000_000 + i) + "-" + UUID.randomUUID(), t0, 10_000);
            if (a != null && a.outcome().equals("HTTP_200")) {
                okAnalyze++;
            } else if (i == 0) {
                log("워밍업 첫 분석 요청 결과: %s", a);
            }
        }
        client.shutdownNow();
        long okVictim = warm.victim.stream().filter(v -> v.outcome().equals("HTTP_200")).count();
        log("워밍업 완료: 분석 200 응답 %d/20, 카테고리 200 응답 %d/20", okAnalyze, okVictim);
        if (okAnalyze == 0 || okVictim == 0) {
            throw new IllegalStateException("워밍업에서 정상 응답을 받지 못했습니다. 카테고리=" + warm.victim);
        }
        Thread.sleep(500);
    }

    private String bulkheadLabel() {
        BulkheadProbe b = receiptAnalysisBulkhead;
        return b.isEnabled()
            ? String.format(Locale.ROOT, "켜짐 (동시 %d, 대기 %dms)", b.getMaxConcurrent(), b.getMaxWaitMs())
            : "꺼짐";
    }

    private String bulkheadTag() {
        return receiptAnalysisBulkhead.isEnabled()
            ? "bulkhead" + receiptAnalysisBulkhead.getMaxConcurrent() : "no-bulkhead";
    }

    private static HttpClient newHttpClient() {
        return HttpClient.newBuilder()
            .version(HttpClient.Version.HTTP_1_1)
            .proxy(HttpClient.Builder.NO_PROXY)
            .connectTimeout(Duration.ofSeconds(5))
            .build();
    }

    private TomcatProbe tomcatProbe() {
        if (!(applicationContext instanceof ServletWebServerApplicationContext webContext)
            || !(webContext.getWebServer() instanceof TomcatWebServer tomcatWebServer)) {
            throw new IllegalStateException("내장 Tomcat 서버를 찾을 수 없습니다.");
        }
        ProtocolHandler handler = tomcatWebServer.getTomcat().getConnector().getProtocolHandler();
        Executor executor = handler.getExecutor();
        if (!(executor instanceof ThreadPoolExecutor pool)) {
            throw new IllegalStateException(
                "Tomcat 플랫폼 스레드 풀이 아닙니다 (가상 스레드 사용 중?): " + executor);
        }
        AbstractProtocol<?> protocol = handler instanceof AbstractProtocol<?> p ? p : null;
        return new TomcatProbe(pool, protocol);
    }

    // ------------------------------------------------------------------ 요약

    private String buildSummary(List<ScenarioResult> results, Config c, int tomcatMaxThreads) {
        StringBuilder sb = new StringBuilder();
        sb.append("==== 영수증 분석 API 트래픽 폭주 시나리오 (벌크헤드 ")
            .append(bulkheadLabel()).append(") ====\n");
        sb.append(String.format(Locale.ROOT,
            "Tomcat 최대 스레드 %d / 외부 API 타임아웃 %dms / 재시도 OCR %d회, GPT 3회 (운영 코드 그대로)%n",
            tomcatMaxThreads, externalApiTimeoutMs, OCR_MAX_ATTEMPTS));
        sb.append(String.format(Locale.ROOT,
            "공격 클라이언트 %d개 (쉬지 않고 재요청, 503이면 %dms 후 재요청), 부하 %ds, 클라이언트 타임아웃 %dms%n",
            c.attackers(), c.rejectBackoffMs(), c.durationMs() / 1000, c.clientTimeoutMs()));
        sb.append(String.format(Locale.ROOT,
            "피해자 API: GET %s, %dms 간격, 타임아웃 %dms%n", VICTIM_PATH, c.probeIntervalMs(),
            c.victimTimeoutMs()));
        if (ClassUtils.isPresent("okhttp3.OkHttpClient", null)) {
            sb.append("※ 테스트 클래스패스에 OkHttp가 있어 외부 호출 HTTP 클라이언트로 OkHttp가 선택됨 "
                + "(운영은 JDK HttpURLConnection). 타임아웃·재시도 동작은 동일\n");
        }

        VictimStats baselineVictim = results.stream()
            .filter(r -> r.scenario().key().equals("baseline"))
            .findFirst()
            .map(r -> VictimStats.of(r.victimSamples(), v -> v.phase().equals("LOAD")))
            .orElse(null);

        for (ScenarioResult r : results) {
            Scenario s = r.scenario();
            sb.append("\n").append("=".repeat(78)).append('\n');
            sb.append(String.format(Locale.ROOT, "[%s] %s%n", s.key(), s.title()));
            sb.append(String.format(Locale.ROOT, "  Mock 지연: OCR %dms / GPT %dms, 공격 클라이언트 %d, 부하 %.0fs%n",
                s.ocrDelayMs(), s.gptDelayMs(), s.attackers(), s.durationMs() / 1000.0));

            if (s.attackers() > 0) {
                appendAnalyzeSection(sb, r, tomcatMaxThreads);
                appendExternalSection(sb, r);
            }
            appendTomcatSection(sb, r, tomcatMaxThreads);
            appendVictimSection(sb, r, baselineVictim);
        }
        return sb.toString();
    }

    private void appendAnalyzeSection(StringBuilder sb, ScenarioResult r, int tomcatMaxThreads) {
        List<AnalyzeSample> all = r.analyzeSamples();
        Map<String, Long> byOutcome = all.stream().collect(
            Collectors.groupingBy(AnalyzeSample::outcome, LinkedHashMap::new,
                Collectors.counting()));
        List<AnalyzeSample> ok = all.stream().filter(a -> a.outcome().equals("HTTP_200"))
            .toList();
        long okInLoad = ok.stream().filter(a -> a.endMs() <= r.loadEndMs()).count();
        double loadSec = r.loadEndMs() / 1000.0;

        Scenario s = r.scenario();
        double perRequestMs = s.ocrDelayMs() >= externalApiTimeoutMs
            ? OCR_MAX_ATTEMPTS * externalApiTimeoutMs + OCR_BACKOFF_MS
            : s.ocrDelayMs() + s.gptDelayMs();
        int slots = receiptAnalysisBulkhead.isEnabled()
            ? Math.min(receiptAnalysisBulkhead.getMaxConcurrent(), tomcatMaxThreads)
            : tomcatMaxThreads;
        String slotLabel = receiptAnalysisBulkhead.isEnabled() ? "벌크헤드 허용 수" : "스레드";
        double theoreticalRps = slots / (perRequestMs / 1000.0);
        long lastOkEndMs = ok.stream().mapToLong(AnalyzeSample::endMs).max().orElse(0);

        sb.append("\n  [분석 API - 클라이언트 관점]\n");
        sb.append(String.format(Locale.ROOT, "    보낸 요청 %d건 → %s%n", all.size(),
            byOutcome.entrySet().stream().map(e -> e.getKey() + " " + e.getValue())
                .collect(Collectors.joining(" / "))));
        sb.append(String.format(Locale.ROOT,
            "    성공 처리량: 부하 구간 %.1f req/s, 마지막 성공까지 전체 %.1f req/s (이론상 최대 약 %.1f req/s = %s %d / 요청당 %.1fs)%n",
            okInLoad / loadSec, lastOkEndMs == 0 ? 0.0 : ok.size() / (lastOkEndMs / 1000.0),
            theoreticalRps, slotLabel, slots, perRequestMs / 1000.0));
        sb.append(String.format(Locale.ROOT, "    요청 속도: %.1f req/s (보낸 요청 / 부하 시간)%n",
            all.size() / loadSec));
        sb.append("    응답 시간(ms)  ").append(statsHeader());
        sb.append("    ").append(statsRow("200 OK", ok.stream()
            .mapToDouble(a -> a.endMs() - a.startMs()).toArray()));
        sb.append("    ").append(statsRow("전체", all.stream()
            .mapToDouble(a -> a.endMs() - a.startMs()).toArray()));
        sb.append(String.format(Locale.ROOT, "    서버가 끝까지 처리한 분석 요청: %d건 (클라이언트가 결과를 받은 요청 %d건)%n",
            r.serverCompleted(), all.stream().filter(a -> a.outcome().startsWith("HTTP_")).count()));
        if (receiptAnalysisBulkhead.isEnabled()) {
            int maxInUse = r.timeline().stream().mapToInt(TimelineSample::bulkheadInUse).max()
                .orElse(0);
            sb.append(String.format(Locale.ROOT,
                "    벌크헤드: 통과 %d건 / 거절 %d건 (거절률 %.1f%%), 최대 동시 실행 %d/%d%n",
                r.bulkheadPermitted(), r.bulkheadRejected(),
                100.0 * r.bulkheadRejected() / Math.max(1, r.bulkheadPermitted() + r.bulkheadRejected()),
                maxInUse, receiptAnalysisBulkhead.getMaxConcurrent()));
        }
    }

    private void appendExternalSection(StringBuilder sb, ScenarioResult r) {
        Map<String, AnalyzeSample> byId = new HashMap<>();
        r.analyzeSamples().forEach(a -> byId.put(a.id(), a));
        Map<String, List<ExternalCallAt>> callsById = r.externalCalls().stream()
            .filter(e -> e.requestId() != null)
            .collect(Collectors.groupingBy(ExternalCallAt::requestId));

        long ocr = countType(r.externalCalls(), "OCR");
        long gpt = countType(r.externalCalls(), "GPT");
        long requests = r.analyzeSamples().size();

        List<ExternalCallAt> wasted = r.externalCalls().stream().filter(e -> {
            AnalyzeSample a = e.requestId() == null ? null : byId.get(e.requestId());
            return a == null || !a.outcome().equals("HTTP_200");
        }).toList();
        List<ExternalCallAt> afterGiveUp = r.externalCalls().stream().filter(e -> {
            AnalyzeSample a = e.requestId() == null ? null : byId.get(e.requestId());
            return a != null && a.outcome().equals("CLIENT_TIMEOUT") && e.atMs() > a.endMs();
        }).toList();
        long unmatched = r.externalCalls().stream()
            .filter(e -> e.requestId() == null || !byId.containsKey(e.requestId())).count();
        int maxOcrPerRequest = callsById.values().stream()
            .mapToInt(list -> (int) countType(list, "OCR")).max().orElse(0);
        int maxGptPerRequest = callsById.values().stream()
            .mapToInt(list -> (int) countType(list, "GPT")).max().orElse(0);

        sb.append("\n  [외부 API 호출 = 비용]\n");
        sb.append(String.format(Locale.ROOT, "    OCR %d회 (요청당 %.2f) / GPT %d회 (요청당 %.2f)%n",
            ocr, ratio(ocr, requests), gpt, ratio(gpt, requests)));
        sb.append(String.format(Locale.ROOT, "    요청 1건당 최대: OCR %d회 / GPT %d회 (재시도 증폭)%n",
            maxOcrPerRequest, maxGptPerRequest));
        sb.append(String.format(Locale.ROOT, "    클라이언트가 결과를 못 받은 요청에 쓰인 호출: OCR %d회 / GPT %d회%n",
            countType(wasted, "OCR"), countType(wasted, "GPT")));
        sb.append(String.format(Locale.ROOT, "      └ 그중 클라이언트가 이미 포기한 뒤에 나간 호출: OCR %d회 / GPT %d회%n",
            countType(afterGiveUp, "OCR"), countType(afterGiveUp, "GPT")));
        if (unmatched > 0) {
            sb.append(String.format(Locale.ROOT, "    (클라이언트 기록과 매칭 안 된 호출 %d회: 부하 종료 시점에 응답을 못 받은 요청 등)%n",
                unmatched));
        }
    }

    private void appendTomcatSection(StringBuilder sb, ScenarioResult r, int tomcatMaxThreads) {
        List<TimelineSample> load = r.timeline().stream().filter(t -> t.phase().equals("LOAD"))
            .toList();
        int maxActive = r.timeline().stream().mapToInt(t -> t.tomcat().active()).max().orElse(0);
        int maxQueued = r.timeline().stream().mapToInt(t -> t.tomcat().queued()).max().orElse(0);
        long maxConn = r.timeline().stream().mapToLong(t -> t.tomcat().connections()).max()
            .orElse(-1);
        long saturatedTicks = load.stream()
            .filter(t -> t.tomcat().active() >= tomcatMaxThreads).count();

        sb.append("\n  [Tomcat]\n");
        sb.append(String.format(Locale.ROOT, "    최대 사용 스레드 %d/%d, 최대 대기열 %d건, 최대 연결 %d개%n",
            maxActive, tomcatMaxThreads, maxQueued, maxConn));
        sb.append(String.format(Locale.ROOT, "    부하 구간 중 스레드가 전부 사용 중이었던 비율: %.0f%%%n",
            load.isEmpty() ? 0.0 : 100.0 * saturatedTicks / load.size()));
        if (r.scenario().attackers() > 0) {
            sb.append(String.format(Locale.ROOT,
                "    부하 종료 → 클라이언트 전원 종료 %.1fs → 서버 분석 처리 완료 %.1fs (부하 종료 기준)%s%n",
                (r.clientsDoneMs() - r.loadEndMs()) / 1000.0,
                (r.serverIdleMs() - r.loadEndMs()) / 1000.0,
                r.drained() ? "" : " ※ drain 타임아웃 도달, 아직 처리 중"));
        }
    }

    private void appendVictimSection(StringBuilder sb, ScenarioResult r, VictimStats baseline) {
        sb.append("\n  [다른 API 영향: GET ").append(VICTIM_PATH).append("]\n");
        for (String phase : List.of("LOAD", "DRAIN")) {
            VictimStats v = VictimStats.of(r.victimSamples(), x -> x.phase().equals(phase));
            if (v.count() == 0) {
                continue;
            }
            String label = phase.equals("LOAD") ? "부하 중" : "부하 후(서버 정리 중)";
            sb.append(String.format(Locale.ROOT, "    %s: 호출 %d건 / 성공 %d / 클라이언트 타임아웃 %d (%.1f%%)%n",
                label, v.count(), v.ok(), v.timeouts(), 100.0 * v.timeouts() / v.count()));
            sb.append("      성공 건 응답 시간(ms) ").append(statsHeader());
            sb.append("      ").append(statsRow("", v.okLatencies()));
        }
        VictimStats load = VictimStats.of(r.victimSamples(), x -> x.phase().equals("LOAD"));
        if (baseline != null && baseline.ok() > 0 && load.ok() > 0
            && !r.scenario().key().equals("baseline")) {
            double baseP50 = percentile(baseline.okLatencies(), 50);
            double loadP50 = percentile(load.okLatencies(), 50);
            double baseP95 = percentile(baseline.okLatencies(), 95);
            double loadP95 = percentile(load.okLatencies(), 95);
            sb.append(String.format(Locale.ROOT,
                "    기준선 대비 (부하 중 성공 건): p50 %.1fms → %.1fms (%.0f배), p95 %.1fms → %.1fms (%.0f배)%n",
                baseP50, loadP50, loadP50 / baseP50, baseP95, loadP95, loadP95 / baseP95));
        }
    }

    // ------------------------------------------------------------------ CSV

    private void writeTimelineCsv(Path path, List<ScenarioResult> results) throws IOException {
        try (PrintWriter w = writer(path)) {
            w.println("scenario,phase,t_ms,tomcat_active,tomcat_pool,tomcat_max,tomcat_queue,"
                + "connections,server_analyze_in_progress,bulkhead_in_use,client_analyze_inflight,"
                + "ocr_calls,gpt_calls");
            for (ScenarioResult r : results) {
                for (TimelineSample t : r.timeline()) {
                    TomcatSnapshot s = t.tomcat();
                    w.println(String.join(",", r.scenario().key(), t.phase(),
                        String.valueOf(t.tMs()), String.valueOf(s.active()),
                        String.valueOf(s.poolSize()), String.valueOf(s.maxPoolSize()),
                        String.valueOf(s.queued()), String.valueOf(s.connections()),
                        String.valueOf(t.serverInProgress()), String.valueOf(t.bulkheadInUse()),
                        String.valueOf(t.clientInflight()),
                        String.valueOf(t.ocrCalls()), String.valueOf(t.gptCalls())));
                }
            }
        }
    }

    private void writeVictimCsv(Path path, List<ScenarioResult> results) throws IOException {
        try (PrintWriter w = writer(path)) {
            w.println("scenario,phase,start_ms,latency_ms,outcome");
            for (ScenarioResult r : results) {
                for (VictimSample v : r.victimSamples()) {
                    w.println(String.join(",", r.scenario().key(), v.phase(),
                        String.valueOf(v.startMs()), fmt(v.latencyMs()), v.outcome()));
                }
            }
        }
    }

    private void writeAnalyzeCsv(Path path, List<ScenarioResult> results) throws IOException {
        try (PrintWriter w = writer(path)) {
            w.println("scenario,request_id,start_ms,end_ms,latency_ms,outcome,ocr_calls,gpt_calls,"
                + "calls_after_client_gave_up");
            for (ScenarioResult r : results) {
                Map<String, List<ExternalCallAt>> callsById = r.externalCalls().stream()
                    .filter(e -> e.requestId() != null)
                    .collect(Collectors.groupingBy(ExternalCallAt::requestId));
                for (AnalyzeSample a : r.analyzeSamples()) {
                    List<ExternalCallAt> calls = callsById.getOrDefault(a.id(), List.of());
                    long afterGiveUp = a.outcome().equals("CLIENT_TIMEOUT")
                        ? calls.stream().filter(e -> e.atMs() > a.endMs()).count() : 0;
                    w.println(String.join(",", r.scenario().key(), a.id(),
                        String.valueOf(a.startMs()), String.valueOf(a.endMs()),
                        String.valueOf(a.endMs() - a.startMs()), a.outcome(),
                        String.valueOf(countType(calls, "OCR")),
                        String.valueOf(countType(calls, "GPT")), String.valueOf(afterGiveUp)));
                }
            }
        }
    }

    private static PrintWriter writer(Path path) throws IOException {
        PrintWriter w = new PrintWriter(Files.newBufferedWriter(path, StandardCharsets.UTF_8));
        w.print('﻿');
        return w;
    }

    // ------------------------------------------------------------------ 통계 유틸

    private static String statsHeader() {
        return String.format("%-8s %5s %9s %9s %9s %9s %9s%n", "", "n", "mean", "p50", "p95",
            "p99", "max");
    }

    private static String statsRow(String label, double[] values) {
        double[] v = Arrays.stream(values).sorted().toArray();
        if (v.length == 0) {
            return String.format(Locale.ROOT, "%-8s %5d  (no data)%n", label, 0);
        }
        return String.format(Locale.ROOT, "%-8s %5d %9.1f %9.1f %9.1f %9.1f %9.1f%n", label,
            v.length, Arrays.stream(v).average().orElse(Double.NaN), percentile(v, 50),
            percentile(v, 95), percentile(v, 99), v[v.length - 1]);
    }

    private static double percentile(double[] values, double p) {
        double[] v = Arrays.stream(values).sorted().toArray();
        if (v.length == 0) {
            return Double.NaN;
        }
        double rank = p / 100.0 * (v.length - 1);
        int lo = (int) Math.floor(rank);
        int hi = (int) Math.ceil(rank);
        return v[lo] + (v[hi] - v[lo]) * (rank - lo);
    }

    private static long countType(Collection<ExternalCallAt> calls, String type) {
        return calls.stream().filter(e -> e.type().equals(type)).count();
    }

    private static double ratio(long a, long b) {
        return b == 0 ? 0.0 : (double) a / b;
    }

    private static long elapsedMs(long t0) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - t0);
    }

    private static String fmt(double d) {
        return Double.isNaN(d) ? "" : String.format(Locale.ROOT, "%.1f", d);
    }

    private static int envInt(String key, int defaultValue) {
        String v = System.getenv(key);
        return v == null || v.isBlank() ? defaultValue : Integer.parseInt(v.trim());
    }

    private static void log(String format, Object... args) {
        System.out.printf("[surge-bench] " + format + "%n", args);
    }

    // ------------------------------------------------------------------ 기록용 타입

    private record Config(int attackers, long durationMs, long baselineDurationMs,
                          long clientTimeoutMs, long victimTimeoutMs, long probeIntervalMs,
                          long ocrDelayMs, long gptDelayMs, long outageOcrDelayMs,
                          long drainTimeoutMs, long rejectBackoffMs, List<String> scenarioKeys,
                          Path outDir) {

        static Config fromEnv() {
            String scenarios = Objects.requireNonNullElse(System.getenv("SURGE_SCENARIOS"),
                "baseline,slow,outage");
            return new Config(
                envInt("SURGE_ATTACKERS", 300),
                envInt("SURGE_DURATION_SEC", 30) * 1000L,
                envInt("SURGE_BASELINE_SEC", 10) * 1000L,
                envInt("SURGE_CLIENT_TIMEOUT_MS", 10_000),
                envInt("SURGE_VICTIM_TIMEOUT_MS", 10_000),
                envInt("SURGE_PROBE_INTERVAL_MS", 250),
                envInt("SURGE_OCR_DELAY_MS", 1_500),
                envInt("SURGE_GPT_DELAY_MS", 3_500),
                envInt("SURGE_OUTAGE_OCR_DELAY_MS", 6_000),
                envInt("SURGE_DRAIN_TIMEOUT_SEC", 120) * 1000L,
                envInt("SURGE_REJECT_BACKOFF_MS", 100),
                Arrays.stream(scenarios.split(",")).map(String::trim).toList(),
                Path.of(Objects.requireNonNullElse(System.getenv("SURGE_BENCH_OUT"),
                    "benchmark/results")));
        }
    }

    private record Scenario(String key, String title, long ocrDelayMs, long gptDelayMs,
                            int attackers, long durationMs) {

    }

    private record ScenarioResult(Scenario scenario, long loadEndMs, long clientsDoneMs,
                                  long serverIdleMs, boolean drained, int serverCompleted,
                                  long bulkheadPermitted, long bulkheadRejected,
                                  List<AnalyzeSample> analyzeSamples,
                                  List<VictimSample> victimSamples,
                                  List<TimelineSample> timeline,
                                  List<ExternalCallAt> externalCalls) {

        long drainMs() {
            return serverIdleMs - loadEndMs;
        }
    }

    private static final class Recorder {

        final ConcurrentLinkedQueue<AnalyzeSample> analyze = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<VictimSample> victim = new ConcurrentLinkedQueue<>();
        final ConcurrentLinkedQueue<TimelineSample> timeline = new ConcurrentLinkedQueue<>();
    }

    private record AnalyzeSample(String id, long startMs, long endMs, String outcome) {

    }

    private record VictimSample(String phase, long startMs, double latencyMs, String outcome) {

    }

    private record VictimStats(int count, int ok, int timeouts, double[] okLatencies) {

        static VictimStats of(List<VictimSample> samples, Predicate<VictimSample> filter) {
            List<VictimSample> list = samples.stream().filter(filter).toList();
            double[] okLatencies = list.stream().filter(v -> v.outcome().equals("HTTP_200"))
                .mapToDouble(VictimSample::latencyMs).toArray();
            int timeouts = (int) list.stream().filter(v -> v.outcome().equals("CLIENT_TIMEOUT"))
                .count();
            return new VictimStats(list.size(), okLatencies.length, timeouts, okLatencies);
        }
    }

    private record TimelineSample(String phase, long tMs, TomcatSnapshot tomcat,
                                  int serverInProgress, int bulkheadInUse, int clientInflight,
                                  int ocrCalls, int gptCalls) {

    }

    private record TomcatSnapshot(int active, int poolSize, int maxPoolSize, int queued,
                                  long connections) {

    }

    private record TomcatProbe(ThreadPoolExecutor pool, AbstractProtocol<?> protocol) {

        TomcatSnapshot snapshot() {
            return new TomcatSnapshot(pool.getActiveCount(), pool.getPoolSize(),
                pool.getMaximumPoolSize(), pool.getQueue().size(),
                protocol == null ? -1 : protocol.getConnectionCount());
        }
    }

    private record ExternalCall(String type, String requestId, long atNanos) {

    }

    private record ExternalCallAt(String type, String requestId, long atMs) {

    }

    /**
     * Resilience4j 벌크헤드 상태를 읽고, 이벤트로 통과/거절 수를 센다. 허용 수가 Integer.MAX_VALUE면 꺼진 것으로 본다
     */
    private static final class BulkheadProbe {

        private final Bulkhead bulkhead;
        private final LongAdder permitted = new LongAdder();
        private final LongAdder rejected = new LongAdder();

        private BulkheadProbe(Bulkhead bulkhead) {
            this.bulkhead = bulkhead;
        }

        static BulkheadProbe of(Bulkhead bulkhead) {
            BulkheadProbe probe = new BulkheadProbe(bulkhead);
            bulkhead.getEventPublisher()
                .onCallPermitted(event -> probe.permitted.increment())
                .onCallRejected(event -> probe.rejected.increment());
            return probe;
        }

        boolean isEnabled() {
            return getMaxConcurrent() < Integer.MAX_VALUE;
        }

        int getMaxConcurrent() {
            return bulkhead.getBulkheadConfig().getMaxConcurrentCalls();
        }

        long getMaxWaitMs() {
            return bulkhead.getBulkheadConfig().getMaxWaitDuration().toMillis();
        }

        int getInUse() {
            return isEnabled()
                ? getMaxConcurrent() - bulkhead.getMetrics().getAvailableConcurrentCalls() : 0;
        }

        long getPermittedCount() {
            return permitted.sum();
        }

        long getRejectedCount() {
            return rejected.sum();
        }
    }

    // ------------------------------------------------------------------ 외부 API 스텁

    /**
     * Clova OCR(/ocr)과 OpenAI(/gpt)를 흉내 내는 Dispatcher.
     * <p>
     * 요청 본문에 들어 있는 요청 ID(surge-...)를 뽑아 어느 분석 요청이 만든 호출인지 기록한다. OCR 응답의 첫 필드에 같은 ID를 넣어 두므로
     * GPT 요청 본문(OCR 결과 JSON)에서도 ID를 찾을 수 있다.
     */
    private static final class ExternalApiStub extends Dispatcher {

        private final ObjectMapper mapper = new ObjectMapper();
        private final AtomicInteger ocrCalls = new AtomicInteger();
        private final AtomicInteger gptCalls = new AtomicInteger();
        private final ConcurrentLinkedQueue<ExternalCall> calls = new ConcurrentLinkedQueue<>();
        private final String gptBody;
        private volatile long ocrDelayMs;
        private volatile long gptDelayMs;

        ExternalApiStub() {
            try {
                String content = mapper.writeValueAsString(new ParsedReceiptResponse("김밥천국",
                    "2024-02-15 15:30:00", List.of(new ItemSummary("참치김밥", 2, 4500),
                    new ItemSummary("라면", 1, 4000))));
                this.gptBody = mapper.writeValueAsString(new ChatGptResponse(
                    List.of(new ChatGptResponse.Choice(0,
                        new ChatGptResponse.ResponseMessage("assistant", content))),
                    new ChatGptResponse.Usage(150, 100, 250)));
            } catch (JsonProcessingException e) {
                throw new IllegalStateException(e);
            }
        }

        void configure(long ocrDelayMs, long gptDelayMs) {
            this.ocrDelayMs = ocrDelayMs;
            this.gptDelayMs = gptDelayMs;
        }

        void reset() {
            ocrCalls.set(0);
            gptCalls.set(0);
            calls.clear();
        }

        List<ExternalCallAt> snapshotCalls(long t0) {
            return calls.stream().map(c -> new ExternalCallAt(c.type(), c.requestId(),
                TimeUnit.NANOSECONDS.toMillis(c.atNanos() - t0))).toList();
        }

        @Override
        public MockResponse dispatch(RecordedRequest request) {
            long at = System.nanoTime();
            String path = request.getPath() == null ? "" : request.getPath();
            String body = request.getBody().readUtf8();
            String id = extractId(body);
            try {
                if (path.startsWith("/ocr")) {
                    ocrCalls.incrementAndGet();
                    calls.add(new ExternalCall("OCR", id, at));
                    return json(ocrBody(id)).setHeadersDelay(ocrDelayMs, TimeUnit.MILLISECONDS);
                }
                if (path.startsWith("/gpt")) {
                    gptCalls.incrementAndGet();
                    calls.add(new ExternalCall("GPT", id, at));
                    return json(gptBody).setHeadersDelay(gptDelayMs, TimeUnit.MILLISECONDS);
                }
            } catch (JsonProcessingException e) {
                return new MockResponse().setResponseCode(500);
            }
            return new MockResponse().setResponseCode(404);
        }

        private String ocrBody(String id) throws JsonProcessingException {
            return mapper.writeValueAsString(new GeneralOcrResponse("V2", "surge-bench",
                List.of(new ImageResult("SUCCESS", "SUCCESS", List.of(
                    new Field(id == null ? "unknown" : id, 0.99f, true),
                    new Field("김밥천국", 0.99f, true),
                    new Field("참치김밥", 0.99f, false),
                    new Field("9000", 0.99f, true),
                    new Field("라면", 0.99f, false),
                    new Field("4000", 0.99f, true))))));
        }

        private static MockResponse json(String body) {
            return new MockResponse()
                .setResponseCode(200)
                .addHeader("Content-Type", "application/json; charset=utf-8")
                .setBody(body);
        }

        private static String extractId(String body) {
            Matcher m = REQUEST_ID.matcher(body);
            return m.find() ? m.group() : null;
        }
    }

    // ------------------------------------------------------------------ 서버 측 계측

    @TestConfiguration
    static class ServerSideCounterConfig {

        /**
         * Tomcat 스레드가 실제로 분석 요청을 잡고 있는 동안을 센다. 클라이언트가 타임아웃으로 떠나도 서버는 계속 처리하는지 확인하기 위함
         */
        @Bean
        FilterRegistrationBean<Filter> analyzeInProgressCounter() {
            Filter filter = (request, response, chain) -> {
                SERVER_ANALYZE_IN_PROGRESS.incrementAndGet();
                try {
                    chain.doFilter(request, response);
                } finally {
                    SERVER_ANALYZE_IN_PROGRESS.decrementAndGet();
                    SERVER_ANALYZE_COMPLETED.incrementAndGet();
                }
            };
            FilterRegistrationBean<Filter> bean = new FilterRegistrationBean<>(filter);
            bean.addUrlPatterns(ANALYZE_PATH);
            bean.setOrder(Ordered.HIGHEST_PRECEDENCE);
            return bean;
        }
    }
}
