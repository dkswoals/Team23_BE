package kappzzang.jeongsan.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.BDDMockito.given;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

import io.github.resilience4j.bulkhead.Bulkhead;
import io.github.resilience4j.bulkhead.BulkheadConfig;
import io.github.resilience4j.bulkhead.BulkheadFullException;
import io.github.resilience4j.bulkhead.BulkheadRegistry;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import kappzzang.jeongsan.dto.Image;
import kappzzang.jeongsan.global.client.clova.ClovaApiClient;
import kappzzang.jeongsan.global.client.openai.OpenAiApiClient;
import kappzzang.jeongsan.global.common.dto.JeongsanApiResponse;
import kappzzang.jeongsan.global.common.enumeration.ErrorType;
import kappzzang.jeongsan.global.exception.GlobalExceptionHandler;
import kappzzang.jeongsan.global.exception.JeongsanException;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;

@SpringBootTest
@TestPropertySource(locations = "classpath:application-test.properties")
class ReceiptAnalysisBulkheadTest {

    private static final long WAIT_SECONDS = 5;

    @Autowired
    private ReceiptService receiptService;

    @Autowired
    private BulkheadRegistry bulkheadRegistry;

    @MockBean
    private ClovaApiClient clovaApiClient;

    @MockBean
    private OpenAiApiClient openAiApiClient;

    private final Image image = new Image("jpg", null, "TEST_IMAGE_DATA", "TEST_IMAGE");
    private ExecutorService executor;
    private CountDownLatch release;

    @BeforeEach
    void setUp() {
        executor = Executors.newCachedThreadPool();
        release = new CountDownLatch(1);
    }

    @AfterEach
    void tearDown() {
        release.countDown();
        executor.shutdownNow();
    }

    @Test
    @DisplayName("영수증 분석 벌크헤드는 동시 5건, 대기 없이 즉시 거절하도록 설정되어 있다")
    void bulkheadConfig() {
        BulkheadConfig config = analysisBulkhead().getBulkheadConfig();

        assertThat(config.getMaxConcurrentCalls()).isEqualTo(5);
        assertThat(config.getMaxWaitDuration()).isEqualTo(Duration.ZERO);
    }

    @Test
    @DisplayName("허용 수만큼 분석이 진행 중이면, 다음 요청은 외부 API를 호출하지 않고 즉시 거절된다")
    void extractReceiptData_whenBulkheadFull_thenRejectImmediately() throws Exception {
        // given
        Bulkhead bulkhead = analysisBulkhead();
        int maxConcurrent = bulkhead.getBulkheadConfig().getMaxConcurrentCalls();
        List<Future<Throwable>> running = occupy(maxConcurrent);

        // when
        long start = System.nanoTime();
        assertThatThrownBy(() -> receiptService.extractReceiptData(image))
            .isInstanceOf(BulkheadFullException.class);
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);

        // then
        assertThat(elapsedMs).isLessThan(100);
        verify(clovaApiClient, times(maxConcurrent)).requestClovaGeneralOcr(any());
        assertThat(bulkhead.getMetrics().getAvailableConcurrentCalls()).isZero();

        release.countDown();
        for (Future<Throwable> f : running) {
            assertThat(f.get(WAIT_SECONDS, TimeUnit.SECONDS)).isInstanceOf(JeongsanException.class);
        }
    }

    @Test
    @DisplayName("진행 중이던 분석이 끝나면(예외로 끝나도) 자리가 반납되어, 다음 요청은 정상 실행된다")
    void extractReceiptData_afterRunningFinish_thenPermitted() throws Exception {
        // given
        Bulkhead bulkhead = analysisBulkhead();
        int maxConcurrent = bulkhead.getBulkheadConfig().getMaxConcurrentCalls();
        List<Future<Throwable>> running = occupy(maxConcurrent);

        // when
        release.countDown();
        for (Future<Throwable> f : running) {
            f.get(WAIT_SECONDS, TimeUnit.SECONDS);
        }

        // then: 벌크헤드를 통과해 OCR까지 호출된다 (Mock OCR이 인식 실패를 던짐)
        assertThat(bulkhead.getMetrics().getAvailableConcurrentCalls()).isEqualTo(maxConcurrent);
        assertThatThrownBy(() -> receiptService.extractReceiptData(image))
            .isInstanceOf(JeongsanException.class)
            .extracting("errorType")
            .isEqualTo(ErrorType.RECEIPT_RECOGNITION_FAILED);
    }

    @Test
    @DisplayName("벌크헤드 거절은 503 RECEIPT_ANALYSIS_BUSY 응답으로 변환된다")
    void bulkheadFullException_mappedTo503() {
        BulkheadFullException exception = BulkheadFullException.createBulkheadFullException(
            analysisBulkhead());

        ResponseEntity<JeongsanApiResponse<Void>> response = new GlobalExceptionHandler()
            .bulkheadFullExceptionHandler(exception);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.SERVICE_UNAVAILABLE);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().getErrorCode())
            .isEqualTo(ErrorType.RECEIPT_ANALYSIS_BUSY.getErrorCode());
    }

    private Bulkhead analysisBulkhead() {
        return bulkheadRegistry.bulkhead(ReceiptService.RECEIPT_ANALYSIS_BULKHEAD);
    }

    /**
     * release 래치가 풀릴 때까지 OCR 단계에서 멈춰 있는 분석 요청 count건으로 벌크헤드 자리를 채운다. 각 요청은 래치가 풀리면 인식 실패로
     * 끝난다. 모든 요청이 OCR 호출에 들어간 뒤 반환한다.
     */
    private List<Future<Throwable>> occupy(int count) throws InterruptedException {
        CountDownLatch started = new CountDownLatch(count);
        given(clovaApiClient.requestClovaGeneralOcr(any())).willAnswer(invocation -> {
            started.countDown();
            release.await(WAIT_SECONDS, TimeUnit.SECONDS);
            throw new JeongsanException(ErrorType.RECEIPT_RECOGNITION_FAILED);
        });

        List<Future<Throwable>> futures = new ArrayList<>();
        for (int i = 0; i < count; i++) {
            futures.add(executor.submit(() -> {
                try {
                    receiptService.extractReceiptData(image);
                    return null;
                } catch (Throwable t) {
                    return t;
                }
            }));
        }
        assertThat(started.await(WAIT_SECONDS, TimeUnit.SECONDS)).isTrue();
        return futures;
    }
}
