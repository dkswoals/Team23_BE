package kappzzang.jeongsan.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.bulkhead.annotation.Bulkhead;
import kappzzang.jeongsan.dto.Image;
import kappzzang.jeongsan.dto.response.ParsedReceiptResponse;
import kappzzang.jeongsan.global.client.clova.ClovaApiClient;
import kappzzang.jeongsan.global.client.dto.response.ChatGptResponse;
import kappzzang.jeongsan.global.client.dto.response.GeneralOcrResponse;
import kappzzang.jeongsan.global.client.openai.OpenAiApiClient;
import kappzzang.jeongsan.global.common.enumeration.ErrorType;
import kappzzang.jeongsan.global.exception.JeongsanException;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Service;

@Service
@RequiredArgsConstructor
public class ReceiptService {

    public static final String RECEIPT_ANALYSIS_BULKHEAD = "receiptAnalysis";

    private final ClovaApiClient clovaApiClient;
    private final OpenAiApiClient openAiApiClient;
    private final ObjectMapper objectMapper;

    /**
     * OCR → GPT 파이프라인 전체를 벌크헤드 안에서 실행한다. 동시 실행 수(application.yml)를 넘으면 BulkheadFullException으로
     * 즉시 거절되고 RECEIPT_ANALYSIS_BUSY(503)로 응답해, 느린 외부 API 호출이 Tomcat 스레드를 전부 점유하지 못하게 한다.
     */
    @Bulkhead(name = RECEIPT_ANALYSIS_BULKHEAD)
    public ParsedReceiptResponse extractReceiptData(Image image) {
        try {
            GeneralOcrResponse generalOcrResponse = clovaApiClient.requestClovaGeneralOcr(image);
            String parsedOcrResponse = objectMapper.writeValueAsString(
                generalOcrResponse.images().getFirst());
            ChatGptResponse gptResponse = openAiApiClient.extractDataUsingGPT(
                parsedOcrResponse);
            return objectMapper.readValue(gptResponse.choices().getFirst().message().content(),
                ParsedReceiptResponse.class);
        } catch (JeongsanException e) {
            throw e;
        } catch (JsonProcessingException e) {
            throw new JeongsanException(ErrorType.INTERNAL_SERVER_ERROR);
        } catch (RuntimeException e) {
            throw new JeongsanException(ErrorType.RECEIPT_EXTRACTION_FAILED);
        }
    }
}
