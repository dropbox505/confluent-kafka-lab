package com.cflt.account.lab.exception;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.springframework.context.support.DefaultMessageSourceResolvable;
import org.springframework.core.MethodParameter;
import org.springframework.validation.ObjectError;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.validation.BeanPropertyBindingResult;
import org.springframework.validation.FieldError;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

class GlobalExceptionHandlerTest {

    private final GlobalExceptionHandler handler = new GlobalExceptionHandler();

    @Test
    void hidesNotificationFailureDetailsFromClient() {
        var response = handler.handleNotificationProcessingException(
                new NotificationProcessingException("internal dispatch error"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage())
                .isEqualTo("Notification processing failed. Please try again later.");
        assertThat(response.getBody().getMessage()).doesNotContain("internal dispatch error");
    }

    @Test
    void hidesKafkaFailureDetailsFromClient() {
        var response = handler.handleKafkaPublishException(
                new KafkaPublishException("broker credentials or address"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getBody().getMessage()).isEqualTo("Failed to publish message. Please try again later.");
        assertThat(response.getBody().getMessage()).doesNotContain("broker");
    }

    @Test
    void returnsConsistentBadRequestForMalformedBody() {
        var response = handler.handleInvalidRequest(new HttpMessageNotReadableException("Malformed JSON", null));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage())
                .isEqualTo("Invalid request. Check the request body and parameters.");
    }

    @Test
    void returnsConsistentBadRequestForInvalidParameterType() throws NoSuchMethodException {
        var method = GlobalExceptionHandlerTest.class.getDeclaredMethod("sampleEndpoint", Integer.class);
        var exception = new MethodArgumentTypeMismatchException(
                "not-an-integer", Integer.class, "page", new MethodParameter(method, 0), null);

        var response = handler.handleInvalidRequest(exception);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().isSuccess()).isFalse();
    }

    private static void sampleEndpoint(Integer page) {
    }

    @Test
    void mapsDataConstraintConflictsToConflictResponse() {
        var response = handler.handleDataIntegrityViolation(
                new DataIntegrityViolationException("duplicate key detail"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(response.getBody().getMessage()).isEqualTo("The request conflicts with existing data.");
    }

    @Test
    void mapsMissingResourcesToNotFound() {
        var response = handler.handleResourceNotFound(
                new NoResourceFoundException(HttpMethod.GET, "/missing", "No static resource found."));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
        assertThat(response.getBody().getMessage()).isEqualTo("The requested resource was not found.");
    }

    @Test
    void mapsIllegalArgumentToBadRequest() {
        var response = handler.handleIllegalArgument(new IllegalArgumentException("accountId is required"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage()).isEqualTo("accountId is required");
    }

    @Test
    void mapsMethodNotAllowedToCorrectStatus() {
        var response = handler.handleMethodNotSupported(
                new HttpRequestMethodNotSupportedException("DELETE"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage()).isEqualTo("The requested method is not supported for this endpoint.");
    }

    @Test
    void mapsUnsupportedMediaTypeToCorrectStatus() {
        var response = handler.handleMediaTypeNotSupported(
                new HttpMediaTypeNotSupportedException(MediaType.TEXT_PLAIN, List.of(MediaType.APPLICATION_JSON)));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.UNSUPPORTED_MEDIA_TYPE);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage()).isEqualTo("The request content type is not supported.");
    }

    @Test
    void mapsGenericExceptionToInternalServerError() {
        var response = handler.handleGenericException(new RuntimeException("unexpected NPE"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.INTERNAL_SERVER_ERROR);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage()).isEqualTo("An unexpected error occurred. Please try again later.");
        assertThat(response.getBody().getMessage()).doesNotContain("NPE");
    }

    @Test
    void mapsValidationErrorsToFieldErrorMap() throws NoSuchMethodException {
        var bindingResult = new BeanPropertyBindingResult(new Object(), "accountDto");
        bindingResult.addError(new FieldError("accountDto", "accountId", "must not be blank"));
        bindingResult.addError(new FieldError("accountDto", "currency", "size must be 3"));
        var method = GlobalExceptionHandlerTest.class.getDeclaredMethod("sampleEndpoint", Integer.class);
        var ex = new MethodArgumentNotValidException(new MethodParameter(method, 0), bindingResult);

        var response = handler.handleValidationErrors(ex);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage()).isEqualTo("Validation failed");
        @SuppressWarnings("unchecked")
        Map<String, String> errors = (Map<String, String>) response.getBody().getData();
        assertThat(errors).containsEntry("accountId", "must not be blank")
                .containsEntry("currency", "size must be 3");
    }

    @Test
    void mapsGlobalObjectErrorToObjectNameKey() throws NoSuchMethodException {
        var bindingResult = new BeanPropertyBindingResult(new Object(), "accountDto");
        bindingResult.addError(new ObjectError("accountDto", "account must be active to proceed"));
        var method = GlobalExceptionHandlerTest.class.getDeclaredMethod("sampleEndpoint", Integer.class);
        var ex = new MethodArgumentNotValidException(new MethodParameter(method, 0), bindingResult);

        var response = handler.handleValidationErrors(ex);

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        @SuppressWarnings("unchecked")
        Map<String, String> errors = (Map<String, String>) response.getBody().getData();
        assertThat(errors).containsEntry("accountDto", "account must be active to proceed");
    }

    @Test
    void mapsMissingRequestParamToBadRequest() {
        var response = handler.handleInvalidRequest(
                new MissingServletRequestParameterException("type", "String"));

        assertThat(response.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(response.getBody().isSuccess()).isFalse();
        assertThat(response.getBody().getMessage())
                .isEqualTo("Invalid request. Check the request body and parameters.");
    }
}
