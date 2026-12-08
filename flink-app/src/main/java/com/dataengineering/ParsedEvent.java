package com.dataengineering;

import org.apache.flink.api.java.functions.KeySelector;

/**
 * Resultado del parser tolerante: un evento valido segun el contrato o un
 * registro invalido con su motivo. Siempre conserva el payload original.
 *
 * POJO de Flink: campos publicos y constructor sin argumentos.
 */
public class ParsedEvent {

    public boolean valid;
    /** Motivo de rechazo o de cuarentena; null en eventos validos a tiempo. */
    public String reason;
    /** UUID canonico en minusculas si es valido; texto original si se pudo leer. */
    public String transactionId;
    public String userId;
    public String eventType;
    public Double amount;
    /** Event time en milisegundos UTC; null si no pudo interpretarse. */
    public Long eventTimeMs;
    public String rawPayload;

    public ParsedEvent() {
    }

    static ParsedEvent invalid(String reason, String rawPayload) {
        ParsedEvent event = new ParsedEvent();
        event.valid = false;
        event.reason = reason;
        event.rawPayload = rawPayload;
        return event;
    }

    /** Clave de deduplicacion. */
    public static class ByTransactionId implements KeySelector<ParsedEvent, String> {
        private static final long serialVersionUID = 1L;

        @Override
        public String getKey(ParsedEvent event) {
            return event.transactionId;
        }
    }

    /** Clave de agregacion por ventana. */
    public static class ByEventType implements KeySelector<ParsedEvent, String> {
        private static final long serialVersionUID = 1L;

        @Override
        public String getKey(ParsedEvent event) {
            return event.eventType;
        }
    }
}
