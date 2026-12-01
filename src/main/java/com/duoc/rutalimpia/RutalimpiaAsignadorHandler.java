package com.duoc.rutalimpia;

import com.amazonaws.services.lambda.runtime.Context;
import com.amazonaws.services.lambda.runtime.RequestHandler;
import com.amazonaws.services.lambda.runtime.events.SQSEvent;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.NullNode;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;

/** Consumes created-request events from SQS and coordinates Flotas, Rutas, and Solicitudes. */
public class RutalimpiaAsignadorHandler implements RequestHandler<SQSEvent, Void> {

    private static final ObjectMapper JSON = new ObjectMapper();
    private static final HttpClient HTTP = HttpClient.newBuilder()
            .connectTimeout(Duration.ofSeconds(5))
            .build();

    private final String flotasApiUrl = requiredEnv("FLOTAS_API_URL");
    private final String rutasApiUrl = requiredEnv("RUTAS_API_URL");
    private final String solicitudesApiUrl = requiredEnv("SOLICITUDES_API_URL");
    private final String queueUrl = requiredEnv("SQS_QUEUE_URL");
    private final int retryDelaySeconds = Integer.parseInt(
            System.getenv().getOrDefault("RETRY_DELAY_SECONDS", "300"));

    @Override
    public Void handleRequest(SQSEvent event, Context context) {
        for (SQSEvent.SQSMessage message : event.getRecords()) {
            try {
                process(message.getBody(), context);
            } catch (Exception e) {
                context.getLogger().log("Assignment failed: " + e.getMessage());
                // The SQS event source retries this record; repeated failures go to the configured DLQ.
                throw new IllegalStateException("Could not process SQS message " + message.getMessageId(), e);
            }
        }
        return null;
    }

    private void process(String body, Context context) throws Exception {
        SolicitudEvent solicitud = JSON.readValue(body, SolicitudEvent.class);
        if (solicitud.solicitudId == null || isBlank(solicitud.direccion)) {
            throw new IllegalArgumentException("Event must include solicitudId and direccion");
        }

        JsonNode existingStop = findExistingStop(solicitud.solicitudId);
        if (existingStop != null) {
            updateSolicitudAsAssigned(solicitud);
            context.getLogger().log("Solicitud " + solicitud.solicitudId + " already has a stop; marked assigned.");
            return;
        }

        List<Camion> camiones = getList(flotasApiUrl + "/camiones/estado/DISPONIBLE", Camion.class);
        if (camiones.isEmpty()) {
            requeue(body);
            context.getLogger().log("No available truck for solicitud " + solicitud.solicitudId
                    + "; requeued after " + retryDelaySeconds + " seconds.");
            return;
        }

        Camion camion = camiones.get(0);
        Ruta ruta = findActiveRoute(camion.id);
        if (ruta == null) {
            ruta = createRoute(solicitud, camion.id);
        }

        int nextOrder = nextStopOrder(ruta.id);
        Map<String, Object> parada = new HashMap<>();
        parada.put("direccion", solicitud.direccion);
        parada.put("orden", nextOrder);
        parada.put("observacion", "Retiro " + nullSafe(solicitud.folio)
                + " - residuo: " + nullSafe(solicitud.tipoResiduo));
        parada.put("estado", "PENDIENTE");
        parada.put("solicitudId", solicitud.solicitudId);
        postJson(rutasApiUrl + "/paradas/ruta/" + ruta.id, parada);

        updateSolicitudAsAssigned(solicitud);
        context.getLogger().log("Assigned solicitud " + solicitud.solicitudId
                + " to truck " + camion.id + " and route " + ruta.id + ".");
    }

    private JsonNode findExistingStop(Long solicitudId) throws Exception {
        JsonNode stops = getJson(rutasApiUrl + "/paradas");
        if (!stops.isArray()) {
            throw new IllegalStateException("Rutas /paradas response was not a JSON array");
        }
        for (JsonNode stop : stops) {
            if (stop.path("solicitudId").asLong(-1) == solicitudId) {
                return stop;
            }
        }
        return null;
    }

    private Ruta findActiveRoute(Long camionId) throws Exception {
        List<Ruta> rutas = getList(rutasApiUrl + "/rutas/camion/" + camionId, Ruta.class);
        return rutas.stream()
                .filter(ruta -> "ACTIVA".equalsIgnoreCase(ruta.estado))
                .findFirst()
                .orElse(null);
    }

    private Ruta createRoute(SolicitudEvent solicitud, Long camionId) throws Exception {
        Map<String, Object> nuevaRuta = new HashMap<>();
        nuevaRuta.put("nombre", "Ruta " + (isBlank(solicitud.folio) ? solicitud.solicitudId : solicitud.folio));
        nuevaRuta.put("sector", "GENERAL");
        nuevaRuta.put("diaRecoleccion", isBlank(solicitud.fechaCreacion)
                ? LocalDate.now().toString() : solicitud.fechaCreacion);
        nuevaRuta.put("estado", "ACTIVA");
        nuevaRuta.put("camionId", camionId);
        return JSON.treeToValue(postJson(rutasApiUrl + "/rutas", nuevaRuta), Ruta.class);
    }

    private int nextStopOrder(Long rutaId) throws Exception {
        JsonNode stops = getJson(rutasApiUrl + "/paradas/ruta/" + rutaId);
        if (!stops.isArray()) {
            throw new IllegalStateException("Rutas stops response was not a JSON array");
        }
        int maxOrder = 0;
        for (JsonNode stop : stops) {
            maxOrder = Math.max(maxOrder, stop.path("orden").asInt(0));
        }
        return maxOrder + 1;
    }

    private void updateSolicitudAsAssigned(SolicitudEvent solicitud) throws Exception {
        Map<String, Object> update = new HashMap<>();
        update.put("direccion", solicitud.direccion);
        update.put("tipoResiduo", solicitud.tipoResiduo);
        update.put("horarioPreferido", solicitud.horarioPreferido);
        update.put("estado", "ASIGNADA");
        postOrPutJson("PUT", solicitudesApiUrl + "/solicitudes/" + solicitud.solicitudId, update);
    }

    private void requeue(String body) {
        if (retryDelaySeconds < 0 || retryDelaySeconds > 900) {
            throw new IllegalStateException("RETRY_DELAY_SECONDS must be from 0 to 900");
        }
        Region region = Region.of(System.getenv().getOrDefault("AWS_REGION", "us-east-1"));
        try (SqsClient sqs = SqsClient.builder().region(region).build()) {
            sqs.sendMessage(SendMessageRequest.builder()
                    .queueUrl(queueUrl)
                    .messageBody(body)
                    .delaySeconds(retryDelaySeconds)
                    .build());
        }
    }

    private <T> List<T> getList(String url, Class<T> itemType) throws Exception {
        JsonNode array = getJson(url);
        if (!array.isArray()) {
            throw new IllegalStateException("Expected JSON array from " + url);
        }
        List<T> result = new ArrayList<>();
        for (JsonNode item : array) {
            result.add(JSON.treeToValue(item, itemType));
        }
        return result;
    }

    private JsonNode getJson(String url) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .GET()
                .header("Accept", "application/json")
                .build();
        return send(request);
    }

    private JsonNode postJson(String url, Object payload) throws Exception {
        return postOrPutJson("POST", url, payload);
    }

    private JsonNode postOrPutJson(String method, String url, Object payload) throws Exception {
        String body = JSON.writeValueAsString(payload);
        HttpRequest request = HttpRequest.newBuilder(URI.create(url))
                .timeout(Duration.ofSeconds(10))
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .method(method, HttpRequest.BodyPublishers.ofString(body))
                .build();
        return send(request);
    }

    private JsonNode send(HttpRequest request) throws IOException, InterruptedException {
        HttpResponse<String> response = HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IllegalStateException("HTTP " + response.statusCode() + " from "
                    + request.uri().getPath() + ": " + truncate(response.body()));
        }
        if (response.body() == null || response.body().isBlank()) {
            return NullNode.instance;
        }
        return JSON.readTree(response.body());
    }

    private static String requiredEnv(String name) {
        String value = System.getenv(name);
        if (isBlank(value)) {
            throw new IllegalStateException("Missing required environment variable " + name);
        }
        return value.replaceAll("/+$", "");
    }

    private static boolean isBlank(String value) {
        return value == null || value.isBlank();
    }

    private static String nullSafe(String value) {
        return value == null ? "" : value;
    }

    private static String truncate(String value) {
        if (value == null) return "";
        return value.length() <= 300 ? value : value.substring(0, 300);
    }

    public static class SolicitudEvent {
        public String eventId;
        public String eventType;
        public Long solicitudId;
        public String folio;
        public String direccion;
        public String tipoResiduo;
        public String horarioPreferido;
        public Long vecinoId;
        public String fechaCreacion;
    }

    public static class Camion {
        public Long id;
        public String patente;
        public Double capacidadKg;
        public String estado;
        public Long conductorId;
    }

    public static class Ruta {
        public Long id;
        public String nombre;
        public String sector;
        public String diaRecoleccion;
        public String estado;
        public Long camionId;
    }
}
