# Lambda asignadora de RutaLimpia

Función AWS Lambda en Java 21 que consume eventos `SOLICITUD_CREADA` desde Amazon SQS y coordina la asignación de solicitudes entre los microservicios de Flotas, Rutas y Solicitudes.

## Flujo

1. Solicitudes guarda la solicitud como `PENDIENTE` y publica el evento en SQS.
2. El mapeo de origen de eventos invoca esta función con lotes de un mensaje.
3. La Lambda busca un camión en estado `DISPONIBLE`.
4. Reutiliza una ruta activa del camión o crea una ruta, y agrega la parada de retiro.
5. Actualiza la solicitud a `ASIGNADA`.
6. Si no hay camiones disponibles, reenvía el evento a la cola con el retraso configurado; la solicitud permanece pendiente.
7. Si ocurre un error técnico, la función falla para que SQS reintente el mensaje y lo envíe a la DLQ tras los reintentos configurados.

La función consulta si la solicitud ya tiene una parada para reducir duplicados ante reentregas. Para garantizar idempotencia ante invocaciones simultáneas, Rutas debería aplicar una restricción única a `solicitudId`.

## Requisitos

- JDK 21.
- Apache Maven 3.9 o compatible instalado y disponible en `PATH`.
- Una cola SQS estándar configurada como origen de eventos de la Lambda.
- Lambda conectada a la VPC y con acceso de red a los microservicios privados.
- Rol de ejecución con permisos para escribir logs, consumir la cola y enviar mensajes de reintento. No se guardan claves AWS en el código; Lambda usa su rol de ejecución.

## Compilar

Desde esta carpeta, ejecutar:

```bash
mvn -B clean package
```

En Windows PowerShell usa el mismo comando. El JAR sombreado, con dependencias, se genera en `target/rutalimpia-asignador.jar`.

## Configuración en AWS Lambda

- Tiempo de ejecución: **Java 21**.
- Controlador:

```text
com.duoc.rutalimpia.RutalimpiaAsignadorHandler::handleRequest
```

- Origen de eventos: cola `rutalimpia-asignacion`, tamaño de lote `1`.
- Red: VPC y subredes con conectividad a EC2; el grupo de seguridad de Lambda debe poder alcanzar los puertos de los servicios.
- Después de desplegar una versión nueva, verifica que el mapeo de eventos esté **Enabled**.

Sube `target/rutalimpia-asignador.jar` como paquete de implementación. No subas `target/` al repositorio: se reconstruye desde el código fuente.

## Variables de entorno

| Variable | Ejemplo de valor | Uso |
| --- | --- | --- |
| `FLOTAS_API_URL` | `http://<host-privado>:8083` | URL base del microservicio de Flotas. |
| `RUTAS_API_URL` | `http://<host-privado>:8082` | URL base del microservicio de Rutas. |
| `SOLICITUDES_API_URL` | `http://<host-privado>:8081` | URL base del microservicio de Solicitudes. |
| `SQS_QUEUE_URL` | URL de la cola SQS | Cola usada para reintentar cuando no hay camiones. |
| `RETRY_DELAY_SECONDS` | `300` | Retraso antes de reintentar; valor de 0 a 900 segundos. |
| `AWS_REGION` | `us-east-1` | Región de SQS; si se omite, se usa `us-east-1`. |

Configura en Lambda los valores privados reales del entorno. No reemplaces `<host-privado>` literalmente ni publiques secretos, tokens o identificadores de cuenta en este README.

## Contrato del mensaje

El cuerpo del mensaje SQS debe contener un JSON con los datos de la solicitud. Ejemplo:

```json
{
  "eventType": "SOLICITUD_CREADA",
  "solicitudId": 1,
  "folio": "RL-ABC12345",
  "direccion": "Av. Ejemplo 123",
  "tipoResiduo": "Papel y carton",
  "horarioPreferido": "Manana",
  "vecinoId": 1,
  "fechaCreacion": "2026-12-01"
}
```

## Verificación

1. Crea una solicitud mediante el endpoint de Solicitudes.
2. Comprueba que se genere un folio y que inicialmente quede `PENDIENTE`.
3. Revisa la invocación de Lambda y sus logs en CloudWatch.
4. Consulta la solicitud y verifica que pase a `ASIGNADA`, con una parada asociada a una ruta activa.
5. Si no hay un camión disponible, verifica que el evento se reprograme y que la solicitud continúe `PENDIENTE`.

No sondees manualmente la cola mientras Lambda consume mensajes, porque competirías con el mapeo de eventos.

## Estructura

```text
.
├── src/main/java/com/duoc/rutalimpia/RutalimpiaAsignadorHandler.java
├── pom.xml
├── README.md
└── .gitignore
```
