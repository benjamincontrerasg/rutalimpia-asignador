# Lambda de asignación de RutaLimpia

Esta función recibe eventos `SOLICITUD_CREADA` desde SQS. Busca un camión disponible, reutiliza una ruta activa de ese camión o crea una, añade la parada y marca la solicitud como `ASIGNADA`. Si no hay camiones disponibles, vuelve a poner el mensaje en la cola con un retraso configurable y la solicitud permanece `PENDIENTE`.

## Requisitos

- JDK 21
- Maven 3.9 o Maven Wrapper
- Una cola SQS estándar con trigger a esta función
- Acceso de red desde Lambda a las URLs privadas de los microservicios
- Permiso `sqs:SendMessage` para reencolar si no hay camiones disponibles

## Compilar

Desde esta carpeta, ejecutar:

```powershell
mvn clean package -DskipTests
```

El paquete para subir a Lambda queda en `target/rutalimpia-asignador.jar`. Si tienes Maven Wrapper, también puedes ejecutar `mvnw.cmd clean package -DskipTests`.

Configurar en Lambda el runtime **Java 21** y el handler:

```text
com.duoc.rutalimpia.RutalimpiaAsignadorHandler::handleRequest
```

Mantener el tamaño del lote del trigger SQS en `1`. La función devuelve error ante fallos técnicos; SQS reintenta y, tras el máximo configurado, envía el mensaje a la DLQ.

## Variables de entorno

| Variable | Ejemplo | Uso |
| --- | --- | --- |
| `FLOTAS_API_URL` | `http://alb-interno` | URL base privada del servicio Flotas. |
| `RUTAS_API_URL` | `http://alb-interno` | URL base privada del servicio Rutas. |
| `SOLICITUDES_API_URL` | `http://alb-interno` | URL base privada del servicio Solicitudes. |
| `SQS_QUEUE_URL` | URL de `rutalimpia-asignacion` | Reencolar cuando no haya camiones disponibles. |
| `RETRY_DELAY_SECONDS` | `300` | Espera antes de intentar otra vez; máximo 900. |

Las tres URLs deben resolver desde la VPC a los servicios correctos. No colocar claves de acceso AWS en estas variables; Lambda debe usar su rol de ejecución.

## Contrato del evento

La Lambda consume el JSON enviado por Solicitudes, con `solicitudId`, `folio`, `direccion`, `tipoResiduo`, `horarioPreferido`, `vecinoId` y `fechaCreacion`.

La función comprueba paradas existentes antes de crear una nueva para tolerar reentregas de SQS. Para una protección completa ante invocaciones simultáneas, Rutas debe añadir una restricción única para `solicitudId`.

## Nota de flujo

Las solicitudes sin camión disponible vuelven a la cola con retraso, manteniendo su estado pendiente. El servicio Flotas conserva el estado actual del camión; la asignación crea o reutiliza una ruta activa y añade una parada. El cambio de estado del camión al comenzar o terminar una jornada debe realizarlo el flujo del conductor en Flotas.
