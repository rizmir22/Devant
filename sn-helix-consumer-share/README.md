# sn-helix-consumer

WSO2 Micro Integrator service that consumes messages from Apache Kafka, routes based on direction, and sends to target systems (ServiceNow or BMC Helix).

## Architecture

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  CONSUMER ARCHITECTURE                                                       │
└──────────────────────────────────────────────────────────────────────────────┘

   Kafka                    Routing                         Target Systems
   ═════                    ═══════                         ══════════════

┌───────────┐          ┌────────────────────┐
│           │          │  Inbound Sequence  │
│   Kafka   │──Poll───▶│                    │
│   Topic   │          │  Extract direction │
│  (Aiven)  │          │         │          │
│           │          └─────────┼──────────┘
└───────────┘                    │
     SSL                         │
                    ┌────────────┴────────────┐
                    │                         │
                    ▼                         ▼
        ┌───────────────────┐    ┌───────────────────┐
        │ HelixToSnSequence │    │ SnToHelixSequence │
        │                   │    │                   │
        │ ├─ Get OAuth      │    │ ├─ Extract data   │
        │ ├─ Send to SN API │    │ └─ Send to Helix  │
        │ └─ Handle errors  │    │                   │
        └─────────┬─────────┘    └─────────┬─────────┘
                  │                         │
                  ▼                         ▼
           ┌───────────┐            ┌───────────┐
           │ServiceNow │            │ BMC Helix │
           │   API     │            │   API     │
           └───────────┘            └───────────┘
```

## Direction-Based Routing

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  MESSAGE ROUTING                                                             │
└──────────────────────────────────────────────────────────────────────────────┘

                    Kafka Message
                         │
                         ▼
               ┌─────────────────┐
               │ Extract         │
               │ $.direction     │
               └────────┬────────┘
                        │
          ┌─────────────┼─────────────┐
          │             │             │
          ▼             ▼             ▼
    "helix-to-sn"  "sn-to-helix"   Unknown
          │             │             │
          ▼             ▼             ▼
   ┌─────────────┐ ┌─────────────┐ ┌─────────┐
   │HelixToSn   │ │SnToHelix   │ │  Log    │
   │Sequence    │ │Sequence    │ │ Warning │
   └─────────────┘ └─────────────┘ └─────────┘
```

## Inbound Endpoint Configuration

**File:** `sn-helix-consumer.xml`

| Parameter | Value | Description |
|-----------|-------|-------------|
| `class` | `KafkaMessageConsumer` | WSO2 Kafka consumer |
| `sequence` | `sn-helix-consumer-inboundSequence` | Main routing sequence |
| `onError` | `sn-helix-consumer-inboundErrorSequence` | Error handler |
| `interval` | `100` | Poll interval (ms) |
| `sequential` | `true` | Process in order |
| `enable.auto.commit` | `false` | Manual offset control |
| `auto.offset.reset` | `earliest` | Start from earliest |

### Kafka Connection

```xml
<parameter name="bootstrap.servers">kafka-xxx.aivencloud.com:17307</parameter>
<parameter name="topic.name">sn-helix-dev-topic-01</parameter>
<parameter name="group.id">sn-helix-consumer-group</parameter>
<parameter name="security.protocol">SSL</parameter>
<parameter name="ssl.truststore.location">/opt/certs/kafka/ca.pem</parameter>
<parameter name="ssl.truststore.type">PEM</parameter>
<parameter name="ssl.keystore.location">/opt/certs/kafka/client.pem</parameter>
<parameter name="ssl.keystore.type">PEM</parameter>
```

## Sequences

### sn-helix-consumer-inboundSequence.xml
Main routing sequence:
1. Log incoming message
2. Extract `direction` field
3. Route to appropriate sequence using `<switch>`

### HelixToSnSequence.xml
Processes Helix → ServiceNow messages:

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  HELIX TO SERVICENOW FLOW                                                    │
└──────────────────────────────────────────────────────────────────────────────┘

Message ──▶ Extract Payload ──▶ OAuth Request ──▶ Check Error
                                     │                  │
                                     │              YES ├──▶ SET_ROLLBACK_ONLY
                                     │                  │         │
                                     │              NO  │         ▼
                                     ▼                  │      DROP
                              Extract Token             │   (retry later)
                                     │                  │
                                     ▼                  │
                              Set Auth Header           │
                                     │                  │
                                     ▼                  │
                              POST to ServiceNow ───────┤
                                     │                  │
                                     ▼              YES │
                              Check HTTP Status ────────┤
                                     │                  │
                                 NO (2xx)               │
                                     │                  │
                                     ▼                  ▼
                              Log Success           ROLLBACK
                                     │
                                     ▼
                              COMMIT OFFSET
                              (next message)
```

**OAuth Configuration (ServiceNow):**
- **Token URL:** `${SN_TOKEN_URL}` (configured via env var)
- **Grant Type:** `password`
- **Client ID:** `${SN_CLIENT_ID}` (configured via env var)

**API Endpoint:**
- **URL:** `${SN_BASE_URL}` (configured via env var)
- **Method:** POST
- **Auth:** Bearer token (obtained via OAuth flow)

### SnToHelixSequence.xml
Processes ServiceNow → Helix messages:
1. Extract payload, event type, and packet type from Kafka message
2. Validate payload is not empty
3. **JWT Login:** POST credentials (`HELIX_USERNAME`, `HELIX_PASSWORD`) to `HelixLoginEndpoint` (`/api/jwt/login`), extract AR-JWT token from response
4. Restore original payload and set `Authorization: AR-JWT <token>` header
5. **Determine query params** by packet type:
   - `update` → `?fields=values(INTG_Response)`
   - `close` / `Ack` → `?fields=values(INTG_Response,intg_inIHSRemedyRefID,intg_inIHSID)`
6. **POST** to `HelixStagingEndpoint` (`/api/arsys/v1/entry/INTG:Affectli:Staging`)
7. On failure at any step, throw error → triggers retry via error sequence

### sn-helix-consumer-inboundErrorSequence.xml
Error handling:
1. Log error details (ERROR_CODE, ERROR_MESSAGE)
2. Log failed message
3. No offset commit (allows retry)

## Error Handling

```
┌──────────────────────────────────────────────────────────────────────────────┐
│  ERROR HANDLING - PREVENTING MESSAGE LOSS                                    │
└──────────────────────────────────────────────────────────────────────────────┘

                              Normal Flow
                                   │
     ┌──────────────────┬──────────┴──────────┬──────────────────┐
     │                  │                     │                  │
     ▼                  ▼                     ▼                  ▼
 OAuth Error       Token Empty           API Error         API Timeout
     │                  │                     │                  │
     └──────────────────┴──────────┬──────────┴──────────────────┘
                                   │
                                   ▼
                    ┌─────────────────────────────┐
                    │   throw new Error(...)      │
                    │   (JavaScript exception)    │
                    └──────────────┬──────────────┘
                                   │
                                   ▼
                    ┌─────────────────────────────┐
                    │   onError Sequence          │
                    │   (logs + 5s delay)         │
                    └──────────────┬──────────────┘
                                   │
                                   ▼
                    ┌─────────────────────────────┐
                    │   Offset NOT committed      │
                    │   Message stays in Kafka    │
                    │   Will retry on next poll   │
                    └─────────────────────────────┘
```

### Key Mechanism

**Exception-based retry:** When an exception is thrown in WSO2 MI Kafka consumer:
- The `onError` sequence is triggered
- The Kafka offset is NOT committed
- The message remains available for retry on next poll

| Configuration | Value | Effect |
|--------------|-------|--------|
| `enable.auto.commit` | `false` | Manual offset control |
| `isolation.level` | `read_committed` | Ensures proper offset isolation |
| `session.timeout.ms` | `30000` | Session timeout before rebalance |
| `throw new Error()` | - | Prevents offset commit |

### Retry Behavior
- Failed messages remain in Kafka
- **5 second delay** in error sequence (prevents tight loop)
- Consumer retries on next poll cycle after delay
- No message loss during transient failures
- System resilient to temporary outages

```
Failure ──▶ throw Error ──▶ onError Sequence ──▶ Sleep 5s ──▶ Retry
```

### Filter Mediator Syntax

WSO2 MI filter mediators use two patterns:

```xml
<!-- Pattern 1: XPath boolean expression -->
<filter xpath="boolean-expression">
    <then>...</then>
</filter>

<!-- Pattern 2: String matching with regex -->
<filter source="xpath-returning-string" regex="pattern">
    <then>...</then>
</filter>
```

**Important:** When using boolean XPath functions like `boolean()`, `not()`, `fn:starts-with()`, use the `xpath` attribute, not `source/regex`.

## Project Structure

```
sn-helix-consumer/
├── src/main/wso2mi/
│   ├── artifacts/
│   │   ├── inbound-endpoints/
│   │   │   └── sn-helix-consumer.xml       # Kafka consumer config
│   │   ├── sequences/
│   │   │   ├── sn-helix-consumer-inboundSequence.xml      # Main router
│   │   │   ├── sn-helix-consumer-inboundErrorSequence.xml # Error handler
│   │   │   ├── HelixToSnSequence.xml       # Helix→SN processing
│   │   │   └── SnToHelixSequence.xml       # SN→Helix processing
│   │   └── endpoints/
│   │       ├── HelixLoginEndpoint.xml      # Helix JWT login
│   │       ├── HelixStagingEndpoint.xml    # Helix staging API
│   │       └── ServiceNowEventEndpoint.xml # ServiceNow incident API
│   └── resources/conf/
│       └── config.properties               # Environment variable declarations
├── deployment/
│   ├── docker/
│   │   ├── Dockerfile
│   │   └── resources/
│   │       └── kafka-secrets/          # SSL certificates
│   │           ├── ca.pem
│   │           └── client.pem
│   └── libs/
├── pom.xml
├── Makefile
└── README.md
```

## Build & Deploy

### Local Development

```bash
# One-time setup
make init

# Build and deploy
make dev

# Start server
make start

# View logs
make logs
```

### Docker

```bash
# Build image
make docker-build

# Run container
make docker-run
```

### Makefile Targets

| Target | Description |
|--------|-------------|
| `make init` | Download WSO2 MI 4.5.0 |
| `make dev` | Build and hot-deploy |
| `make start` | Start MI server |
| `make stop` | Stop MI server |
| `make logs` | Tail server logs |
| `make clean` | Clean build artifacts |
| `make docker-build` | Build Docker image |
| `make docker-run` | Run Docker container |

## Environment Variables

All variables are resolved via `config.properties` using `${configs.VAR_NAME}` syntax in WSO2 MI artifacts.

### Kafka

| Variable | Description | Used In |
|----------|-------------|---------|
| `KAFKA_TOPIC_NAME` | Kafka topic to consume from | `sn-helix-consumer.xml` (inbound endpoint) |
| `KAFKA_GROUP_ID` | Kafka consumer group ID | `sn-helix-consumer.xml` (inbound endpoint) |

### ServiceNow

| Variable | Description | Used In |
|----------|-------------|---------|
| `SN_BASE_URL` | ServiceNow API endpoint URL (e.g. `https://<instance>.service-now.com/api/now/table/incident`) | `ServiceNowEventEndpoint.xml` |
| `SN_TOKEN_URL` | ServiceNow OAuth token endpoint (e.g. `https://<instance>.service-now.com/oauth_token.do`) | `ServiceNowEventEndpoint.xml` |
| `SN_CLIENT_ID` | ServiceNow OAuth client ID | `ServiceNowEventEndpoint.xml` |
| `SN_CLIENT_SECRET` | ServiceNow OAuth client secret | `ServiceNowEventEndpoint.xml` |
| `SN_USERNAME` | ServiceNow OAuth username | `ServiceNowEventEndpoint.xml` |
| `SN_PASSWORD` | ServiceNow OAuth password | `ServiceNowEventEndpoint.xml` |

### BMC Helix

| Variable | Description | Used In |
|----------|-------------|---------|
| `HELIX_BASE_URL` | BMC Helix base URL (via Tailscale VPN) | `HelixLoginEndpoint.xml`, `HelixStagingEndpoint.xml` |
| `HELIX_USERNAME` | BMC Helix login username (for JWT auth) | `SnToHelixSequence.xml` |
| `HELIX_PASSWORD` | BMC Helix login password (for JWT auth) | `SnToHelixSequence.xml` |

### Example `.env`

```env
# Kafka
KAFKA_TOPIC_NAME=sn-helix-dev-topic-01
KAFKA_GROUP_ID=sn-helix-consumer-group

# ServiceNow
SN_BASE_URL=https://kuwaittowersdev.service-now.com/api/now/table/incident
SN_TOKEN_URL=https://kuwaittowersdev.service-now.com/oauth_token.do
SN_CLIENT_ID=<your-client-id>
SN_CLIENT_SECRET=<your-client-secret>
SN_USERNAME=wso_snow.Integration
SN_PASSWORD=<your-password>

# BMC Helix
HELIX_BASE_URL=<helix-base-url>
HELIX_USERNAME=<helix-username>
HELIX_PASSWORD=<helix-password>
```

## Log Messages

### Successful Processing

```
INFO - STATUS = Message received from Kafka, MESSAGE = {...}
INFO - DIRECTION = helix-to-sn
INFO - SEQUENCE = HelixToSnSequence, STATUS = Processing Helix to ServiceNow message
INFO - OAUTH_RESPONSE = {"access_token":"xxx",...}
INFO - STATUS = OAuth Token Retrieved Successfully, ACCESS_TOKEN = xxx
INFO - STATUS = ServiceNow API Response - SUCCESS, HTTP_STATUS = 201
INFO - STATUS = Helix to ServiceNow message processed successfully - COMMITTED
```

### Error (Retry)

```
INFO - STATUS = Message received from Kafka, MESSAGE = {...}
INFO - DIRECTION = helix-to-sn
INFO - OAUTH_RESPONSE = {"error":"server_error","error_description":"access_denied"}
INFO - STATUS = OAUTH FAILED - Will retry, ERROR = server_error
(Message will be reprocessed on next poll)
```

## Docker Configuration

### Dockerfile
```dockerfile
ARG BASE_IMAGE
FROM ${BASE_IMAGE}

# Deploy CAR file
COPY CompositeApps/*.car ${WSO2_SERVER_HOME}/repository/deployment/server/carbonapps/

# SSL Certificates for Kafka
USER root
RUN mkdir -p /opt/certs/kafka && chown wso2carbon:wso2 /opt/certs/kafka
COPY --chown=wso2carbon:wso2 resources/kafka-secrets/ca.pem /opt/certs/kafka/ca.pem
COPY --chown=wso2carbon:wso2 resources/kafka-secrets/client.pem /opt/certs/kafka/client.pem
USER wso2carbon
```

### Port Mappings (different from Producer)
- `8291:8290` - HTTP
- `8254:8253` - HTTPS
- `9165:9164` - Management API

## Message Format

### Expected Kafka Message

```json
{
  "messageTimestamp": "2026-02-02T10:30:45.123Z",
  "ticketId": "INC4986584",
  "eventType": "Update",
  "direction": "helix-to-sn",
  "payload": {
    "remedy_tt_id": "INC4986584",
    "tenant_site_id": "4057",
    "alarm_code": "65044",
    "packet_type": "Update"
  }
}
```

### Extracted Fields

| Field | XPath | Usage |
|-------|-------|-------|
| `direction` | `$.direction` | Routing decision |
| `ticketId` | `$.ticketId` | Logging |
| `eventType` | `$.eventType` | Logging |
| `messageTimestamp` | `$.messageTimestamp` | Logging |
| `payload` | `$.payload` | Sent to target API |

## ServiceNow Integration

### OAuth 2.0 Flow

```
Consumer ──POST──▶ /oauth_token.do ──▶ ServiceNow
                   (form-urlencoded)
                         │
                         ▼
              {"access_token": "xxx"}
                         │
                         ▼
Consumer ──POST──▶ /api/now/table/incident ──▶ ServiceNow
                   (Bearer token)
```

### OAuth Parameters

| Parameter | Value |
|-----------|-------|
| grant_type | `password` |
| client_id | `${SN_CLIENT_ID}` |
| client_secret | `${SN_CLIENT_SECRET}` |
| username | `${SN_USERNAME}` |
| password | `${SN_PASSWORD}` |

## Troubleshooting

### OAuth Errors
- Check environment variables (`SN_PASSWORD`, `SN_CLIENT_ID`, `SN_CLIENT_SECRET`)
- Verify ServiceNow instance is accessible
- Check `OAUTH_RESPONSE` log for error details

### Messages Not Processing
- Verify Kafka connectivity
- Check consumer group offset
- Review `enable.auto.commit=false` setting

### Messages Retrying Forever
- Check target API availability
- Review error logs for root cause
- Consider implementing dead letter queue

## Related Documentation

- [Project Overview (Root README)](../README.md)
- [Producer README](../sn-helix-producer/README.md)
- [ServiceNow OAuth Integration](../docs/service-now.md)
- [Kafka Connector Patch](../docs/KAFKA-PATCH.md)
- [VPN Setup Guide](../docs/VPN-SETUP.md)
- [Testing Guide](../testing/README.md)
- [cURL Request Reference](../testing/CURL_REQUESTS.md)
- [Certificate Conversion](../certs/CERTIFICATE_CONVERSION.md)
