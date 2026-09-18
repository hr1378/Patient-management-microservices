# Patient Management Microservices Platform

## Project Overview

A production-grade patient management backend built as a polyglot microservices system, designed for healthcare providers who need to register, query, and manage patient records at scale. The core problem it solves is decomposing a domain that naturally splits across bounded contexts — identity, patient records, billing, and analytics — into independently deployable services that communicate through appropriate protocols for each use case (REST, gRPC, and event streaming).

---

## Tech Stack

| Layer                 | Technology                                      | Why it was chosen                                                                                                               |
| --------------------- | ----------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| **Services**          | Java 21 + Spring Boot 3.4.x                     | Long-term support, virtual threads (Project Loom) readiness, mature ecosystem                                                   |
| **API Gateway**       | Spring Cloud Gateway (WebFlux/reactive)         | Non-blocking edge routing and filter chaining without a separate proxy process                                                  |
| **Auth**              | JJWT 0.12.6 + Spring Security                   | Stateless token auth; BCrypt hashing keeps the auth-service DB password-safe at rest                                            |
| **Sync IPC**          | gRPC (protobuf, Netty-shaded 1.69)              | Strongly-typed, binary-efficient contracts between patient-service and billing-service where a synchronous response is required |
| **Async IPC**         | Apache Kafka (Spring Kafka 3.3)                 | Durable, replay-capable event bus for the patient-created event; decouples analytics from the write path                        |
| **Serialisation**     | Protocol Buffers 4.29.1                         | Schema-enforced, compact binary format for Kafka payloads; ensures producer/consumer compatibility across services              |
| **Database**          | PostgreSQL 17.2 (RDS)                           | ACID compliance for patient and user records; H2 bundled for local development without Docker                                   |
| **Infrastructure**    | AWS CDK (Java, CDK lib 2.178.1)                 | Infra-as-code in the same language as the application; targets LocalStack locally and ECS Fargate in production                 |
| **Container runtime** | AWS ECS Fargate                                 | Serverless containers — no EC2 management; tasks are isolated per service                                                       |
| **Service discovery** | AWS Cloud Map (`patient-management.local`)      | Native integration with ECS; no additional discovery sidecar needed                                                             |
| **Load balancer**     | AWS ALB (ApplicationLoadBalancedFargateService) | Single public ingress point; terminates TLS and routes to the gateway only                                                      |
| **Streaming (prod)**  | AWS MSK (Kafka 2.8.0)                           | Managed Kafka removes broker ops overhead in production                                                                         |
| **API docs**          | SpringDoc OpenAPI 2.x                           | Auto-generated `/v3/api-docs` for both services; exposed through the gateway via rewrite routes                                 |
| **Integration tests** | REST Assured 5.3 + JUnit 5                      | Black-box HTTP tests run against the live gateway, validating end-to-end auth and patient flows                                 |
| **Build**             | Maven 3.9, multi-stage Dockerfiles              | `protobuf-maven-plugin` compiles `.proto` files at build time; runtime images use `openjdk:21-jdk`                              |

---

## Architecture Overview

```mermaid
flowchart TD
    Client(["Client / Browser"])
    ALB["AWS ALB\n(public ingress)"]
    GW["API Gateway\n:4004\nSpring Cloud Gateway"]
    Auth["Auth Service\n:4005 HTTP"]
    Patient["Patient Service\n:4000 HTTP"]
    Billing["Billing Service\n:4001 HTTP / :9001 gRPC"]
    Analytics["Analytics Service\n(Kafka consumer)"]
    AuthDB[("auth-service-db\nPostgreSQL 17.2")]
    PatientDB[("patient-service-db\nPostgreSQL 17.2")]
    Kafka[["Apache Kafka\nMSK / topic: patient"]]

    Client -->|HTTPS| ALB
    ALB -->|HTTP| GW

    GW -->|"POST /auth/login\nGET /auth/validate\n(StripPrefix)"| Auth
    GW -->|"HTTP GET /validate\n(JWT check, per-request)"| Auth
    GW -->|"/api/patients/**\n(StripPrefix + JwtValidation filter)"| Patient

    Auth --- AuthDB
    Patient --- PatientDB
    Patient -->|"gRPC CreateBillingAccount\n(blocking stub, plaintext)"| Billing
    Patient -->|"produce PatientEvent\n(protobuf bytes)"| Kafka
    Kafka -->|"consume PatientEvent\n(groupId: analytics-service)"| Analytics

    subgraph "ECS Fargate Cluster (patient-management.local)"
        GW
        Auth
        Patient
        Billing
        Analytics
    end

    subgraph "AWS RDS"
        AuthDB
        PatientDB
    end
```

---

## Data Model

```mermaid
erDiagram
    USERS {
        UUID   id              PK
        string email           "UNIQUE NOT NULL"
        string password        "BCrypt hash, NOT NULL"
        string role            "NOT NULL — embedded in JWT"
    }

    PATIENT {
        UUID      id              PK
        string    name            "NOT NULL, max 100"
        string    email           "UNIQUE NOT NULL"
        string    address         "NOT NULL"
        date      dateOfBirth     "NOT NULL"
        date      registeredDate  "NOT NULL (create only)"
    }

    BILLING_ACCOUNT {
        string    accountId       "returned by gRPC (stub: '12345')"
        string    patientId       "FK reference (not persisted yet)"
        string    status          "stub returns 'ACTIVE'"
    }

    PATIENT_EVENT {
        string    patientId       "UUID as string"
        string    name
        string    email
        string    eventType       "always 'PATIENT_CREATED'"
    }

    USERS ||--o{ USERS : "standalone (no FK)"
    PATIENT ||--|| BILLING_ACCOUNT : "created synchronously via gRPC on patient creation"
    PATIENT ||--o{ PATIENT_EVENT : "one event emitted per patient creation (Kafka)"
```

> **Note:** `BILLING_ACCOUNT` and `PATIENT_EVENT` are not JPA-persisted tables — they represent the protobuf message contracts for gRPC and Kafka respectively.

---

## Key Workflows

### 1 — Authentication: Login → JWT → Protected Request

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GW as API Gateway :4004
    participant AS as Auth Service :4005
    participant PS as Patient Service :4000

    C->>GW: POST /auth/login {email, password}
    GW->>GW: Route match: Path=/auth/** → StripPrefix=1
    GW->>AS: POST /login {email, password}
    AS->>AS: UserRepository.findByEmail(email)
    AS->>AS: BCrypt.matches(rawPwd, storedHash)
    AS-->>GW: 200 OK {token: "eyJ..."}
    GW-->>C: 200 OK {token: "eyJ..."}

    Note over C,GW: Client stores JWT, attaches as Bearer token

    C->>GW: GET /api/patients Authorization: Bearer <token>
    GW->>GW: JwtValidationGatewayFilterFactory intercepts
    GW->>AS: GET /validate Authorization: Bearer <token>
    AS->>AS: JwtUtil.validateToken() — JJWT parser, verify HMAC-SHA sig
    alt Token valid
        AS-->>GW: 200 OK
        GW->>PS: GET /patients (forwarded)
        PS-->>GW: 200 OK [patients...]
        GW-->>C: 200 OK [patients...]
    else Token invalid / missing
        AS-->>GW: 401 Unauthorized
        GW-->>C: 401 Unauthorized
    end
```

### 2 — Patient Creation: REST → PostgreSQL → gRPC → Kafka

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GW as API Gateway :4004
    participant PS as Patient Service :4000
    participant PG as PostgreSQL (patient-service-db)
    participant BS as Billing Service :9001 gRPC
    participant KF as Kafka (topic: patient)
    participant ANS as Analytics Service

    C->>GW: POST /api/patients {name, email, address, dob, registeredDate}
    GW->>GW: JwtValidation filter → validates token against auth-service
    GW->>PS: POST /patients (StripPrefix=1)
    PS->>PS: @Validated — Jakarta Bean Validation (Default + CreatePatientValidationGroup)
    PS->>PG: existsByEmail(email) — duplicate check
    alt Email already exists
        PG-->>PS: true
        PS-->>GW: 400 Bad Request "Email already exists"
        GW-->>C: 400 Bad Request
    else Email is new
        PG-->>PS: false
        PS->>PG: save(Patient entity)
        PG-->>PS: Patient {id: UUID, ...}
        PS->>BS: gRPC CreateBillingAccount(patientId, name, email) — blocking stub
        BS-->>PS: BillingResponse {accountId: "12345", status: "ACTIVE"}
        PS->>KF: send("patient", PatientEvent.toByteArray()) — fire-and-forget
        Note over PS,KF: Kafka errors are caught+logged; do NOT fail the HTTP response
        KF-->>ANS: byte[] PatientEvent (async, groupId: analytics-service)
        ANS->>ANS: PatientEvent.parseFrom(bytes) — log patientId, name, email
        PS-->>GW: 201 Created {id, name, email, address, dateOfBirth}
        GW-->>C: 201 Created
    end
```

---

## Module Structure

```mermaid
classDiagram
    class PatientController {
        +getPatients() List~PatientResponseDTO~
        +createPatient(PatientRequestDTO) PatientResponseDTO
        +updatePatient(UUID, PatientRequestDTO) PatientResponseDTO
        +deletePatient(UUID) void
    }

    class PatientService {
        -PatientRepository repo
        -BillingServiceGrpcClient grpcClient
        -KafkaProducer kafkaProducer
        +getPatients() List~PatientResponseDTO~
        +createPatient(PatientRequestDTO) PatientResponseDTO
        +updatePatient(UUID, PatientRequestDTO) PatientResponseDTO
        +deletePatient(UUID) void
    }

    class PatientRepository {
        +existsByEmail(String) boolean
        +existsByEmailAndIdNot(String, UUID) boolean
    }

    class BillingServiceGrpcClient {
        -BillingServiceBlockingStub blockingStub
        +createBillingAccount(String, String, String) BillingResponse
    }

    class KafkaProducer {
        -KafkaTemplate~String,byte[]~ template
        +sendEvent(Patient) void
    }

    class AuthController {
        +login(LoginRequestDTO) LoginResponseDTO
        +validate(String token) void
    }

    class AuthService {
        -UserService userService
        -JwtUtil jwtUtil
        +authenticate(String, String) LoginResponseDTO
    }

    class JwtUtil {
        -Key secretKey
        +generateToken(String, String) String
        +validateToken(String) void
    }

    class JwtValidationGatewayFilterFactory {
        -WebClient webClient
        +apply(Object) GatewayFilter
    }

    class BillingGrpcService {
        +createBillingAccount(BillingRequest, StreamObserver) void
    }

    class KafkaConsumer {
        +consumeEvent(byte[]) void
    }

    PatientController --> PatientService
    PatientService --> PatientRepository
    PatientService --> BillingServiceGrpcClient
    PatientService --> KafkaProducer
    AuthController --> AuthService
    AuthService --> JwtUtil
    JwtValidationGatewayFilterFactory ..> AuthController : "HTTP GET /validate\n(WebClient)"
    BillingServiceGrpcClient ..> BillingGrpcService : "gRPC (protobuf)"
    KafkaProducer ..> KafkaConsumer : "Kafka topic: patient\n(protobuf bytes)"
```

---

## State / Lifecycle Logic

The patient record itself does not carry an explicit status field, but the **patient creation workflow** has clearly defined stages with fail-stop semantics at each step:

```mermaid
stateDiagram-v2
    [*] --> ValidatingInput : POST /patients received

    ValidatingInput --> DuplicateEmailError : email already in DB
    ValidatingInput --> PersistingToPostgres : validation passed

    DuplicateEmailError --> [*] : 400 Bad Request returned

    PersistingToPostgres --> CreatingBillingAccount : patient saved (UUID assigned)

    CreatingBillingAccount --> BillingFailure : gRPC call throws (billing-service down)
    CreatingBillingAccount --> PublishingKafkaEvent : BillingResponse received

    BillingFailure --> [*] : 500 / gRPC exception propagated to client

    PublishingKafkaEvent --> KafkaFailure : Kafka unavailable
    PublishingKafkaEvent --> Completed : PatientEvent sent

    KafkaFailure --> Completed : error logged, HTTP response NOT affected
    note right of KafkaFailure : Fire-and-forget: Kafka failure\nis silently swallowed.\nPatient IS created; event is lost.

    Completed --> [*] : 201 Created returned
```

> The asymmetry between gRPC and Kafka failure handling is a deliberate design point: gRPC is synchronous and blocks the response (billing must succeed), while Kafka is treated as best-effort and never rolls back the patient record.

---

## Key Tradeoff Decision

**Synchronous gRPC (blocking) vs. asynchronous Kafka for downstream service calls**

The patient-service triggers two downstream actions on creation: provisioning a billing account and emitting an analytics event. These use fundamentally different communication patterns for a concrete reason:

```mermaid
quadrantChart
    title Downstream call strategy: gRPC (sync) vs Kafka (async)
    x-axis Low coupling --> High coupling
    y-axis Low latency impact --> High latency impact
    quadrant-1 Avoid (slow + tightly coupled)
    quadrant-2 Use when response required
    quadrant-3 Ideal for fire-and-forget
    quadrant-4 Risky (fast but brittle)

    gRPC to Billing: [0.7, 0.65]
    Kafka to Analytics: [0.2, 0.2]
    REST to Billing (rejected): [0.75, 0.55]
    Shared DB (rejected): [0.9, 0.1]
```

|                       | gRPC → Billing                                                                                                  | Kafka → Analytics                                                           |
| --------------------- | --------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| **Pattern**           | Synchronous blocking stub                                                                                       | Async fire-and-forget                                                       |
| **Why**               | A billing account ID is a required part of a valid patient record; the caller needs confirmation it was created | Analytics is an observer — it doesn't affect the patient creation outcome   |
| **Failure mode**      | gRPC error propagates as a 500, patient creation fails atomically                                               | Kafka errors are caught and logged; patient is still created                |
| **Latency**           | Adds billing round-trip to the POST response time                                                               | Zero added latency on the hot path                                          |
| **Tradeoff accepted** | Tight availability coupling to billing-service                                                                  | Risk of lost events if Kafka is unavailable (no retry or dead-letter queue) |

---

## Notable Engineering Decisions

- **JWT validation is centralised in auth-service, not replicated at the gateway.** The gateway makes a live HTTP call to `GET /auth/validate` for every protected request rather than re-implementing JWT parsing. This avoids duplicating secret key management across services and ensures token revocation logic lives in one place — at the cost of an extra HTTP round-trip per request and a hard runtime dependency on auth-service availability.

- **Protobuf for Kafka payloads, not JSON.** `PatientEvent` is serialized as `byte[]` using protobuf rather than a JSON string. This enforces a versioned, schema-validated contract between the patient-service producer and analytics-service consumer. A schema mismatch fails fast at deserialization with `InvalidProtocolBufferException` rather than silently producing null fields.

- **Jakarta Validation groups for create vs. update.** `CreatePatientValidationGroup` is a marker interface that gates the `@NotBlank` constraint on `registeredDate` — required on `POST` but not `PUT`. This avoids separate DTO classes for create and update while still enforcing correct field requirements per operation.

- **AWS CDK in Java (not YAML/HCL).** Infrastructure is defined in the same language and toolchain as the application. The `LocalStack.java` CDK stack provisions VPC, RDS, MSK, Fargate services, and the ALB in ~250 lines, with compile-time type safety on all resource configurations.

- **No service discovery sidecar.** Services communicate via DNS names (`http://patient-service:4000`) resolvable by AWS Cloud Map within the ECS cluster (`patient-management.local`). This avoids the operational overhead of Eureka/Consul while relying on a managed DNS solution that scales with ECS.

- **Multi-stage Dockerfiles to keep images lean.** All Dockerfiles use a `maven:3.9.9-eclipse-temurin-21` build stage (with a `dependency:go-offline` cache layer) and a separate `openjdk:21-jdk` runtime stage. This means Maven, source code, and intermediate build artefacts never reach the production image.

- **Billing service is intentionally a stub.** `BillingGrpcService.createBillingAccount()` returns a hardcoded `accountId="12345"` and `status="ACTIVE"`. The gRPC contract is fully defined and wired end-to-end, making it straightforward to replace the stub with real logic (database persistence, payment processor calls) without changing any upstream service.

---

## Setup & Run Instructions

### Prerequisites

- Java 21+, Maven 3.9+
- Docker + Docker Desktop
- AWS CDK CLI: `npm install -g aws-cdk`
- LocalStack CLI: `pip install localstack`

### Local Development (H2 in-memory, no Docker)

Each service with a database (`auth-service`, `patient-service`) ships with H2 configuration. Uncomment the H2 datasource block in `application.properties` and comment out the PostgreSQL block, then run:

```bash
cd auth-service && ./mvnw spring-boot:run
cd patient-service && ./mvnw spring-boot:run
cd billing-service && ./mvnw spring-boot:run
cd analytics-service && ./mvnw spring-boot:run
cd api-gateway && ./mvnw spring-boot:run
```

### Full Stack (Docker / LocalStack)

```bash
# Start LocalStack
localstack start

# Deploy infrastructure (provisions RDS, MSK, ECS, ALB)
cd infrastructure
./mvnw compile
cdk deploy --app "mvn -e -q compile exec:java"
```

### Integration Tests

Tests target `http://localhost:4004` (the gateway). Run after the full stack is up:

```bash
cd integration-tests && ./mvnw test
```

### Service Ports (local)

| Service                | Port |
| ---------------------- | ---- |
| patient-service        | 4000 |
| billing-service (HTTP) | 4001 |
| billing-service (gRPC) | 9001 |
| analytics-service      | 4002 |
| api-gateway            | 4004 |
| auth-service           | 4005 |

### API Requests

Sample `.http` files are in `api-requests/`:

- `api-requests/auth-service/login.http` — obtain a JWT
- `api-requests/auth-service/validate.http` — validate a token
- `api-requests/patient-service/*.http` — full patient CRUD

---

## Testing & CI/CD

**Integration tests** (`integration-tests/` module) are the primary test layer. They use REST Assured to exercise the full request path through the gateway:

- `AuthIntegrationTest` — verifies login returns a non-null token and that invalid credentials return 401
- `PatientIntegrationTest` — logs in, extracts the token, and asserts that `GET /api/patients` with a valid `Bearer` token returns 200

There is no unit test layer or CI/CD pipeline configured in this repository. The integration test module is designed to be run against a live stack (LocalStack or a staging environment) as a post-deploy smoke test.

> **OpenAPI docs** are available at runtime via the gateway:
>
> - `GET http://localhost:4004/api-docs/patients` → patient-service OpenAPI spec
> - `GET http://localhost:4004/api-docs/auth` → auth-service OpenAPI spec
