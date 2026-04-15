# Guia de Implementação de API Server com Quarkus e DDE
### Domain-Driven Events · Arquitetura BCE/OOSE · Java 21+ · Quarkus 3.x

---

> **Objetivo:** Este guia apresenta como implementar uma API REST robusta com Quarkus alinhando  
> a estrutura padrão do framework (Resources, Services, DTOs, Persistence) ao modelo  
> Domain-Driven Events (DDE) e à arquitetura BCE de Ivar Jacobson.  
> Todos os exemplos usam **Java 21** com records, sealed interfaces, e pattern matching.

---

## Índice

1. [Fundamentos: O que é DDE e por que usar com Quarkus](#cap1)
   - 1.1 Domain Events — definição e papel
   - 1.2 DDE vs CQRS vs Event Sourcing — fronteiras e sobreposições
   - 1.3 Por que Quarkus é uma plataforma ideal para DDE
   - 1.4 O eixo BCE ↔ DDE — mapeamento conceitual

2. [Mapeamento BCE ↔ Estrutura Quarkus](#cap2)
   - 2.1 Boundary → Resource + DTO
   - 2.2 Control → Service + CommandHandler
   - 2.3 Entity → Aggregate Root + Repository Port
   - 2.4 Tabela de correspondência completa

3. [Estrutura de Projeto e Diretórios](#cap3)
   - 3.1 Layout feature-first no Maven/Gradle
   - 3.2 Regras de dependência entre camadas
   - 3.3 Configuração do `application.properties`

4. [Modelando Domain Events em Java 21](#cap4)
   - 4.1 Event como sealed record
   - 4.2 Event envelope — metadados obrigatórios
   - 4.3 Versionamento de eventos
   - 4.4 EventBus interno do Quarkus (in-process)

5. [Boundary — Resource e DTOs](#cap5)
   - 5.1 Anatomy do `@Path` Resource
   - 5.2 Request DTO com Bean Validation
   - 5.3 Response DTO e projeções
   - 5.4 Mapper com MapStruct
   - 5.5 Tratamento de erros e `ExceptionMapper`

6. [Control — CommandHandler e Orquestração](#cap6)
   - 6.1 O padrão Command em Java 21
   - 6.2 CommandHandler — regras de implementação
   - 6.3 Publicação de eventos após mutação
   - 6.4 Transação e consistência

7. [Entity — Aggregate Root e Domínio Puro](#cap7)
   - 7.1 Aggregate Root com eventos internos
   - 7.2 Value Objects como records
   - 7.3 Invariantes e validação de domínio
   - 7.4 Repository como porta (interface pura)

8. [Infra — Persistência com Panache e Migrations](#cap8)
   - 8.1 PanacheRepository vs PanacheEntity
   - 8.2 Implementação do Repository Port
   - 8.3 Projeções e queries nomeadas
   - 8.4 Flyway — estratégia de migrations

9. [Kafka — Publicação e Consumo de Domain Events](#cap9)
   - 9.1 SmallRye Reactive Messaging setup
   - 9.2 EventPublisher — serialização com Avro
   - 9.3 Consumidor de eventos — idempotência
   - 9.4 Dead Letter Queue e retry policy

10. [Pipeline Cross-Cutting — Auth, Metrics e Observabilidade](#cap10)
    - 10.1 JWT + RBAC com `@RolesAllowed`
    - 10.2 CDI Interceptors para auditoria de eventos
    - 10.3 OpenTelemetry — tracing de comandos
    - 10.4 Micrometer — métricas por feature

11. [Testes — Estratégia por Camada](#cap11)
    - 11.1 Testes de Aggregate (unitário puro)
    - 11.2 Testes de CommandHandler com mock de repositório
    - 11.3 `@QuarkusTest` — testes de integração do Resource
    - 11.4 Testes de consumer Kafka com `@QuarkusIntegrationTest`

12. [Receitas Rápidas — Padrões Recorrentes](#cap12)
    - 12.1 Criar nova feature do zero (checklist)
    - 12.2 Evento que dispara efeito em outra feature
    - 12.3 Saga simples com compensação
    - 12.4 Projeção read-only via evento

---

---

## Capítulo 1 — Fundamentos: O que é DDE e por que usar com Quarkus {#cap1}

### 1.1 Domain Events — definição e papel

Um **Domain Event** é um fato imutável que ocorreu no domínio de negócio. Ele não é um  
comando (não pede para algo acontecer) nem um estado (não descreve como algo está agora).  
Ele enuncia o que **aconteceu**, no passado, de forma definitiva.

```
WorkspaceCreated     ← evento de domínio ✔
CreateWorkspace      ← comando            (não é evento)
WorkspaceState       ← estado/entidade    (não é evento)
```

**Três propriedades fundamentais:**

| Propriedade | Descrição |
|---|---|
| **Imutabilidade** | Uma vez criado, o evento nunca muda. Use `record` em Java 21. |
| **Fato do passado** | Nome sempre no passado: `UserRegistered`, `OrderPlaced`. |
| **Portador de intenção** | Contém apenas o que mudou — sem estado completo da entidade. |

Domain Events no contexto DDE têm duas finalidades distintas:

1. **Intra-processo** — notificar outras partes do mesmo serviço sobre uma mutação  
   (ex: `notification/` reagir ao `WorkspaceCreated` disparado por `workspace/`).
2. **Inter-processo** — publicar no Kafka para que outros microserviços reajam de forma assíncrona.

---

### 1.2 DDE vs CQRS vs Event Sourcing — fronteiras e sobreposições

É comum confundir esses três padrões. A tabela abaixo delimita cada um:

| Padrão | O que define | Precisa do outro? |
|---|---|---|
| **Domain Events (DDE)** | Modelar mudanças de estado como eventos nomeados do domínio | Não |
| **CQRS** | Separar o modelo de escrita (Command) do modelo de leitura (Query) | Não |
| **Event Sourcing** | Persistir o estado como sequência de eventos (sem tabela de estado) | Não |

Neste guia usamos **DDE puro**: eventos são publicados após a mutação, mas o estado  
persiste em banco relacional convencional (Postgres). Event Sourcing não é adotado —  
a complexidade operacional raramente se justifica em SaaS de gestão.

O diagrama de sobreposição:

```
┌─────────────────────────────────────────────────┐
│  Event Sourcing                                  │
│  ┌────────────────────────────────────────────┐ │
│  │  CQRS                                      │ │
│  │  ┌──────────────────────────────────────┐  │ │
│  │  │  Domain Events  ← usamos apenas isto │  │ │
│  │  └──────────────────────────────────────┘  │ │
│  └────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────┘
```

---

### 1.3 Por que Quarkus é uma plataforma ideal para DDE

Quarkus oferece primitivas que se alinham naturalmente ao DDE:

| Necessidade DDE | Primitiva Quarkus |
|---|---|
| Publicação in-process de eventos | `@Observes` (CDI) / `EventBus` (Vert.x) |
| Publicação assíncrona (Kafka) | SmallRye Reactive Messaging (`@Outgoing`) |
| Consumo de eventos externos | SmallRye Reactive Messaging (`@Incoming`) |
| Transação envolvendo evento | `@Transactional` + `TransactionalEventBus` |
| Interceptação cross-cutting | CDI `@Interceptor` |
| Observabilidade de eventos | Micrometer + OpenTelemetry |

A capacidade de rodar no modo **nativo (GraalVM)** também beneficia DDE em alta escala:  
consumers Kafka com latência sub-milissegundo no startup.

---

### 1.4 O eixo BCE ↔ DDE — mapeamento conceitual

A arquitetura OOSE/BCE de Jacobson e o DDE se complementam naturalmente:

```
  Mundo Externo
       │
       ▼
  ┌─────────────┐     DTO Request
  │  BOUNDARY   │ ◄───────────────── HTTP / gRPC / Message
  │  (Resource) │
  └──────┬──────┘
         │ Command
         ▼
  ┌─────────────┐     publica
  │   CONTROL   │ ──────────────────► Domain Event
  │  (Handler)  │                          │
  └──────┬──────┘                          │ (EventBus / Kafka)
         │ usa                             ▼
         ▼                         ┌──────────────┐
  ┌─────────────┐                  │  Outro       │
  │   ENTITY    │                  │  CommandHdl  │
  │  (Aggregate)│                  └──────────────┘
  └──────┬──────┘
         │ persiste via port
         ▼
  ┌─────────────┐
  │   INFRA     │
  │ (Repository │
  │    Impl)    │
  └─────────────┘
```

**Regra de ouro:** O `Entity` (Aggregate) nunca publica eventos diretamente para o Kafka.  
Ele **registra** eventos internamente. Quem **publica** é o `Control` (CommandHandler),  
após confirmar a persistência.

---

---

## Capítulo 2 — Mapeamento BCE ↔ Estrutura Quarkus {#cap2}

### 2.1 Boundary → Resource + DTO

O papel da **Boundary** no BCE é isolar o domínio do mundo externo. No Quarkus,  
isso se traduz em dois artefatos:

- **`*Resource.java`** — classe JAX-RS anotada com `@Path`. Recebe a requisição HTTP,  
  delega para o Control, e serializa a resposta. Não contém lógica de negócio.
- **`*Dto.java`** — records Java 21 que trafegam na borda. Nunca expostos ao domínio.

```java
// Boundary: WorkspaceResource.java
@Path("/workspaces")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
@Authenticated
public class WorkspaceResource {

    private final WorkspaceCommandHandler handler;
    private final WorkspaceQueryService    queries;

    public WorkspaceResource(WorkspaceCommandHandler handler,
                             WorkspaceQueryService queries) {
        this.handler = handler;
        this.queries = queries;
    }

    @POST
    @RolesAllowed("workspace:create")
    public Response create(@Valid CreateWorkspaceRequest req,
                           @Context SecurityContext sec) {
        var command = WorkspaceMapper.toCommand(req, sec.getUserPrincipal().getName());
        var result  = handler.handle(command);
        return Response.created(URI.create("/workspaces/" + result.id()))
                       .entity(result)
                       .build();
    }

    @GET
    @Path("/{id}")
    @RolesAllowed({"workspace:read", "workspace:admin"})
    public WorkspaceResponse findById(@PathParam("id") UUID id) {
        return queries.findById(id)
                      .orElseThrow(() -> new NotFoundException("Workspace não encontrado: " + id));
    }
}
```

**Responsabilidades do Resource (Boundary):**
- Deserializar e validar o DTO de entrada (`@Valid`)
- Extrair contexto de segurança (`SecurityContext`, `JsonWebToken`)
- Converter DTO → Command (via Mapper)
- Chamar o CommandHandler ou QueryService
- Serializar a resposta e definir o HTTP status

**O que o Resource NUNCA faz:**
- Acessar repositório diretamente
- Conter `if` de regra de negócio
- Conhecer o Aggregate Root

---

### 2.2 Control → Service + CommandHandler

O **Control** no BCE orquestra o fluxo sem ter lógica de negócio própria.  
No DDE, essa camada é onde os **Commands** são recebidos e os **Domain Events** são publicados.

No Quarkus, o Control se divide em dois papéis:

| Artefato | Responsabilidade |
|---|---|
| `*CommandHandler.java` | Recebe um Command, chama o Aggregate, persiste, publica evento |
| `*QueryService.java` | Queries de leitura — sem efeito colateral, sem evento |

Essa separação antecipa CQRS caso necessário, mas não o obriga.

```java
// Control: WorkspaceCommandHandler.java
@ApplicationScoped
public class WorkspaceCommandHandler {

    private final WorkspaceRepository   repository;
    private final WorkspaceEventPublisher publisher;

    public WorkspaceCommandHandler(WorkspaceRepository repository,
                                   WorkspaceEventPublisher publisher) {
        this.repository = repository;
        this.publisher  = publisher;
    }

    @Transactional
    public WorkspaceResponse handle(CreateWorkspaceCommand command) {
        // 1. Criar aggregate (regra de negócio fica no Aggregate)
        var workspace = Workspace.create(
            WorkspaceId.of(UUID.randomUUID()),
            command.name(),
            command.ownerId()
        );

        // 2. Persistir via port
        repository.save(workspace);

        // 3. Coletar e publicar Domain Events registrados pelo Aggregate
        workspace.pullEvents()
                 .forEach(publisher::publish);

        // 4. Retornar DTO de resposta
        return WorkspaceMapper.toResponse(workspace);
    }

    @Transactional
    public WorkspaceResponse handle(InviteMemberCommand command) {
        var workspace = repository.findById(command.workspaceId())
            .orElseThrow(() -> new WorkspaceNotFoundException(command.workspaceId()));

        workspace.inviteMember(command.memberId(), command.role());

        repository.save(workspace);
        workspace.pullEvents().forEach(publisher::publish);

        return WorkspaceMapper.toResponse(workspace);
    }
}
```

---

### 2.3 Entity → Aggregate Root + Repository Port

O **Entity** no BCE representa o núcleo do domínio. Aqui a regra de negócio vive.  
No DDE, o Aggregate Root **registra** eventos internamente (não publica diretamente).

```java
// Entity: Workspace.java (Aggregate Root — sem anotações de framework)
public final class Workspace {

    private final WorkspaceId          id;
    private       String               name;
    private final UserId               ownerId;
    private final List<WorkspaceMember> members;
    private       WorkspaceStatus      status;
    private final List<DomainEvent>    domainEvents = new ArrayList<>();

    private Workspace(WorkspaceId id, String name, UserId ownerId) {
        this.id      = id;
        this.name    = name;
        this.ownerId = ownerId;
        this.members = new ArrayList<>();
        this.status  = WorkspaceStatus.ACTIVE;
    }

    // Factory method — único ponto de criação
    public static Workspace create(WorkspaceId id, String name, UserId ownerId) {
        Objects.requireNonNull(name, "name não pode ser nulo");
        if (name.isBlank()) throw new DomainException("Nome do workspace não pode ser vazio");

        var ws = new Workspace(id, name, ownerId);
        ws.registerEvent(new WorkspaceCreated(id, name, ownerId, Instant.now()));
        return ws;
    }

    public void inviteMember(UserId memberId, MemberRole role) {
        if (status != WorkspaceStatus.ACTIVE)
            throw new DomainException("Workspace inativo não aceita novos membros");
        if (members.stream().anyMatch(m -> m.userId().equals(memberId)))
            throw new DomainException("Usuário já é membro deste workspace");

        members.add(new WorkspaceMember(memberId, role));
        registerEvent(new MemberInvited(id, memberId, role, Instant.now()));
    }

    // Chamado pelo CommandHandler após persistência
    public List<DomainEvent> pullEvents() {
        var events = List.copyOf(domainEvents);
        domainEvents.clear();
        return events;
    }

    private void registerEvent(DomainEvent event) {
        domainEvents.add(event);
    }

    // Getters imutáveis
    public WorkspaceId id()               { return id; }
    public String name()                  { return name; }
    public UserId ownerId()               { return ownerId; }
    public WorkspaceStatus status()       { return status; }
    public List<WorkspaceMember> members(){ return Collections.unmodifiableList(members); }
}
```

**Repository como porta (interface pura — sem Quarkus):**

```java
// Entity: WorkspaceRepository.java (port — zero dependência de infra)
public interface WorkspaceRepository {
    void save(Workspace workspace);
    Optional<Workspace> findById(WorkspaceId id);
    Optional<Workspace> findByName(String name);
    List<Workspace> findByOwner(UserId ownerId);
    void delete(WorkspaceId id);
}
```

---

### 2.4 Tabela de correspondência completa

| Conceito BCE/DDE | Artefato Quarkus | Anotação principal | Pacote na feature |
|---|---|---|---|
| Boundary (entrada HTTP) | `*Resource.java` | `@Path`, `@Produces` | `boundary/` |
| Request DTO | `*Request.java` (record) | `@Valid`, `@NotBlank` | `boundary/` |
| Response DTO | `*Response.java` (record) | — | `boundary/` |
| DTO ↔ Domain Mapper | `*Mapper.java` | `@Mapper` (MapStruct) | `boundary/` |
| Control (orquestração) | `*CommandHandler.java` | `@ApplicationScoped` | `control/` |
| Control (leitura) | `*QueryService.java` | `@ApplicationScoped` | `control/` |
| Command | `*Command.java` (record) | — | `control/` |
| Aggregate Root | `*.java` (POJO puro) | — | `entity/` |
| Value Object | `*.java` (record) | — | `entity/` |
| Repository Port | `*Repository.java` (interface) | — | `entity/` |
| Domain Event | `*Event.java` (sealed record) | — | `events/` |
| Event Publisher | `*EventPublisher.java` | `@ApplicationScoped` | `events/` |
| Repository Impl | `*RepositoryImpl.java` | `@ApplicationScoped` | `infra/` |
| JPA Entity | `*Entity.java` | `@Entity`, `@Table` | `infra/` |
| Kafka Consumer | `*KafkaConsumer.java` | `@Incoming` | `infra/` |
| Exception Mapper | `*ExceptionMapper.java` | `@Provider` | `boundary/` |

---

## Capítulo 3 — Estrutura de Projeto e Diretórios {#cap3}

### 3.1 Layout feature-first no Maven/Gradle

A navegação começa pelo **domínio de negócio**, não pela camada técnica.  
Dentro de cada feature, a hierarquia BCE é explícita no caminho do arquivo.

```
server/src/main/java/com/myapp/
│
├── pipeline/                           # Cross-cutting — compartilhado por todas features
│   ├── auth/
│   │   ├── AuthenticationFilter.java
│   │   └── JwtPrincipal.java
│   ├── security/
│   │   └── SecurityHeadersFilter.java
│   ├── metrics/
│   │   └── RequestMetricsInterceptor.java
│   └── observability/
│       └── TracingInterceptor.java
│
├── features/
│   ├── workspace/
│   │   ├── boundary/
│   │   │   ├── WorkspaceResource.java
│   │   │   ├── dto/
│   │   │   │   ├── CreateWorkspaceRequest.java
│   │   │   │   ├── InviteMemberRequest.java
│   │   │   │   └── WorkspaceResponse.java
│   │   │   ├── mapper/
│   │   │   │   └── WorkspaceMapper.java
│   │   │   └── exception/
│   │   │       └── WorkspaceExceptionMapper.java
│   │   │
│   │   ├── control/
│   │   │   ├── WorkspaceCommandHandler.java
│   │   │   ├── WorkspaceQueryService.java
│   │   │   └── command/
│   │   │       ├── CreateWorkspaceCommand.java
│   │   │       └── InviteMemberCommand.java
│   │   │
│   │   ├── entity/
│   │   │   ├── Workspace.java
│   │   │   ├── WorkspaceMember.java
│   │   │   ├── WorkspaceId.java
│   │   │   ├── WorkspaceStatus.java
│   │   │   ├── MemberRole.java
│   │   │   └── WorkspaceRepository.java
│   │   │
│   │   ├── events/
│   │   │   ├── WorkspaceDomainEvent.java
│   │   │   ├── WorkspaceCreated.java
│   │   │   ├── MemberInvited.java
│   │   │   └── WorkspaceEventPublisher.java
│   │   │
│   │   └── infra/
│   │       ├── WorkspaceRepositoryImpl.java
│   │       ├── WorkspaceJpaEntity.java
│   │       └── WorkspaceKafkaConsumer.java
│   │
│   ├── billing/   ...
│   ├── user/      ...
│   └── notification/ ...
│
└── shared/
    ├── domain/
    │   ├── DomainEvent.java             # Interface base para todos eventos
    │   ├── AggregateRoot.java           # Classe base opcional
    │   └── DomainException.java
    └── infra/
        ├── UlidGenerator.java
        └── InstantConverter.java
```

---

### 3.2 Regras de dependência entre camadas

As dependências seguem uma única direção — **para dentro**. Camadas externas  
conhecem as internas; o inverso nunca acontece.

```
boundary  →  control  →  entity  ←  infra
                ↓                      ↑
             events  ─────────────────►│
                                  (implementa port)
```

**Regras hard:**

```
✔ boundary   pode importar   control, events
✔ control    pode importar   entity, events
✔ infra      pode importar   entity (implementa o port)
✔ infra      pode importar   events (consumer Kafka)

✘ entity     NUNCA importa   boundary, control, infra, events
✘ entity     NUNCA importa   qualquer anotação Quarkus/JPA
✘ control    NUNCA importa   boundary
✘ boundary   NUNCA importa   infra
```

Para tornar essas regras verificáveis automaticamente, use **ArchUnit**:

```java
// ArchRulesTest.java
@AnalyzeClasses(packages = "com.myapp.features.workspace")
public class ArchRulesTest {

    @ArchTest
    static final ArchRule entity_has_no_framework_deps =
        noClasses()
            .that().resideInAPackage("..entity..")
            .should().dependOnClassesThat()
            .resideInAnyPackage(
                "jakarta.persistence..",
                "io.quarkus..",
                "..boundary..",
                "..control..",
                "..infra.."
            );

    @ArchTest
    static final ArchRule boundary_does_not_access_infra =
        noClasses()
            .that().resideInAPackage("..boundary..")
            .should().dependOnClassesThat()
            .resideInAPackage("..infra..");
}
```

---

### 3.3 Configuração do `application.properties`

```properties
# ── Datasource ──────────────────────────────────────────────────────────────
quarkus.datasource.db-kind=postgresql
quarkus.datasource.username=${DB_USER:app}
quarkus.datasource.password=${DB_PASS:secret}
quarkus.datasource.jdbc.url=jdbc:postgresql://${DB_HOST:localhost}:5432/${DB_NAME:saasdb}

# ── Hibernate / Panache ──────────────────────────────────────────────────────
quarkus.hibernate-orm.database.generation=none
quarkus.hibernate-orm.log.sql=false

# ── Flyway ────────────────────────────────────────────────────────────────────
quarkus.flyway.migrate-at-start=true
quarkus.flyway.locations=classpath:db/migration

# ── Kafka ─────────────────────────────────────────────────────────────────────
kafka.bootstrap.servers=${KAFKA_BROKERS:localhost:9092}
mp.messaging.outgoing.workspace-events.connector=smallrye-kafka
mp.messaging.outgoing.workspace-events.topic=workspace.events
mp.messaging.outgoing.workspace-events.value.serializer=io.confluent.kafka.serializers.KafkaAvroSerializer

mp.messaging.incoming.workspace-events-in.connector=smallrye-kafka
mp.messaging.incoming.workspace-events-in.topic=workspace.events
mp.messaging.incoming.workspace-events-in.group.id=notification-service
mp.messaging.incoming.workspace-events-in.auto.offset.reset=earliest
mp.messaging.incoming.workspace-events-in.failure-strategy=dead-letter-queue

# ── OIDC / JWT ────────────────────────────────────────────────────────────────
quarkus.oidc.auth-server-url=${OIDC_URL:http://localhost:8180/realms/myapp}
quarkus.oidc.client-id=api-server
quarkus.oidc.tls.verification=required

# ── OpenTelemetry ─────────────────────────────────────────────────────────────
quarkus.otel.exporter.otlp.endpoint=${OTEL_ENDPOINT:http://localhost:4317}
quarkus.otel.resource.attributes=service.name=api-server,service.version=1.0.0

# ── Observabilidade ───────────────────────────────────────────────────────────
quarkus.micrometer.export.prometheus.enabled=true
quarkus.log.level=INFO
quarkus.log.category."com.myapp".level=DEBUG
```

---

---

## Capítulo 4 — Modelando Domain Events em Java 21 {#cap4}

### 4.1 Event como sealed record

Java 21 com sealed interfaces + records é a combinação ideal para eventos imutáveis  
e exaustivamente tipados. O compilador garante que todos os subtipos são conhecidos.

```java
// shared/domain/DomainEvent.java — interface base
public interface DomainEvent {
    UUID eventId();
    Instant occurredAt();
    String aggregateType();
    String aggregateId();
    int eventVersion();
}
```

```java
// features/workspace/events/WorkspaceDomainEvent.java
public sealed interface WorkspaceDomainEvent extends DomainEvent
    permits WorkspaceCreated,
            WorkspaceArchived,
            MemberInvited,
            MemberRemoved {
}
```

```java
// features/workspace/events/WorkspaceCreated.java
public record WorkspaceCreated(
    UUID    eventId,
    Instant occurredAt,
    String  aggregateId,   // workspaceId
    String  workspaceName,
    String  ownerId,
    int     eventVersion
) implements WorkspaceDomainEvent {

    // Construtor compacto com defaults
    public WorkspaceCreated(WorkspaceId workspaceId, String name, UserId ownerId) {
        this(
            UUID.randomUUID(),
            Instant.now(),
            workspaceId.value().toString(),
            name,
            ownerId.value(),
            1
        );
    }

    @Override public String aggregateType() { return "Workspace"; }
}
```

```java
// features/workspace/events/MemberInvited.java
public record MemberInvited(
    UUID       eventId,
    Instant    occurredAt,
    String     aggregateId,
    String     memberId,
    MemberRole role,
    int        eventVersion
) implements WorkspaceDomainEvent {

    public MemberInvited(WorkspaceId workspaceId, UserId memberId, MemberRole role) {
        this(
            UUID.randomUUID(),
            Instant.now(),
            workspaceId.value().toString(),
            memberId.value(),
            role,
            1
        );
    }

    @Override public String aggregateType() { return "Workspace"; }
}
```

**Por que sealed?** Com o `switch` de pattern matching do Java 21 você trata todos  
os subtipos sem `default` e o compilador avisa quando um novo evento é adicionado:

```java
// Dispatch tipado — o compilador verifica exaustividade
String describe(WorkspaceDomainEvent event) {
    return switch (event) {
        case WorkspaceCreated  e -> "Workspace '%s' criado".formatted(e.workspaceName());
        case WorkspaceArchived e -> "Workspace arquivado";
        case MemberInvited     e -> "Membro %s convidado".formatted(e.memberId());
        case MemberRemoved     e -> "Membro %s removido".formatted(e.memberId());
        // Sem default — compilador falha se novo subtipo não for coberto
    };
}
```

---

### 4.2 Event envelope — metadados obrigatórios

Ao publicar para Kafka, o evento de domínio é embrulhado em um **envelope** que  
carrega metadados de roteamento, rastreamento e versionamento:

```java
// shared/domain/EventEnvelope.java
public record EventEnvelope<T extends DomainEvent>(
    UUID        envelopeId,
    String      eventType,         // "WorkspaceCreated"
    String      aggregateType,     // "Workspace"
    String      aggregateId,       // UUID do workspace
    int         eventVersion,      // versão do schema
    Instant     publishedAt,
    String      correlationId,     // para rastrear a cadeia
    String      causationId,       // eventId que causou este
    T           payload
) {
    public static <T extends DomainEvent> EventEnvelope<T> wrap(
            T event, String correlationId, String causationId) {
        return new EventEnvelope<>(
            UUID.randomUUID(),
            event.getClass().getSimpleName(),
            event.aggregateType(),
            event.aggregateId(),
            event.eventVersion(),
            Instant.now(),
            correlationId,
            causationId,
            event
        );
    }
}
```

---

### 4.3 Versionamento de eventos

Eventos **nunca são alterados retroativamente**. Quando o schema muda, crie uma  
nova versão:

```java
// Versão 1 — original
public record WorkspaceCreated(
    UUID eventId, Instant occurredAt, String aggregateId,
    String workspaceName, String ownerId, int eventVersion
) implements WorkspaceDomainEvent { ... }

// Versão 2 — adiciona planType (campo novo)
public record WorkspaceCreatedV2(
    UUID eventId, Instant occurredAt, String aggregateId,
    String workspaceName, String ownerId,
    String planType,    // ← novo campo
    int eventVersion    // será 2
) implements WorkspaceDomainEvent { ... }
```

**Estratégia de compatibilidade no consumer:**

```java
// Consumidor tolera ambas versões via sealed + pattern matching
void process(WorkspaceDomainEvent event) {
    switch (event) {
        case WorkspaceCreated   e -> handleV1(e);
        case WorkspaceCreatedV2 e -> handleV2(e);
        // demais eventos...
    }
}

private void handleV1(WorkspaceCreated e) {
    // planType não existe — assume FREE
    provisionWorkspace(e.aggregateId(), e.workspaceName(), "FREE");
}

private void handleV2(WorkspaceCreatedV2 e) {
    provisionWorkspace(e.aggregateId(), e.workspaceName(), e.planType());
}
```

---

### 4.4 EventBus interno do Quarkus (in-process)

Para notificações intra-processo (sem Kafka), use o `EventBus` do Vert.x  
ou o `Event<T>` do CDI:

```java
// Opção A: CDI Event — síncrono, transacional
@ApplicationScoped
public class WorkspaceEventPublisher {

    @Inject
    Event<WorkspaceDomainEvent> cdiEventBus;

    // Publicação síncrona — no mesmo hilo, na mesma transação
    public void publishSync(WorkspaceDomainEvent event) {
        cdiEventBus.fire(event);
    }

    // Publicação assíncrona — fora da transação atual
    public void publishAsync(WorkspaceDomainEvent event) {
        cdiEventBus.fireAsync(event)
                   .exceptionally(ex -> {
                       Log.errorf("Falha ao publicar evento %s: %s",
                           event.getClass().getSimpleName(), ex.getMessage());
                       return null;
                   });
    }
}

// Observer em outra feature (notification/)
@ApplicationScoped
public class WorkspaceEventListener {

    @Observes
    void onWorkspaceCreated(WorkspaceCreated event) {
        // Reage ao evento da feature workspace — sem acoplamento direto
        Log.infof("Novo workspace criado: %s — enviando e-mail de boas-vindas",
            event.workspaceName());
        // notificationService.sendWelcome(event.ownerId());
    }
}
```

```java
// Opção B: Vert.x EventBus — assíncrono, desacoplado
@ApplicationScoped
public class WorkspaceEventPublisher {

    @Inject
    io.vertx.mutiny.core.eventbus.EventBus vertxBus;

    public void publish(WorkspaceDomainEvent event) {
        String address = "domain.events." + event.aggregateType().toLowerCase();
        vertxBus.sendAndForget(address, JsonObject.mapFrom(event));
    }
}

// Consumer Vert.x
@ApplicationScoped
public class NotificationEventConsumer {

    @ConsumeEvent("domain.events.workspace")
    public void onEvent(JsonObject payload) {
        var type = payload.getString("eventType");
        if ("WorkspaceCreated".equals(type)) {
            // processar...
        }
    }
}
```

**Quando usar cada abordagem:**

| Cenário | Recomendação |
|---|---|
| Mesmo serviço, mesma transação | CDI `@Observes` síncrono |
| Mesmo serviço, fora da transação | CDI `@ObservesAsync` |
| Outros microserviços | Kafka via SmallRye |
| Alta frequência, sem garantia | Vert.x EventBus |

---

---

## Capítulo 5 — Boundary: Resource e DTOs {#cap5}

### 5.1 Anatomy do `@Path` Resource

```java
@Path("/workspaces")
@Produces(MediaType.APPLICATION_JSON)
@Consumes(MediaType.APPLICATION_JSON)
@Tag(name = "Workspaces", description = "Gestão de workspaces")  // OpenAPI
public class WorkspaceResource {

    private final WorkspaceCommandHandler commandHandler;
    private final WorkspaceQueryService   queryService;

    // Injeção via construtor (testável sem CDI)
    public WorkspaceResource(WorkspaceCommandHandler commandHandler,
                             WorkspaceQueryService queryService) {
        this.commandHandler = commandHandler;
        this.queryService   = queryService;
    }

    @POST
    @RolesAllowed("workspace:write")
    @Operation(summary = "Criar workspace")
    @APIResponse(responseCode = "201", description = "Workspace criado")
    @APIResponse(responseCode = "422", description = "Dados inválidos")
    public Response create(
            @Valid CreateWorkspaceRequest req,
            @Context SecurityContext sec) {

        var ownerId = extractUserId(sec);
        var command = new CreateWorkspaceCommand(req.name(), req.description(), ownerId);
        var response = commandHandler.handle(command);

        return Response.created(URI.create("/workspaces/" + response.id()))
                       .entity(response)
                       .build();
    }

    @PUT
    @Path("/{id}/members")
    @RolesAllowed("workspace:write")
    @Operation(summary = "Convidar membro")
    public Response inviteMember(
            @PathParam("id") UUID workspaceId,
            @Valid InviteMemberRequest req,
            @Context SecurityContext sec) {

        var command = new InviteMemberCommand(
            WorkspaceId.of(workspaceId),
            UserId.of(req.memberId()),
            MemberRole.valueOf(req.role())
        );
        var response = commandHandler.handle(command);
        return Response.ok(response).build();
    }

    @GET
    @Path("/{id}")
    @RolesAllowed({"workspace:read", "workspace:write"})
    public WorkspaceResponse findById(@PathParam("id") UUID id) {
        return queryService.findById(WorkspaceId.of(id))
            .orElseThrow(() -> new NotFoundException("Workspace: " + id));
    }

    @GET
    @RolesAllowed({"workspace:read", "workspace:write"})
    public List<WorkspaceResponse> listByOwner(@Context SecurityContext sec) {
        return queryService.findByOwner(extractUserId(sec));
    }

    @DELETE
    @Path("/{id}")
    @RolesAllowed("workspace:admin")
    public Response archive(@PathParam("id") UUID id) {
        commandHandler.handle(new ArchiveWorkspaceCommand(WorkspaceId.of(id)));
        return Response.noContent().build();
    }

    private UserId extractUserId(SecurityContext sec) {
        return UserId.of(sec.getUserPrincipal().getName());
    }
}
```

---

### 5.2 Request DTO com Bean Validation

```java
// boundary/dto/CreateWorkspaceRequest.java
public record CreateWorkspaceRequest(
    @NotBlank(message = "nome é obrigatório")
    @Size(min = 3, max = 100, message = "nome deve ter entre 3 e 100 caracteres")
    String name,

    @Size(max = 500, message = "descrição deve ter no máximo 500 caracteres")
    String description,

    @NotNull(message = "planType é obrigatório")
    @Pattern(regexp = "FREE|PRO|ENTERPRISE", message = "planType inválido")
    String planType
) {}
```

```java
// boundary/dto/InviteMemberRequest.java
public record InviteMemberRequest(
    @NotNull(message = "memberId é obrigatório")
    UUID memberId,

    @NotNull
    @Pattern(regexp = "VIEWER|EDITOR|ADMIN", message = "role inválido")
    String role
) {}
```

**Validação customizada com `@Constraint`:**

```java
// Quando a validação envolve lógica de domínio
@Target({ElementType.TYPE})
@Retention(RetentionPolicy.RUNTIME)
@Constraint(validatedBy = WorkspaceNameValidator.class)
public @interface ValidWorkspaceName {
    String message() default "Nome de workspace inválido";
    Class<?>[] groups() default {};
    Class<? extends Payload>[] payload() default {};
}

@ApplicationScoped
public class WorkspaceNameValidator
        implements ConstraintValidator<ValidWorkspaceName, CreateWorkspaceRequest> {

    @Override
    public boolean isValid(CreateWorkspaceRequest req, ConstraintValidatorContext ctx) {
        if (req == null) return true;
        // Regra: nome não pode ser uma palavra reservada
        return !List.of("admin", "system", "root").contains(req.name().toLowerCase());
    }
}
```

---

### 5.3 Response DTO e projeções

```java
// boundary/dto/WorkspaceResponse.java
public record WorkspaceResponse(
    UUID              id,
    String            name,
    String            description,
    String            status,
    String            ownerId,
    List<MemberView>  members,
    Instant           createdAt
) {
    // Projeção aninhada — Value Object dentro do Response
    public record MemberView(UUID userId, String role) {}
}
```

```java
// Projeção read-only direto do banco (sem passar pelo Aggregate)
// Uso em queries de listagem — mais performático
public record WorkspaceSummary(
    UUID   id,
    String name,
    String status,
    int    memberCount
) {}
```

---

### 5.4 Mapper com MapStruct

```java
// boundary/mapper/WorkspaceMapper.java
@Mapper(componentModel = "cdi",
        unmappedTargetPolicy = ReportingPolicy.ERROR)
public interface WorkspaceMapper {

    // Command ← Request + ownerId extraído do contexto de segurança
    @Mapping(target = "workspaceId", expression = "java(WorkspaceId.of(java.util.UUID.randomUUID()))")
    @Mapping(target = "ownerId",     expression = "java(UserId.of(ownerId))")
    CreateWorkspaceCommand toCommand(CreateWorkspaceRequest req, String ownerId);

    // Response ← Aggregate
    @Mapping(target = "id",       source = "id.value")
    @Mapping(target = "ownerId",  source = "ownerId.value")
    @Mapping(target = "members",  source = "members")
    WorkspaceResponse toResponse(Workspace workspace);

    // Membro aninhado
    @Mapping(target = "userId", source = "userId.value")
    WorkspaceResponse.MemberView toMemberView(WorkspaceMember member);
}
```

---

### 5.5 Tratamento de erros e `ExceptionMapper`

```java
// boundary/exception/WorkspaceExceptionMapper.java
@Provider
public class WorkspaceExceptionMapper
        implements ExceptionMapper<WorkspaceException> {

    @Override
    public Response toResponse(WorkspaceException ex) {
        var status = switch (ex) {
            case WorkspaceNotFoundException e   -> Response.Status.NOT_FOUND;
            case WorkspaceAccessDeniedException e -> Response.Status.FORBIDDEN;
            case DuplicateWorkspaceException e  -> Response.Status.CONFLICT;
            default                             -> Response.Status.UNPROCESSABLE_ENTITY;
        };

        var body = new ErrorResponse(
            status.getStatusCode(),
            ex.getMessage(),
            Instant.now()
        );

        return Response.status(status).entity(body).build();
    }
}

// Sealed hierarchy de exceções de domínio
public sealed class WorkspaceException extends RuntimeException
    permits WorkspaceNotFoundException,
            WorkspaceAccessDeniedException,
            DuplicateWorkspaceException {
    public WorkspaceException(String message) { super(message); }
}

public final class WorkspaceNotFoundException extends WorkspaceException {
    public WorkspaceNotFoundException(WorkspaceId id) {
        super("Workspace não encontrado: " + id.value());
    }
}

// Mapper para exceções de validação Bean Validation
@Provider
public class ConstraintViolationMapper
        implements ExceptionMapper<ConstraintViolationException> {

    @Override
    public Response toResponse(ConstraintViolationException ex) {
        var errors = ex.getConstraintViolations().stream()
            .map(v -> new FieldError(
                v.getPropertyPath().toString(),
                v.getMessage()
            ))
            .toList();

        return Response.status(Response.Status.UNPROCESSABLE_ENTITY)
                       .entity(new ValidationErrorResponse(422, "Dados inválidos", errors))
                       .build();
    }

    public record FieldError(String field, String message) {}
    public record ValidationErrorResponse(int status, String error, List<FieldError> fields) {}
}
```

---

---

## Capítulo 6 — Control: CommandHandler e Orquestração {#cap6}

### 6.1 O padrão Command em Java 21

Commands são objetos imutáveis que expressam a **intenção** do usuário.  
Em Java 21, `record` é a implementação ideal.

```java
// Sealed hierarchy de commands da feature workspace
public sealed interface WorkspaceCommand
    permits CreateWorkspaceCommand,
            InviteMemberCommand,
            ArchiveWorkspaceCommand,
            UpdateWorkspaceCommand {
}

public record CreateWorkspaceCommand(
    WorkspaceId workspaceId,
    String      name,
    String      description,
    UserId      ownerId,
    PlanType    planType
) implements WorkspaceCommand {}

public record InviteMemberCommand(
    WorkspaceId workspaceId,
    UserId      memberId,
    MemberRole  role
) implements WorkspaceCommand {}

public record ArchiveWorkspaceCommand(
    WorkspaceId workspaceId,
    UserId      requestedBy    // para auditoria
) implements WorkspaceCommand {}
```

---

### 6.2 CommandHandler — regras de implementação

O CommandHandler é o coração do Control. Ele segue sempre o mesmo fluxo:

```
1. Carregar o Aggregate do repositório
2. Chamar o método de negócio no Aggregate
3. Persistir o Aggregate atualizado
4. Coletar os Domain Events registrados pelo Aggregate
5. Publicar os Domain Events
6. Retornar o Response DTO
```

```java
@ApplicationScoped
public class WorkspaceCommandHandler {

    private final WorkspaceRepository    repository;
    private final WorkspaceEventPublisher publisher;
    private final WorkspaceMapper        mapper;

    public WorkspaceCommandHandler(WorkspaceRepository repository,
                                   WorkspaceEventPublisher publisher,
                                   WorkspaceMapper mapper) {
        this.repository = repository;
        this.publisher  = publisher;
        this.mapper     = mapper;
    }

    // ── CREATE ────────────────────────────────────────────────────────────
    @Transactional
    public WorkspaceResponse handle(CreateWorkspaceCommand cmd) {
        // Verificar duplicata (regra de unicidade — responsabilidade do handler)
        repository.findByName(cmd.name()).ifPresent(existing -> {
            throw new DuplicateWorkspaceException(cmd.name());
        });

        var workspace = Workspace.create(cmd.workspaceId(), cmd.name(),
                                         cmd.description(), cmd.ownerId(), cmd.planType());
        repository.save(workspace);
        publishAndClear(workspace);

        return mapper.toResponse(workspace);
    }

    // ── INVITE MEMBER ─────────────────────────────────────────────────────
    @Transactional
    public WorkspaceResponse handle(InviteMemberCommand cmd) {
        var workspace = loadOrThrow(cmd.workspaceId());

        workspace.inviteMember(cmd.memberId(), cmd.role());

        repository.save(workspace);
        publishAndClear(workspace);

        return mapper.toResponse(workspace);
    }

    // ── ARCHIVE ───────────────────────────────────────────────────────────
    @Transactional
    public void handle(ArchiveWorkspaceCommand cmd) {
        var workspace = loadOrThrow(cmd.workspaceId());

        workspace.archive(cmd.requestedBy());

        repository.save(workspace);
        publishAndClear(workspace);
    }

    // ── Helpers ───────────────────────────────────────────────────────────
    private Workspace loadOrThrow(WorkspaceId id) {
        return repository.findById(id)
            .orElseThrow(() -> new WorkspaceNotFoundException(id));
    }

    private void publishAndClear(Workspace workspace) {
        workspace.pullEvents().forEach(publisher::publish);
    }
}
```

---

### 6.3 Publicação de eventos após mutação

**Regra crítica:** eventos são publicados **após** a persistência confirmada,  
dentro da mesma transação (Kafka transacional) ou logo após (at-least-once).

```java
@ApplicationScoped
public class WorkspaceEventPublisher {

    // Canal Kafka via SmallRye Reactive Messaging
    @Channel("workspace-events")
    MutinyEmitter<EventEnvelope<WorkspaceDomainEvent>> kafkaEmitter;

    // Canal CDI para consumers in-process
    @Inject
    Event<WorkspaceDomainEvent> cdiEvent;

    @Inject
    io.quarkus.arc.Arc;   // para pegar correlationId do contexto

    public void publish(WorkspaceDomainEvent domainEvent) {
        // 1. Publicar in-process (síncrono, mesma thread)
        cdiEvent.fire(domainEvent);

        // 2. Publicar no Kafka (assíncrono)
        var envelope = EventEnvelope.wrap(domainEvent,
            RequestContext.correlationId(),   // MDC/request scope
            null);

        kafkaEmitter.sendAndAwait(envelope);
    }
}
```

**Garantia transacional com Outbox Pattern (recomendado em produção):**

```java
// Em vez de publicar direto no Kafka, gravar em tabela outbox
// Um job separado (Debezium CDC) lê a tabela e publica no Kafka

@ApplicationScoped
public class OutboxEventPublisher {

    @Inject
    EntityManager em;

    // Chamado dentro da @Transactional do CommandHandler
    public void publish(WorkspaceDomainEvent event) {
        // CDI in-process (síncrono, transacional)
        cdiEvent.fire(event);

        // Outbox — persiste na mesma transação do Aggregate
        var outboxEntry = new OutboxEntryJpaEntity(
            UUID.randomUUID(),
            event.aggregateType(),
            event.aggregateId(),
            event.getClass().getSimpleName(),
            event.eventVersion(),
            JsonMapper.toJson(event),   // serialização do payload
            Instant.now()
        );
        em.persist(outboxEntry);
        // Debezium CDC lê a tabela outbox e publica no Kafka
    }
}
```

---

### 6.4 Transação e consistência

```java
// A anotação @Transactional fica APENAS no CommandHandler
// Resources e EventPublisher não têm @Transactional próprio

@Transactional                    // ← Abre/confirma transação aqui
public WorkspaceResponse handle(CreateWorkspaceCommand cmd) {
    // tudo dentro de uma única transação de banco:
    // repository.save() + outbox.persist()
    // se falhar, ambos fazem rollback
}

// Para propagar a transação para chamadas aninhadas:
@Transactional(TxType.REQUIRED)   // default — participa da transação existente
@Transactional(TxType.REQUIRES_NEW) // nova transação independente (cuidado!)
@Transactional(TxType.MANDATORY)  // exige transação existente, falha se não houver

// Exemplo: auditoria em transação separada (não deve rolar com o negócio)
@Transactional(TxType.REQUIRES_NEW)
public void auditCommand(WorkspaceCommand cmd, String userId) {
    // grava log de auditoria em transação própria
}
```

**Tratamento de falhas transacionais:**

```java
@Transactional
public WorkspaceResponse handle(CreateWorkspaceCommand cmd) {
    try {
        var workspace = Workspace.create(cmd.workspaceId(), cmd.name(),
                                         cmd.description(), cmd.ownerId(), cmd.planType());
        repository.save(workspace);
        publishAndClear(workspace);  // outbox — também transacional
        return mapper.toResponse(workspace);

    } catch (PersistenceException ex) {
        // Violação de constraint (unique, FK) — traduzir para exceção de domínio
        if (ex.getMessage().contains("uq_workspace_name")) {
            throw new DuplicateWorkspaceException(cmd.name());
        }
        throw ex;   // re-lança se não souber tratar
    }
}
```

---

## Capítulo 7 — Entity: Aggregate Root e Domínio Puro {#cap7}

### 7.1 Aggregate Root com eventos internos

O Aggregate Root é a única classe que pode **modificar** o estado do Aggregate.  
Ele não depende de nenhum framework — é Java puro testável com JUnit sem CDI.

```java
// entity/Workspace.java — Aggregate Root
public final class Workspace {

    // Estado imutável (definido na criação)
    private final WorkspaceId id;
    private final UserId      ownerId;
    private final Instant     createdAt;

    // Estado mutável (alterado por métodos de negócio)
    private String          name;
    private String          description;
    private PlanType        planType;
    private WorkspaceStatus status;
    private final List<WorkspaceMember> members;

    // Fila interna de eventos — NÃO é estado persistido
    private final List<DomainEvent> uncommittedEvents = new ArrayList<>();

    // ── Construtor privado — somente factories podem criar ────────────────
    private Workspace(WorkspaceId id, String name, String description,
                      UserId ownerId, PlanType planType) {
        this.id          = Objects.requireNonNull(id);
        this.name        = validateName(name);
        this.description = description;
        this.ownerId     = Objects.requireNonNull(ownerId);
        this.planType    = Objects.requireNonNull(planType);
        this.status      = WorkspaceStatus.ACTIVE;
        this.members     = new ArrayList<>();
        this.createdAt   = Instant.now();
    }

    // ── Factory: criação nova ─────────────────────────────────────────────
    public static Workspace create(WorkspaceId id, String name, String description,
                                   UserId ownerId, PlanType planType) {
        var ws = new Workspace(id, name, description, ownerId, planType);
        ws.raise(new WorkspaceCreated(id, name, ownerId));
        return ws;
    }

    // ── Factory: reconstituição do banco (sem evento) ─────────────────────
    public static Workspace reconstitute(WorkspaceId id, String name, String description,
                                         UserId ownerId, PlanType planType,
                                         WorkspaceStatus status,
                                         List<WorkspaceMember> members,
                                         Instant createdAt) {
        var ws = new Workspace(id, name, description, ownerId, planType);
        ws.status = status;
        ws.members.clear();
        ws.members.addAll(members);
        // Não registra evento — reconstituição não gera evento
        return ws;
    }

    // ── Comportamentos de negócio ─────────────────────────────────────────

    public void inviteMember(UserId memberId, MemberRole role) {
        requireActive();
        requireNotMember(memberId);
        requireWithinMemberLimit();

        var member = new WorkspaceMember(memberId, role, Instant.now());
        members.add(member);
        raise(new MemberInvited(id, memberId, role));
    }

    public void removeMember(UserId memberId, UserId removedBy) {
        requireActive();
        if (memberId.equals(ownerId))
            throw new DomainException("O owner não pode ser removido do workspace");

        var removed = members.stream()
            .filter(m -> m.userId().equals(memberId))
            .findFirst()
            .orElseThrow(() -> new DomainException("Membro não encontrado: " + memberId));

        members.remove(removed);
        raise(new MemberRemoved(id, memberId, removedBy));
    }

    public void updateName(String newName) {
        requireActive();
        var old = this.name;
        this.name = validateName(newName);
        raise(new WorkspaceNameUpdated(id, old, newName));
    }

    public void archive(UserId archivedBy) {
        if (status == WorkspaceStatus.ARCHIVED)
            throw new DomainException("Workspace já está arquivado");

        this.status = WorkspaceStatus.ARCHIVED;
        raise(new WorkspaceArchived(id, archivedBy));
    }

    public void upgradePlan(PlanType newPlan) {
        requireActive();
        if (newPlan.ordinal() <= planType.ordinal())
            throw new DomainException("Downgrade de plano não é permitido via este método");

        var oldPlan = this.planType;
        this.planType = newPlan;
        raise(new WorkspacePlanUpgraded(id, oldPlan, newPlan));
    }

    // ── Coleta de eventos (chamado pelo CommandHandler) ───────────────────
    public List<DomainEvent> pullEvents() {
        var snapshot = List.copyOf(uncommittedEvents);
        uncommittedEvents.clear();
        return snapshot;
    }

    // ── Invariantes (privados) ────────────────────────────────────────────
    private void requireActive() {
        if (status != WorkspaceStatus.ACTIVE)
            throw new DomainException("Operação inválida: workspace não está ativo");
    }

    private void requireNotMember(UserId userId) {
        boolean alreadyMember = members.stream()
            .anyMatch(m -> m.userId().equals(userId));
        if (alreadyMember)
            throw new DomainException("Usuário já é membro deste workspace");
    }

    private void requireWithinMemberLimit() {
        int limit = planType.maxMembers();
        if (members.size() >= limit)
            throw new DomainException(
                "Limite de %d membros atingido para o plano %s".formatted(limit, planType));
    }

    private static String validateName(String name) {
        if (name == null || name.isBlank())
            throw new DomainException("Nome do workspace não pode ser vazio");
        if (name.length() < 3 || name.length() > 100)
            throw new DomainException("Nome deve ter entre 3 e 100 caracteres");
        return name.strip();
    }

    private void raise(DomainEvent event) {
        uncommittedEvents.add(event);
    }

    // ── Getters (imutáveis) ───────────────────────────────────────────────
    public WorkspaceId          id()          { return id; }
    public String               name()        { return name; }
    public String               description() { return description; }
    public UserId               ownerId()     { return ownerId; }
    public PlanType             planType()    { return planType; }
    public WorkspaceStatus      status()      { return status; }
    public Instant              createdAt()   { return createdAt; }
    public List<WorkspaceMember> members()    { return Collections.unmodifiableList(members); }
}
```

---

### 7.2 Value Objects como records

Value Objects são imutáveis, comparados por valor, e encapsulam validação própria.

```java
// entity/WorkspaceId.java
public record WorkspaceId(UUID value) {
    public WorkspaceId {
        Objects.requireNonNull(value, "WorkspaceId não pode ser nulo");
    }

    public static WorkspaceId of(UUID uuid)   { return new WorkspaceId(uuid); }
    public static WorkspaceId of(String uuid) { return new WorkspaceId(UUID.fromString(uuid)); }
    public static WorkspaceId generate()      { return new WorkspaceId(UUID.randomUUID()); }

    @Override public String toString() { return value.toString(); }
}

// entity/UserId.java
public record UserId(String value) {
    public UserId {
        Objects.requireNonNull(value, "UserId não pode ser nulo");
        if (value.isBlank()) throw new DomainException("UserId não pode ser vazio");
    }

    public static UserId of(String id) { return new UserId(id); }
}

// entity/WorkspaceMember.java
public record WorkspaceMember(
    UserId     userId,
    MemberRole role,
    Instant    joinedAt
) {
    public WorkspaceMember {
        Objects.requireNonNull(userId,   "userId é obrigatório");
        Objects.requireNonNull(role,     "role é obrigatório");
        Objects.requireNonNull(joinedAt, "joinedAt é obrigatório");
    }
}

// entity/PlanType.java — enum com comportamento
public enum PlanType {
    FREE(3),
    PRO(50),
    ENTERPRISE(Integer.MAX_VALUE);

    private final int maxMembers;

    PlanType(int maxMembers) { this.maxMembers = maxMembers; }

    public int maxMembers() { return maxMembers; }
}
```

---

### 7.3 Invariantes e validação de domínio

As invariantes são protegidas pelo Aggregate — não por validações de DTO ou banco.  
O banco valida estrutura; o domínio valida semântica.

```java
// shared/domain/DomainException.java
public class DomainException extends RuntimeException {
    public DomainException(String message) {
        super(message);
    }
}

// Exceções específicas herdam de DomainException
public final class WorkspaceLimitExceededException extends DomainException {
    public WorkspaceLimitExceededException(PlanType plan) {
        super("Limite de membros atingido para o plano " + plan.name());
    }
}
```

---

### 7.4 Repository como porta (interface pura)

```java
// entity/WorkspaceRepository.java — interface pura, sem Quarkus
public interface WorkspaceRepository {

    // Comandos
    void save(Workspace workspace);
    void delete(WorkspaceId id);

    // Queries
    Optional<Workspace>      findById(WorkspaceId id);
    Optional<Workspace>      findByName(String name);
    List<Workspace>          findByOwner(UserId ownerId);
    List<Workspace>          findActive();
    boolean                  existsByName(String name);

    // Projeções performáticas (retorna DTO diretamente do banco)
    Optional<WorkspaceResponse>   findResponseById(WorkspaceId id);
    List<WorkspaceSummary>        listSummariesByOwner(UserId ownerId);
}
```

---

---

## Capítulo 8 — Infra: Persistência com Panache e Migrations {#cap8}

### 8.1 PanacheRepository vs PanacheEntity

Quarkus oferece dois estilos de persistência:

| Estilo | Quando usar |
|---|---|
| `PanacheEntity` (Active Record) | Modelos simples, sem separação de domain/infra |
| `PanacheRepository` (Repository) | **Recomendado com DDE** — mantém o Aggregate limpo |

Com DDE, **sempre use `PanacheRepository`**. O `PanacheEntity` exigiria que a  
JPA Entity fosse o próprio Aggregate Root — violando a separação de camadas.

---

### 8.2 Implementação do Repository Port

A JPA Entity é um artefato de **infra** — nunca é exposta ao domínio.  
O `RepositoryImpl` faz a conversão bidirecional.

```java
// infra/WorkspaceJpaEntity.java — JPA entity (infra only)
@Entity
@Table(name = "workspaces",
       uniqueConstraints = @UniqueConstraint(name = "uq_workspace_name",
                                             columnNames = "name"))
public class WorkspaceJpaEntity {

    @Id
    @Column(name = "id", columnDefinition = "uuid")
    public UUID id;

    @Column(name = "name", nullable = false, length = 100)
    public String name;

    @Column(name = "description", length = 500)
    public String description;

    @Column(name = "owner_id", nullable = false)
    public String ownerId;

    @Enumerated(EnumType.STRING)
    @Column(name = "plan_type", nullable = false, length = 20)
    public PlanType planType;

    @Enumerated(EnumType.STRING)
    @Column(name = "status", nullable = false, length = 20)
    public WorkspaceStatus status;

    @Column(name = "created_at", nullable = false, updatable = false)
    public Instant createdAt;

    @OneToMany(cascade = CascadeType.ALL, orphanRemoval = true,
               fetch = FetchType.LAZY)
    @JoinColumn(name = "workspace_id")
    public List<WorkspaceMemberJpaEntity> members = new ArrayList<>();
}

// Membro como JPA entity separada
@Entity
@Table(name = "workspace_members")
public class WorkspaceMemberJpaEntity {

    @Id
    @GeneratedValue
    public Long id;

    @Column(name = "workspace_id", nullable = false)
    public UUID workspaceId;

    @Column(name = "user_id", nullable = false)
    public String userId;

    @Enumerated(EnumType.STRING)
    @Column(name = "role", nullable = false)
    public MemberRole role;

    @Column(name = "joined_at", nullable = false)
    public Instant joinedAt;
}
```

```java
// infra/WorkspaceRepositoryImpl.java — implementa o port do domínio
@ApplicationScoped
public class WorkspaceRepositoryImpl
        implements WorkspaceRepository {

    @Inject
    EntityManager em;

    @Override
    public void save(Workspace workspace) {
        var entity = toJpaEntity(workspace);
        em.merge(entity);
    }

    @Override
    public Optional<Workspace> findById(WorkspaceId id) {
        return Optional.ofNullable(
            em.find(WorkspaceJpaEntity.class, id.value())
        ).map(this::toDomain);
    }

    @Override
    public Optional<Workspace> findByName(String name) {
        return em.createQuery(
                "SELECT w FROM WorkspaceJpaEntity w WHERE w.name = :name",
                WorkspaceJpaEntity.class)
            .setParameter("name", name)
            .getResultStream()
            .findFirst()
            .map(this::toDomain);
    }

    @Override
    public List<Workspace> findByOwner(UserId ownerId) {
        return em.createQuery(
                "SELECT w FROM WorkspaceJpaEntity w WHERE w.ownerId = :ownerId",
                WorkspaceJpaEntity.class)
            .setParameter("ownerId", ownerId.value())
            .getResultList()
            .stream()
            .map(this::toDomain)
            .toList();
    }

    // Projeção direta — sem reconstituir o Aggregate
    @Override
    public Optional<WorkspaceResponse> findResponseById(WorkspaceId id) {
        return em.createQuery("""
                SELECT new com.myapp.features.workspace.boundary.dto.WorkspaceResponse(
                    w.id, w.name, w.description, w.status, w.ownerId, w.createdAt)
                FROM WorkspaceJpaEntity w
                WHERE w.id = :id
                """, WorkspaceResponse.class)
            .setParameter("id", id.value())
            .getResultStream()
            .findFirst();
    }

    // ── Conversões Domain ↔ JPA ──────────────────────────────────────────
    private Workspace toDomain(WorkspaceJpaEntity e) {
        var members = e.members.stream()
            .map(m -> new WorkspaceMember(
                UserId.of(m.userId),
                m.role,
                m.joinedAt))
            .toList();

        return Workspace.reconstitute(
            WorkspaceId.of(e.id),
            e.name,
            e.description,
            UserId.of(e.ownerId),
            e.planType,
            e.status,
            members,
            e.createdAt
        );
    }

    private WorkspaceJpaEntity toJpaEntity(Workspace ws) {
        var entity       = new WorkspaceJpaEntity();
        entity.id        = ws.id().value();
        entity.name      = ws.name();
        entity.description = ws.description();
        entity.ownerId   = ws.ownerId().value();
        entity.planType  = ws.planType();
        entity.status    = ws.status();
        entity.createdAt = ws.createdAt();

        entity.members = ws.members().stream()
            .map(m -> {
                var me         = new WorkspaceMemberJpaEntity();
                me.workspaceId = ws.id().value();
                me.userId      = m.userId().value();
                me.role        = m.role();
                me.joinedAt    = m.joinedAt();
                return me;
            })
            .collect(Collectors.toCollection(ArrayList::new));

        return entity;
    }
}
```

---

### 8.3 Projeções e queries nomeadas

```java
// Para queries complexas, use Named Queries ou Panache com JPQL
@ApplicationScoped
public class WorkspaceQueryService {

    @Inject EntityManager em;

    public List<WorkspaceSummary> listSummariesByOwner(UserId ownerId) {
        return em.createQuery("""
            SELECT new com.myapp.features.workspace.boundary.dto.WorkspaceSummary(
                w.id,
                w.name,
                CAST(w.status AS string),
                SIZE(w.members)
            )
            FROM WorkspaceJpaEntity w
            WHERE w.ownerId = :ownerId
              AND w.status = 'ACTIVE'
            ORDER BY w.name
            """, WorkspaceSummary.class)
            .setParameter("ownerId", ownerId.value())
            .getResultList();
    }

    // Paginação
    public Page<WorkspaceSummary> listPaged(int page, int size) {
        var count = em.createQuery(
            "SELECT COUNT(w) FROM WorkspaceJpaEntity w WHERE w.status = 'ACTIVE'",
            Long.class).getSingleResult();

        var items = em.createQuery("""
            SELECT new com.myapp.features.workspace.boundary.dto.WorkspaceSummary(
                w.id, w.name, CAST(w.status AS string), SIZE(w.members))
            FROM WorkspaceJpaEntity w
            WHERE w.status = 'ACTIVE'
            ORDER BY w.createdAt DESC
            """, WorkspaceSummary.class)
            .setFirstResult(page * size)
            .setMaxResults(size)
            .getResultList();

        return new Page<>(items, page, size, count);
    }
}
```

---

### 8.4 Flyway — estratégia de migrations

```sql
-- resources/db/migration/V1__create_workspaces.sql
CREATE TABLE workspaces (
    id          UUID        PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    description VARCHAR(500),
    owner_id    VARCHAR(255) NOT NULL,
    plan_type   VARCHAR(20)  NOT NULL DEFAULT 'FREE',
    status      VARCHAR(20)  NOT NULL DEFAULT 'ACTIVE',
    created_at  TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_workspace_name UNIQUE (name),
    CONSTRAINT chk_workspace_plan   CHECK (plan_type IN ('FREE','PRO','ENTERPRISE')),
    CONSTRAINT chk_workspace_status CHECK (status    IN ('ACTIVE','ARCHIVED'))
);

CREATE INDEX idx_workspace_owner ON workspaces(owner_id);
CREATE INDEX idx_workspace_status ON workspaces(status);

-- resources/db/migration/V2__create_workspace_members.sql
CREATE TABLE workspace_members (
    id           BIGSERIAL    PRIMARY KEY,
    workspace_id UUID         NOT NULL REFERENCES workspaces(id) ON DELETE CASCADE,
    user_id      VARCHAR(255) NOT NULL,
    role         VARCHAR(20)  NOT NULL DEFAULT 'VIEWER',
    joined_at    TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_workspace_member UNIQUE (workspace_id, user_id),
    CONSTRAINT chk_member_role CHECK (role IN ('VIEWER','EDITOR','ADMIN'))
);

CREATE INDEX idx_member_workspace ON workspace_members(workspace_id);
CREATE INDEX idx_member_user      ON workspace_members(user_id);

-- resources/db/migration/V3__create_outbox.sql
CREATE TABLE outbox_events (
    id             UUID         PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id   VARCHAR(255) NOT NULL,
    event_type     VARCHAR(100) NOT NULL,
    event_version  INT          NOT NULL DEFAULT 1,
    payload        JSONB        NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    dispatched_at  TIMESTAMPTZ,

    CONSTRAINT chk_outbox_version CHECK (event_version >= 1)
);

CREATE INDEX idx_outbox_undispatched ON outbox_events(created_at)
    WHERE dispatched_at IS NULL;
```

---

---

## Capítulo 9 — Kafka: Publicação e Consumo de Domain Events {#cap9}

### 9.1 SmallRye Reactive Messaging setup

```xml
<!-- pom.xml -->
<dependency>
    <groupId>io.quarkus</groupId>
    <artifactId>quarkus-smallrye-reactive-messaging-kafka</artifactId>
</dependency>
<dependency>
    <groupId>io.apicurio</groupId>
    <artifactId>apicurio-registry-serdes-avro-serde</artifactId>
</dependency>
```

```properties
# application.properties — Kafka outgoing (producer)
mp.messaging.outgoing.workspace-events.connector=smallrye-kafka
mp.messaging.outgoing.workspace-events.topic=workspace.events
mp.messaging.outgoing.workspace-events.value.serializer=\
    io.apicurio.registry.serde.avro.AvroKafkaSerializer
mp.messaging.outgoing.workspace-events.apicurio.registry.url=${SCHEMA_REGISTRY_URL}
mp.messaging.outgoing.workspace-events.apicurio.registry.auto-register=true

# Kafka incoming (consumer na feature notification)
mp.messaging.incoming.workspace-events-in.connector=smallrye-kafka
mp.messaging.incoming.workspace-events-in.topic=workspace.events
mp.messaging.incoming.workspace-events-in.group.id=notification-service
mp.messaging.incoming.workspace-events-in.value.deserializer=\
    io.apicurio.registry.serde.avro.AvroKafkaDeserializer
mp.messaging.incoming.workspace-events-in.auto.offset.reset=earliest
mp.messaging.incoming.workspace-events-in.failure-strategy=dead-letter-queue
mp.messaging.incoming.workspace-events-in.dead-letter-queue.topic=workspace.events.dlq
```

---

### 9.2 EventPublisher — serialização com JSON/Avro

```java
// events/WorkspaceEventPublisher.java
@ApplicationScoped
public class WorkspaceEventPublisher {

    @Channel("workspace-events")
    @Inject
    MutinyEmitter<String> emitter;   // serializa como JSON string

    @Inject
    ObjectMapper objectMapper;

    // CDI para consumers in-process
    @Inject
    Event<WorkspaceDomainEvent> cdiEvent;

    public void publish(DomainEvent domainEvent) {
        // 1. In-process: notifica observers CDI
        if (domainEvent instanceof WorkspaceDomainEvent wde) {
            cdiEvent.fire(wde);
        }

        // 2. Kafka: serializa o envelope e envia
        try {
            var envelope = EventEnvelope.wrap((WorkspaceDomainEvent) domainEvent,
                                              MDC.get("correlationId"), null);
            var json = objectMapper.writeValueAsString(envelope);

            // Metadata Kafka: key = aggregateId para garantir ordenação por aggregate
            var metadata = OutgoingKafkaRecordMetadata.<String>builder()
                .withKey(domainEvent.aggregateId())
                .withHeaders(new RecordHeaders()
                    .add("eventType", domainEvent.getClass().getSimpleName().getBytes())
                    .add("eventVersion", String.valueOf(domainEvent.eventVersion()).getBytes()))
                .build();

            emitter.sendAndAwait(Message.of(json).addMetadata(metadata));

        } catch (JsonProcessingException ex) {
            throw new RuntimeException("Falha ao serializar evento: " + domainEvent, ex);
        }
    }
}
```

---

### 9.3 Consumidor de eventos — idempotência

O consumidor **deve ser idempotente**: processar o mesmo evento duas vezes  
não deve produzir efeito duplo (Kafka garante at-least-once por padrão).

```java
// infra/WorkspaceKafkaConsumer.java (dentro da feature notification)
@ApplicationScoped
public class WorkspaceEventConsumer {

    @Inject NotificationCommandHandler notificationHandler;
    @Inject ProcessedEventRepository   processedEvents;
    @Inject ObjectMapper               objectMapper;

    @Incoming("workspace-events-in")
    @Transactional
    public CompletionStage<Void> consume(Message<String> message) {
        try {
            var envelope = objectMapper.readValue(
                message.getPayload(),
                new TypeReference<EventEnvelope<JsonNode>>() {}
            );

            // Idempotência: verificar se evento já foi processado
            if (processedEvents.exists(envelope.envelopeId())) {
                Log.infof("Evento %s já processado — ignorando", envelope.envelopeId());
                return message.ack();
            }

            // Despachar para o handler correto
            dispatchEvent(envelope);

            // Marcar como processado (dentro da mesma transação)
            processedEvents.markProcessed(envelope.envelopeId(),
                                          envelope.eventType(),
                                          Instant.now());

            return message.ack();

        } catch (JsonProcessingException ex) {
            Log.errorf("Falha ao deserializar evento: %s", ex.getMessage());
            return message.nack(ex);    // → DLQ
        } catch (Exception ex) {
            Log.errorf("Falha ao processar evento: %s", ex.getMessage());
            return message.nack(ex);    // → DLQ com retry
        }
    }

    private void dispatchEvent(EventEnvelope<JsonNode> envelope) {
        switch (envelope.eventType()) {
            case "WorkspaceCreated" -> {
                var event = objectMapper.convertValue(
                    envelope.payload(), WorkspaceCreated.class);
                notificationHandler.handle(new SendWelcomeNotificationCommand(
                    event.ownerId(), event.workspaceName()));
            }
            case "MemberInvited" -> {
                var event = objectMapper.convertValue(
                    envelope.payload(), MemberInvited.class);
                notificationHandler.handle(new SendInviteNotificationCommand(
                    event.memberId(), event.aggregateId()));
            }
            default -> Log.debugf("Evento não tratado: %s", envelope.eventType());
        }
    }
}

// Tabela de idempotência
@ApplicationScoped
public class ProcessedEventRepository {

    @Inject EntityManager em;

    public boolean exists(UUID envelopeId) {
        return em.createQuery(
            "SELECT COUNT(p) FROM ProcessedEvent p WHERE p.envelopeId = :id",
            Long.class)
            .setParameter("id", envelopeId)
            .getSingleResult() > 0;
    }

    public void markProcessed(UUID envelopeId, String eventType, Instant processedAt) {
        var p = new ProcessedEventJpaEntity();
        p.envelopeId  = envelopeId;
        p.eventType   = eventType;
        p.processedAt = processedAt;
        em.persist(p);
    }
}
```

---

### 9.4 Dead Letter Queue e retry policy

```java
// Configuração de retry com backoff
@Incoming("workspace-events-in")
@Blocking                          // executa em thread pool separado
@Retry(maxRetries = 3,
       delay = 1000,
       delayUnit = ChronoUnit.MILLIS,
       jitter = 200,
       abortOn = {JsonProcessingException.class})  // não retry em desserialização
public CompletionStage<Void> consume(Message<String> message) { ... }

// Consumer da DLQ — para monitoramento e reprocessamento manual
@Incoming("workspace-events-dlq")
public void consumeDlq(Message<String> message) {
    Log.errorf("Evento na DLQ: headers=%s payload=%s",
        message.getMetadata(), message.getPayload());
    // Alertar equipe, persistir para auditoria, etc.
    message.ack();
}
```

---

---

## Capítulo 10 — Pipeline Cross-Cutting {#cap10}

### 10.1 JWT + RBAC com `@RolesAllowed`

```java
// pipeline/auth/AuthenticationFilter.java
@Provider
@Priority(Priorities.AUTHENTICATION)
public class AuthenticationFilter implements ContainerRequestFilter {

    @Inject JsonWebToken jwt;

    @Override
    public void filter(ContainerRequestContext ctx) {
        // Quarkus OIDC já valida o JWT automaticamente
        // Aqui podemos enriquecer o contexto com dados custom
        if (jwt != null && jwt.getSubject() != null) {
            MDC.put("userId",        jwt.getSubject());
            MDC.put("correlationId", extractOrGenerate(ctx));
        }
    }

    private String extractOrGenerate(ContainerRequestContext ctx) {
        var existing = ctx.getHeaderString("X-Correlation-Id");
        return (existing != null) ? existing : UUID.randomUUID().toString();
    }
}

// Resource com RBAC granular
@Path("/workspaces")
public class WorkspaceResource {

    @Inject JsonWebToken jwt;

    @POST
    @RolesAllowed("workspace:write")           // role do Keycloak
    public Response create(@Valid CreateWorkspaceRequest req) { ... }

    @DELETE
    @Path("/{id}")
    @RolesAllowed("workspace:admin")
    public Response archive(@PathParam("id") UUID id) { ... }

    @GET
    @RolesAllowed({"workspace:read", "workspace:write", "workspace:admin"})
    public List<WorkspaceSummary> list() { ... }
}
```

---

### 10.2 CDI Interceptors para auditoria de eventos

```java
// pipeline/audit/Auditable.java — annotation
@InterceptorBinding
@Target({ElementType.TYPE, ElementType.METHOD})
@Retention(RetentionPolicy.RUNTIME)
public @interface Auditable {
    String action() default "";
}

// pipeline/audit/AuditInterceptor.java
@Auditable
@Interceptor
@Priority(Interceptor.Priority.APPLICATION)
public class AuditInterceptor {

    @Inject AuditRepository auditRepo;
    @Inject JsonWebToken    jwt;

    @AroundInvoke
    Object intercept(InvocationContext ctx) throws Exception {
        var action    = resolveAction(ctx);
        var userId    = jwt != null ? jwt.getSubject() : "anonymous";
        var startedAt = Instant.now();

        try {
            var result = ctx.proceed();
            auditRepo.record(new AuditEntry(action, userId, "SUCCESS",
                                            startedAt, Instant.now()));
            return result;
        } catch (Exception ex) {
            auditRepo.record(new AuditEntry(action, userId, "FAILURE: " + ex.getMessage(),
                                            startedAt, Instant.now()));
            throw ex;
        }
    }

    private String resolveAction(InvocationContext ctx) {
        var ann = ctx.getMethod().getAnnotation(Auditable.class);
        if (ann != null && !ann.action().isBlank()) return ann.action();
        return ctx.getTarget().getClass().getSimpleName() + "." + ctx.getMethod().getName();
    }
}

// Uso no CommandHandler
@ApplicationScoped
public class WorkspaceCommandHandler {

    @Auditable(action = "workspace.create")
    @Transactional
    public WorkspaceResponse handle(CreateWorkspaceCommand cmd) { ... }
}
```

---

### 10.3 OpenTelemetry — tracing de comandos

```java
// pipeline/observability/TracingCommandHandler.java
// Quarkus injeta automaticamente spans via quarkus-opentelemetry
// Para spans customizados:

@ApplicationScoped
public class WorkspaceCommandHandler {

    @Inject io.opentelemetry.api.trace.Tracer tracer;

    @WithSpan("workspace.create")  // cria span automaticamente
    @Transactional
    public WorkspaceResponse handle(CreateWorkspaceCommand cmd) {
        // Adicionar atributos ao span atual
        var span = io.opentelemetry.api.trace.Span.current();
        span.setAttribute("workspace.name", cmd.name());
        span.setAttribute("workspace.owner", cmd.ownerId().value());

        var workspace = Workspace.create(cmd.workspaceId(), cmd.name(),
                                         cmd.description(), cmd.ownerId(), cmd.planType());
        repository.save(workspace);
        publishAndClear(workspace);

        span.setAttribute("workspace.id", workspace.id().toString());
        return mapper.toResponse(workspace);
    }
}
```

---

### 10.4 Micrometer — métricas por feature

```java
// pipeline/metrics/CommandMetricsInterceptor.java
@ApplicationScoped
public class CommandMetricsService {

    @Inject MeterRegistry registry;

    // Contador por tipo de command
    public void recordCommand(String commandType, String status, Duration duration) {
        registry.counter("app.commands.total",
            Tags.of("type", commandType, "status", status))
            .increment();

        registry.timer("app.commands.duration",
            Tags.of("type", commandType))
            .record(duration);
    }

    // Contador de eventos publicados
    public void recordEventPublished(String eventType) {
        registry.counter("app.domain.events.published",
            Tags.of("type", eventType))
            .increment();
    }

    // Gauge: workspaces ativos
    public void registerActiveWorkspacesGauge(Supplier<Long> countSupplier) {
        Gauge.builder("app.workspaces.active", countSupplier, Supplier::get)
             .description("Número de workspaces ativos")
             .register(registry);
    }
}

// Uso no CommandHandler com @Timed da Micrometer
@ApplicationScoped
public class WorkspaceCommandHandler {

    @Timed(value = "workspace.command.create",
           description = "Tempo de execução do CreateWorkspace",
           percentiles = {0.5, 0.95, 0.99})
    @Transactional
    public WorkspaceResponse handle(CreateWorkspaceCommand cmd) { ... }
}
```

---

---

## Capítulo 11 — Testes: Estratégia por Camada {#cap11}

### 11.1 Testes de Aggregate (unitário puro)

```java
// Sem CDI, sem banco, sem Quarkus — roda em milissegundos
class WorkspaceTest {

    @Test
    void deve_criar_workspace_e_registrar_evento() {
        var id      = WorkspaceId.generate();
        var ownerId = UserId.of("user-1");

        var workspace = Workspace.create(id, "Meu Workspace", "desc", ownerId, PlanType.FREE);

        assertThat(workspace.name()).isEqualTo("Meu Workspace");
        assertThat(workspace.status()).isEqualTo(WorkspaceStatus.ACTIVE);

        var events = workspace.pullEvents();
        assertThat(events).hasSize(1);
        assertThat(events.get(0)).isInstanceOf(WorkspaceCreated.class);

        var created = (WorkspaceCreated) events.get(0);
        assertThat(created.workspaceName()).isEqualTo("Meu Workspace");
        assertThat(created.ownerId()).isEqualTo(ownerId.value());
    }

    @Test
    void deve_rejeitar_nome_em_branco() {
        assertThatThrownBy(() ->
            Workspace.create(WorkspaceId.generate(), " ", "desc",
                             UserId.of("u1"), PlanType.FREE))
            .isInstanceOf(DomainException.class)
            .hasMessageContaining("vazio");
    }

    @Test
    void deve_convidar_membro_e_registrar_evento() {
        var workspace = criarWorkspace();
        var memberId  = UserId.of("user-99");

        workspace.inviteMember(memberId, MemberRole.EDITOR);

        assertThat(workspace.members()).hasSize(1);
        var event = (MemberInvited) workspace.pullEvents().getLast();
        assertThat(event.memberId()).isEqualTo(memberId.value());
        assertThat(event.role()).isEqualTo(MemberRole.EDITOR);
    }

    @Test
    void deve_respeitar_limite_de_membros_do_plano_free() {
        var workspace = criarWorkspace();   // FREE — máx 3 membros

        workspace.inviteMember(UserId.of("u1"), MemberRole.VIEWER);
        workspace.inviteMember(UserId.of("u2"), MemberRole.VIEWER);
        workspace.inviteMember(UserId.of("u3"), MemberRole.VIEWER);

        assertThatThrownBy(() ->
            workspace.inviteMember(UserId.of("u4"), MemberRole.VIEWER))
            .isInstanceOf(DomainException.class)
            .hasMessageContaining("Limite");
    }

    @Test
    void deve_limpar_eventos_apos_pull() {
        var workspace = criarWorkspace();
        workspace.pullEvents();   // limpa WorkspaceCreated

        workspace.inviteMember(UserId.of("u1"), MemberRole.VIEWER);
        var events = workspace.pullEvents();

        assertThat(events).hasSize(1);   // só MemberInvited
    }

    private Workspace criarWorkspace() {
        var ws = Workspace.create(WorkspaceId.generate(), "Test WS", "desc",
                                   UserId.of("owner-1"), PlanType.FREE);
        ws.pullEvents();  // limpar eventos de criação
        return ws;
    }
}
```

---

### 11.2 Testes de CommandHandler com mock de repositório

```java
// Usando Mockito — sem CDI container
@ExtendWith(MockitoExtension.class)
class WorkspaceCommandHandlerTest {

    @Mock WorkspaceRepository     repository;
    @Mock WorkspaceEventPublisher publisher;
    @Spy  WorkspaceMapper         mapper = Mappers.getMapper(WorkspaceMapper.class);

    @InjectMocks WorkspaceCommandHandler handler;

    @Test
    void deve_criar_workspace_e_publicar_evento() {
        var cmd = new CreateWorkspaceCommand(
            WorkspaceId.generate(), "Workspace X", "desc",
            UserId.of("owner-1"), PlanType.PRO
        );

        var response = handler.handle(cmd);

        assertThat(response.name()).isEqualTo("Workspace X");

        // Verifica que repositório foi chamado
        var captor = ArgumentCaptor.forClass(Workspace.class);
        verify(repository).save(captor.capture());
        assertThat(captor.getValue().name()).isEqualTo("Workspace X");

        // Verifica que evento foi publicado
        var eventCaptor = ArgumentCaptor.forClass(DomainEvent.class);
        verify(publisher).publish(eventCaptor.capture());
        assertThat(eventCaptor.getValue()).isInstanceOf(WorkspaceCreated.class);
    }

    @Test
    void deve_lancar_excecao_se_nome_duplicado() {
        var cmd = new CreateWorkspaceCommand(
            WorkspaceId.generate(), "Existente", "desc",
            UserId.of("owner-1"), PlanType.FREE
        );

        // Simula workspace existente com mesmo nome
        when(repository.findByName("Existente"))
            .thenReturn(Optional.of(mock(Workspace.class)));

        assertThatThrownBy(() -> handler.handle(cmd))
            .isInstanceOf(DuplicateWorkspaceException.class);

        verify(repository, never()).save(any());
        verify(publisher, never()).publish(any());
    }
}
```

---

### 11.3 `@QuarkusTest` — testes de integração do Resource

```java
@QuarkusTest
@TestHTTPEndpoint(WorkspaceResource.class)
class WorkspaceResourceTest {

    @InjectMock WorkspaceCommandHandler commandHandler;
    @InjectMock WorkspaceQueryService   queryService;

    @Test
    @TestSecurity(user = "user-1", roles = "workspace:write")
    void deve_criar_workspace_e_retornar_201() {
        var response = new WorkspaceResponse(
            UUID.randomUUID(), "Novo WS", "desc", "ACTIVE", "user-1",
            List.of(), Instant.now()
        );
        when(commandHandler.handle(any(CreateWorkspaceCommand.class)))
            .thenReturn(response);

        given()
            .contentType(ContentType.JSON)
            .body("""
                {
                  "name": "Novo WS",
                  "description": "desc",
                  "planType": "FREE"
                }
                """)
        .when()
            .post()
        .then()
            .statusCode(201)
            .header("Location", containsString("/workspaces/"))
            .body("name", equalTo("Novo WS"))
            .body("status", equalTo("ACTIVE"));
    }

    @Test
    @TestSecurity(user = "user-1", roles = "workspace:write")
    void deve_retornar_422_para_nome_em_branco() {
        given()
            .contentType(ContentType.JSON)
            .body("""{"name": "", "planType": "FREE"}""")
        .when()
            .post()
        .then()
            .statusCode(422);
    }

    @Test
    void deve_retornar_401_sem_autenticacao() {
        given()
            .contentType(ContentType.JSON)
            .body("""{"name": "WS", "planType": "FREE"}""")
        .when()
            .post()
        .then()
            .statusCode(401);
    }
}
```

---

### 11.4 Testes de integração com banco real (`@QuarkusTest` + Testcontainers)

```java
@QuarkusTest
@QuarkusTestResource(PostgreSQLResource.class)   // Testcontainers
class WorkspaceRepositoryTest {

    @Inject WorkspaceRepository repository;

    @Test
    @Transactional
    void deve_persistir_e_recuperar_workspace() {
        var id        = WorkspaceId.generate();
        var workspace = Workspace.create(id, "Test Repo WS", "desc",
                                          UserId.of("owner-1"), PlanType.PRO);
        workspace.pullEvents();  // limpar eventos

        repository.save(workspace);

        var found = repository.findById(id);
        assertThat(found).isPresent();
        assertThat(found.get().name()).isEqualTo("Test Repo WS");
        assertThat(found.get().planType()).isEqualTo(PlanType.PRO);
    }

    @Test
    @Transactional
    void deve_persistir_membros_do_workspace() {
        var workspace = criarWorkspacePersistido();
        workspace.inviteMember(UserId.of("member-1"), MemberRole.EDITOR);
        workspace.pullEvents();
        repository.save(workspace);

        var found = repository.findById(workspace.id()).orElseThrow();
        assertThat(found.members()).hasSize(1);
        assertThat(found.members().get(0).userId()).isEqualTo(UserId.of("member-1"));
    }
}
```

---

---

## Capítulo 12 — Receitas Rápidas: Padrões Recorrentes {#cap12}

### 12.1 Criar nova feature do zero (checklist)

```
Checklist para nova feature (ex: "project")
─────────────────────────────────────────────
□ 1. entity/
     □ Project.java            (Aggregate Root)
     □ ProjectId.java          (Value Object — record)
     □ ProjectStatus.java      (enum)
     □ ProjectRepository.java  (interface — port puro)

□ 2. events/
     □ ProjectDomainEvent.java (sealed interface)
     □ ProjectCreated.java     (record)
     □ ProjectEventPublisher.java

□ 3. control/
     □ command/CreateProjectCommand.java  (record)
     □ ProjectCommandHandler.java
     □ ProjectQueryService.java

□ 4. boundary/
     □ dto/CreateProjectRequest.java  (record + @Valid)
     □ dto/ProjectResponse.java       (record)
     □ mapper/ProjectMapper.java      (MapStruct)
     □ ProjectResource.java           (@Path)
     □ exception/ProjectExceptionMapper.java

□ 5. infra/
     □ ProjectJpaEntity.java
     □ ProjectRepositoryImpl.java
     □ ProjectKafkaConsumer.java (se consumir eventos externos)

□ 6. resources/db/migration/
     □ Vn__create_projects.sql

□ 7. Testes
     □ ProjectTest.java               (unitário — Aggregate)
     □ ProjectCommandHandlerTest.java (unitário — mock)
     □ ProjectResourceTest.java       (@QuarkusTest)
     □ ProjectRepositoryTest.java     (integração — Testcontainers)
```

---

### 12.2 Evento que dispara efeito em outra feature

```
Padrão: workspace/ publica WorkspaceCreated
        notification/ consome e envia e-mail de boas-vindas
```

```java
// Feature notification — observer CDI in-process
@ApplicationScoped
public class WorkspaceCreatedListener {

    @Inject NotificationCommandHandler handler;

    // Chamado pelo CDI quando workspace/ publica o evento
    @Observes
    void on(WorkspaceCreated event) {
        handler.handle(new SendWelcomeEmailCommand(
            event.ownerId(),
            event.workspaceName()
        ));
    }
}

// Feature notification — consumer Kafka inter-processo
@ApplicationScoped
public class WorkspaceEventKafkaConsumer {

    @Inject NotificationCommandHandler handler;

    @Incoming("workspace-events-in")
    @Transactional
    public void consume(WorkspaceCreated event) {
        // SmallRye desserializa automaticamente se tipo registrado
        handler.handle(new SendWelcomeEmailCommand(
            event.ownerId(),
            event.workspaceName()
        ));
    }
}
```

---

### 12.3 Saga simples com compensação

Para operações que envolvem múltiplos aggregates, use uma Saga com  
passos compensatórios explícitos:

```java
// Saga: criar workspace + provisionar storage + notificar owner
@ApplicationScoped
public class CreateWorkspaceSaga {

    @Inject WorkspaceCommandHandler  workspaceHandler;
    @Inject StorageCommandHandler    storageHandler;
    @Inject NotificationCommandHandler notifHandler;

    @Transactional(TxType.REQUIRED)
    public WorkspaceResponse execute(CreateWorkspaceCommand cmd) {
        WorkspaceResponse workspace = null;
        boolean storageProvisioned  = false;

        try {
            // Passo 1: criar workspace
            workspace = workspaceHandler.handle(cmd);

            // Passo 2: provisionar storage
            storageHandler.handle(new ProvisionStorageCommand(
                WorkspaceId.of(workspace.id()),
                cmd.planType().storageQuotaGB()
            ));
            storageProvisioned = true;

            // Passo 3: notificar (não crítico — falha não cancela a saga)
            try {
                notifHandler.handle(new SendWelcomeEmailCommand(
                    cmd.ownerId().value(), workspace.name()));
            } catch (Exception ex) {
                Log.warnf("Falha ao enviar e-mail de boas-vindas: %s", ex.getMessage());
                // Não relança — notificação não é crítica
            }

            return workspace;

        } catch (Exception ex) {
            // Compensação: desfazer em ordem inversa
            if (storageProvisioned && workspace != null) {
                try {
                    storageHandler.handle(new ReleaseStorageCommand(
                        WorkspaceId.of(workspace.id())));
                } catch (Exception compensationEx) {
                    Log.errorf("Falha na compensação do storage: %s", compensationEx.getMessage());
                }
            }
            throw ex;  // re-lança a exceção original
        }
    }
}
```

---

### 12.4 Projeção read-only via evento

Para casos de CQRS leve — manter uma tabela de leitura desnormalizada  
atualizada a partir de eventos de domínio:

```java
// infra/WorkspaceReadModelProjector.java
@ApplicationScoped
public class WorkspaceReadModelProjector {

    @Inject EntityManager em;

    // Atualiza read model quando workspace é criado
    @Observes
    @Transactional
    void on(WorkspaceCreated event) {
        var readModel = new WorkspaceReadModelJpaEntity();
        readModel.id            = UUID.fromString(event.aggregateId());
        readModel.name          = event.workspaceName();
        readModel.ownerName     = event.ownerId();   // join com users depois
        readModel.memberCount   = 0;
        readModel.status        = "ACTIVE";
        readModel.createdAt     = event.occurredAt();
        em.persist(readModel);
    }

    // Atualiza contador de membros
    @Observes
    @Transactional
    void on(MemberInvited event) {
        em.createQuery("""
            UPDATE WorkspaceReadModelJpaEntity r
            SET r.memberCount = r.memberCount + 1
            WHERE r.id = :id
            """)
            .setParameter("id", UUID.fromString(event.aggregateId()))
            .executeUpdate();
    }

    @Observes
    @Transactional
    void on(WorkspaceArchived event) {
        em.createQuery("""
            UPDATE WorkspaceReadModelJpaEntity r
            SET r.status = 'ARCHIVED'
            WHERE r.id = :id
            """)
            .setParameter("id", UUID.fromString(event.aggregateId()))
            .executeUpdate();
    }
}

// Read model — tabela desnormalizada para queries rápidas
@Entity
@Table(name = "workspace_read_model")
public class WorkspaceReadModelJpaEntity {
    @Id public UUID   id;
    public String     name;
    public String     ownerName;
    public int        memberCount;
    public String     status;
    public Instant    createdAt;
}

// Query service que lê do read model (não do Aggregate)
@ApplicationScoped
public class WorkspaceDashboardQueryService {

    @Inject EntityManager em;

    public List<WorkspaceSummary> listForDashboard(int page, int size) {
        return em.createQuery("""
            SELECT new com.myapp.features.workspace.boundary.dto.WorkspaceSummary(
                r.id, r.name, r.status, r.memberCount)
            FROM WorkspaceReadModelJpaEntity r
            WHERE r.status = 'ACTIVE'
            ORDER BY r.createdAt DESC
            """, WorkspaceSummary.class)
            .setFirstResult(page * size)
            .setMaxResults(size)
            .getResultList();
    }
}
```

---

---

## Apêndice A — Dependências Gradle (build.gradle.kts)

```kotlin
plugins {
    id("io.quarkus") version "3.8.0"
}

dependencies {
    // Core
    implementation(enforcedPlatform("io.quarkus.platform:quarkus-bom:3.8.0"))
    implementation("io.quarkus:quarkus-resteasy-reactive-jackson")
    implementation("io.quarkus:quarkus-hibernate-validator")

    // Persistência
    implementation("io.quarkus:quarkus-hibernate-orm-panache")
    implementation("io.quarkus:quarkus-jdbc-postgresql")
    implementation("io.quarkus:quarkus-flyway")

    // Kafka / Messaging
    implementation("io.quarkus:quarkus-smallrye-reactive-messaging-kafka")

    // Segurança
    implementation("io.quarkus:quarkus-oidc")
    implementation("io.quarkus:quarkus-smallrye-jwt")

    // Observabilidade
    implementation("io.quarkus:quarkus-opentelemetry")
    implementation("io.quarkus:quarkus-micrometer-registry-prometheus")

    // Mapeamento
    implementation("org.mapstruct:mapstruct:1.5.5.Final")
    annotationProcessor("org.mapstruct:mapstruct-processor:1.5.5.Final")

    // Testes
    testImplementation("io.quarkus:quarkus-junit5")
    testImplementation("io.quarkus:quarkus-junit5-mockito")
    testImplementation("io.rest-assured:rest-assured")
    testImplementation("io.quarkus:quarkus-test-security")
    testImplementation("org.testcontainers:postgresql")
    testImplementation("com.tngtech.archunit:archunit-junit5:1.2.1")
}

java {
    sourceCompatibility = JavaVersion.VERSION_21
    targetCompatibility = JavaVersion.VERSION_21
}
```

---

## Apêndice B — Diagrama de Fluxo Completo

```
HTTP Request
     │
     ▼
WorkspaceResource          (Boundary — valida DTO, extrai contexto)
     │  CreateWorkspaceRequest → CreateWorkspaceCommand
     ▼
WorkspaceCommandHandler    (Control — orquestra, sem regra de negócio)
     │
     ├─► WorkspaceRepository.findByName()   (checa unicidade)
     │
     ├─► Workspace.create()                 (Entity — regra de negócio)
     │        └─ raise(WorkspaceCreated)    (registra evento interno)
     │
     ├─► WorkspaceRepository.save()         (persiste Aggregate)
     │        └─ OutboxEntry.persist()      (persiste evento no outbox)
     │
     └─► workspace.pullEvents()
              └─► WorkspaceEventPublisher.publish(WorkspaceCreated)
                       │
                       ├─► CDI Event.fire()             (in-process)
                       │       └─► WorkspaceCreatedListener.on()
                       │                └─► NotificationCommandHandler
                       │
                       └─► Kafka MutinyEmitter.send()   (inter-processo)
                               └─► Debezium CDC / Outbox Poll
                                       └─► workspace.events topic
```

---

*Guia gerado com Java 21 · Quarkus 3.8 · SmallRye Reactive Messaging · Hibernate ORM Panache*
