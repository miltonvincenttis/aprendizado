# Monorepo — SaaS Gestão · Arquitetura BCE/DDE

> **Stack:** Quarkus (Server) · React + Fluent2 (Web) · Flutter (Mobile)  
> **Padrões:** OOSE/BCE (Boundary–Control–Entity) · DDD Events (DDE) · Feature-first

---

## Visão Geral

```
my-saas-app/
├── pnpm-workspace.yaml
├── turbo.json
├── package.json
│
├── server/            # Quarkus — API REST + Kafka
├── clients/
│   ├── web/           # React + Fluent2
│   └── mobile/        # Flutter
├── packages/          # Contratos compartilhados
└── infra/             # Docker, K8s, Terraform
```

---

## Server — Quarkus / BCE + DDE

```
server/
├── build.gradle.kts
└── src/main/
    │
    ├── pipeline/                        # Cross-cutting concerns
    │   ├── auth/                        # Filtro JWT, RBAC (CDI Interceptors)
    │   ├── security/                    # CORS, rate-limit, CSRF
    │   ├── metrics/                     # Micrometer + Prometheus
    │   └── observability/               # OpenTelemetry, tracing distribuído
    │
    ├── features/                        # Raiz de navegação = domínio de negócio
    │   │
    │   ├── workspace/                   # Feature: gestão de workspaces
    │   │   ├── boundary/                # B — BCE: borda do sistema
    │   │   │   ├── WorkspaceResource.java       # Endpoint REST (@Path)
    │   │   │   ├── WorkspaceDto.java             # Request/Response DTOs
    │   │   │   └── WorkspaceMapper.java          # DTO ↔ Entity (MapStruct)
    │   │   │
    │   │   ├── control/                 # C — BCE: orquestra use cases
    │   │   │   ├── WorkspaceController.java      # Coordena fluxo, sem regra de negócio
    │   │   │   └── WorkspaceCommandHandler.java  # Processa commands (DDE)
    │   │   │
    │   │   ├── entity/                  # E — BCE: núcleo do domínio
    │   │   │   ├── Workspace.java               # Aggregate root
    │   │   │   ├── WorkspaceMember.java          # Value object
    │   │   │   └── WorkspaceRepository.java      # Porta (interface) — sem infra
    │   │   │
    │   │   ├── events/                  # DDE: eventos de domínio (1ª classe)
    │   │   │   ├── WorkspaceCreated.java
    │   │   │   ├── MemberInvited.java
    │   │   │   └── WorkspaceEventPublisher.java  # Publica no Kafka
    │   │   │
    │   │   └── infra/                   # Adapters (fora do domínio)
    │   │       ├── WorkspaceRepositoryImpl.java  # Implementação Panache/JPA
    │   │       └── WorkspaceKafkaConsumer.java   # Consumidor de eventos
    │   │
    │   ├── billing/                     # Feature: cobrança / planos
    │   │   ├── boundary/
    │   │   │   ├── BillingResource.java
    │   │   │   ├── BillingDto.java
    │   │   │   └── BillingMapper.java
    │   │   ├── control/
    │   │   │   ├── BillingController.java
    │   │   │   └── BillingCommandHandler.java
    │   │   ├── entity/
    │   │   │   ├── Subscription.java            # Aggregate root
    │   │   │   ├── Plan.java                    # Value object
    │   │   │   └── SubscriptionRepository.java
    │   │   ├── events/
    │   │   │   ├── SubscriptionActivated.java
    │   │   │   ├── SubscriptionCancelled.java
    │   │   │   └── BillingEventPublisher.java
    │   │   └── infra/
    │   │       ├── SubscriptionRepositoryImpl.java
    │   │       └── BillingKafkaConsumer.java
    │   │
    │   ├── user/                        # Feature: usuários / perfis
    │   │   ├── boundary/
    │   │   │   ├── UserResource.java
    │   │   │   ├── UserDto.java
    │   │   │   └── UserMapper.java
    │   │   ├── control/
    │   │   │   ├── UserController.java
    │   │   │   └── UserCommandHandler.java
    │   │   ├── entity/
    │   │   │   ├── User.java                    # Aggregate root
    │   │   │   ├── UserProfile.java             # Value object
    │   │   │   └── UserRepository.java
    │   │   ├── events/
    │   │   │   ├── UserRegistered.java
    │   │   │   ├── UserProfileUpdated.java
    │   │   │   └── UserEventPublisher.java
    │   │   └── infra/
    │   │       ├── UserRepositoryImpl.java
    │   │       └── UserKafkaConsumer.java
    │   │
    │   └── notification/                # Feature: notificações
    │       ├── boundary/
    │       │   ├── NotificationResource.java
    │       │   ├── NotificationDto.java
    │       │   └── NotificationMapper.java
    │       ├── control/
    │       │   ├── NotificationController.java
    │       │   └── NotificationCommandHandler.java
    │       ├── entity/
    │       │   ├── Notification.java            # Aggregate root
    │       │   ├── NotificationChannel.java     # Value object (EMAIL, PUSH, SMS)
    │       │   └── NotificationRepository.java
    │       ├── events/
    │       │   ├── NotificationSent.java
    │       │   └── NotificationEventPublisher.java
    │       └── infra/
    │           ├── NotificationRepositoryImpl.java
    │           └── NotificationKafkaConsumer.java  # Consome WorkspaceCreated, etc.
    │
    └── infra/                           # Infra global do server
        ├── db/                          # Migrations Flyway
        │   ├── V1__create_workspaces.sql
        │   ├── V2__create_users.sql
        │   └── V3__create_notifications.sql
        ├── kafka/                       # Configuração producers/consumers
        │   └── KafkaConfig.java
        └── config/                      # application.properties, secrets
            ├── application.properties
            └── application-prod.properties
```

---

## Clients — Canais

### Web — React + Fluent2

```
clients/web/
├── package.json
├── vite.config.ts
└── src/
    │
    ├── features/                        # Espelha as features do server
    │   │
    │   ├── workspace/
    │   │   ├── pages/                   # Rotas React (WorkspacePage.tsx, etc.)
    │   │   ├── components/              # Componentes Fluent2 da feature
    │   │   ├── hooks/                   # useWorkspace.ts, useWorkspaceMembers.ts
    │   │   └── api/                     # workspaceApi.ts — cliente REST tipado
    │   │
    │   ├── billing/
    │   │   ├── pages/
    │   │   ├── components/
    │   │   ├── hooks/
    │   │   └── api/
    │   │
    │   ├── user/
    │   │   ├── pages/
    │   │   ├── components/
    │   │   ├── hooks/
    │   │   └── api/
    │   │
    │   └── notification/
    │       ├── pages/
    │       ├── components/
    │       ├── hooks/
    │       └── api/
    │
    ├── shell/                           # App shell, layout global, navegação
    │   ├── AppShell.tsx
    │   ├── Sidebar.tsx
    │   └── routes.tsx
    │
    └── shared/                          # Utilitários e tokens compartilhados
        ├── http/                        # Axios/Fetch base client, interceptors
        ├── auth/                        # Auth context, token storage
        └── ui/                          # Componentes genéricos, design tokens
```

### Mobile — Flutter

```
clients/mobile/
├── pubspec.yaml
└── lib/
    │
    ├── features/                        # Espelha as features do server
    │   │
    │   ├── workspace/
    │   │   ├── screens/                 # WorkspaceScreen, WorkspaceDetailScreen
    │   │   ├── widgets/                 # WorkspaceCard, MemberList
    │   │   ├── bloc/                    # WorkspaceBloc / Riverpod provider
    │   │   └── repository/              # WorkspaceRepository — cliente REST (Dio)
    │   │
    │   ├── billing/
    │   │   ├── screens/
    │   │   ├── widgets/
    │   │   ├── bloc/
    │   │   └── repository/
    │   │
    │   ├── user/
    │   │   ├── screens/
    │   │   ├── widgets/
    │   │   ├── bloc/
    │   │   └── repository/
    │   │
    │   └── notification/
    │       ├── screens/
    │       ├── widgets/
    │       ├── bloc/
    │       └── repository/
    │
    ├── core/                            # Infraestrutura Flutter
    │   ├── routing/                     # go_router
    │   ├── di/                          # get_it / Riverpod container
    │   ├── theme/                       # ThemeData, tokens
    │   └── network/                     # Dio client, interceptors de auth
    │
    └── shared/                          # Widgets e utilitários reutilizáveis
        ├── widgets/                     # AppButton, AppCard, etc.
        ├── models/                      # Modelos de resposta gerados (OpenAPI)
        └── utils/
```

---

## Pacotes Compartilhados

```
packages/
│
├── api-contracts/                       # Contratos OpenAPI / TypeSpec
│   ├── workspace.yaml                   # Server implementa, Clients geram código
│   ├── billing.yaml
│   ├── user.yaml
│   └── notification.yaml
│
├── event-schemas/                       # Schemas Avro para eventos Kafka
│   ├── workspace-events.avsc
│   ├── billing-events.avsc
│   └── user-events.avsc
│
└── ui-tokens/                           # Design Tokens compartilhados
    └── tokens.json                      # Web e Mobile consomem a mesma fonte
```

---

## Infra / DevOps

```
infra/
├── docker-compose.yml                   # Kafka, Zookeeper, Postgres, Keycloak
├── k8s/                                 # Kubernetes manifests
│   ├── server-deployment.yaml
│   ├── kafka-statefulset.yaml
│   └── ingress.yaml
└── terraform/                           # Cloud provisioning (AWS/GCP)
    ├── main.tf
    ├── variables.tf
    └── modules/
        ├── database/
        ├── kafka/
        └── k8s-cluster/
```

---

## Legenda de Responsabilidades

| Camada | Papel no BCE | Responsabilidade |
|---|---|---|
| `boundary/` | **B** — Boundary | Endpoint REST, DTOs, Mappers. Único ponto de contato com o mundo externo. |
| `control/` | **C** — Control | Orquestra use cases e commands. Sem lógica de negócio. |
| `entity/` | **E** — Entity | Aggregate root, value objects, porta do repositório. Regra de negócio pura. |
| `events/` | DDE | Eventos de domínio tipados. Producer Kafka. Contratos versionados em `packages/event-schemas/`. |
| `infra/` | Adapter | Implementações de repositório (Panache), consumers Kafka. Fora do domínio. |
| `pipeline/` | Cross-cutting | Auth/AuthZ, segurança, métricas, observabilidade. Via CDI Interceptors. |

---

## Princípios da Estrutura

- **Feature-first:** a raiz de navegação é o domínio de negócio, não a camada técnica.
- **BCE explícito:** as subpastas `boundary/`, `control/`, `entity/` tornam o papel de cada classe visível no próprio caminho do arquivo.
- **Eventos como cidadãos de 1ª classe:** `events/` dentro de cada feature, schemas versionados em `packages/event-schemas/`.
- **Espelhamento Client ↔ Server:** mesma estrutura de features nos dois lados — ao trabalhar em uma feature, o desenvolvedor abre a mesma pasta no server e no client.
- **Contratos explícitos:** `packages/api-contracts/` é a fonte de verdade da API REST; clientes geram código a partir dele, evitando dessincronia silenciosa.
- **Infra segregada:** implementações de repositório e consumers Kafka ficam em `infra/` dentro da feature, nunca misturados com o domínio em `entity/`.
