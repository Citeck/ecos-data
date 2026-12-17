# AGENTS.md

This file provides guidance for coding agents working in this repository.

## Project Overview

**ecos-data** is a multi-module Maven project providing SQL-based data persistence and record management for the ECOS (Enterprise Content Operating System) platform.

**Modules:**
- `ecos-data-sql`: Core database-agnostic abstractions, Records DAO, permissions, content management, associations, and background column migrations
- `ecos-data-test`: Shared Records and storage contract test suite (tests added here run automatically against both `ecos-data-sql-pg` and `ecos-data-inmem`)
- `ecos-data-sql-pg`: PostgreSQL implementation (`DbEntityRepoPg`, `DbSchemaDaoPg`, `PgDataServiceFactory`)
- `ecos-data-inmem`: In-memory backend implementation (`InMemEntityRepo`, `InMemSchemaDao`, `InMemDataServiceFactory`)

**Technology:** Kotlin, Maven, PostgreSQL (Testcontainers for PG tests), JDK 21.
Version and dependency versions live in root `pom.xml` (`<revision>` and `<ecos.*.version>` properties).

## Common Commands

### Build
```bash
# Full build
mvn clean install

# Build without tests
mvn clean install -DskipTests

# Build specific module (with reactor dependencies)
mvn -pl ecos-data-sql -am clean install
```

### Testing
```bash
# Run all tests across all modules
mvn test

# Run tests for a specific backend module
mvn -pl ecos-data-inmem test
mvn -pl ecos-data-sql-pg test

# Run a single shared test class (from ecos-data-test) against both PG and in-memory
mvn test -Dtest=DbRecordsAssocQueryTest -Dsurefire.failIfNoSpecifiedTests=false

# Run a single test class against in-memory only (fast feedback)
mvn -pl ecos-data-inmem test -Dtest=DbRecordsAssocQueryTest
```

### Code Quality
```bash
# Run ktlint (Kotlin linter)
mvn ktlint:check

# Auto-format with ktlint
mvn ktlint:format
```

### Version Management
Edit `<revision>` in root `pom.xml` (uses `flatten-maven-plugin`).

## Architecture Overview

### Layered Architecture

```
DbRecordsDao (Records API Layer)
    ↓
DbDataService (Business Logic)
    ↓
DbEntityRepo (Repository Pattern - backend-specific)
    ↓
DbSchemaDao (Schema Management - backend-specific)
    ↓
DbDataSource (JDBC / storage abstraction)
```

### Module Relationship

- **ecos-data-sql**: Database-agnostic interfaces and core logic
  - Defines contracts: `DbEntityRepo`, `DbSchemaDao`, `DbDataServiceFactory`
  - Implements: Records DAO, mutation control attributes, permissions, content management, associations, column migrations, batch task engine
- **ecos-data-test**: Backend-agnostic test suite (`DbRecordsTestBase`, `DataMockFactory`, contract tests) executed by both `ecos-data-sql-pg` and `ecos-data-inmem`
- **ecos-data-sql-pg**: PostgreSQL implementation (`DbEntityRepoPg`, `DbSchemaDaoPg`, `PgDataServiceFactory`)
- **ecos-data-inmem**: In-memory implementation (`InMemEntityRepo`, `InMemSchemaDao`, `InMemDataServiceFactory`)

### Key Design Patterns

1. **Strategy Pattern**: `DbDataServiceFactory` allows pluggable storage backends
2. **Repository Pattern**: `DbEntityRepo` abstracts data access
3. **Context Objects**: `DbTableContext`, `DbRecordsDaoCtx`, `MutationContext`, `MutationComputeContext` bundle related dependencies
4. **Builder Pattern**: Configuration via `DbRecordsDaoConfig`, `DbColumnDef`

### Transaction Management

Uses ThreadLocal-based transactions via `ecos-txn-lib`:

```kotlin
TxnContext.doInTxn(readOnly = true) {
    // Query execution
}
```

## Core Concepts

### DbEntity Data Model

Every record is stored with system columns:
- `id` (BIGSERIAL): Internal row ID
- `__ext_id` (TEXT): External record ID
- `__ref_id` (BIGINT): Global reference ID
- `__upd_version` (BIGINT): Optimistic lock version
- `__created`, `__creator`: Audit creation info
- `__modified`, `__modifier`: Audit modification info
- `__deleted` (BOOLEAN): Soft delete flag
- `__type`, `__workspace`, `__status`, `__name`: Business metadata
- `attributes`: Map of custom column values

### Mutation Control Attributes

Special non-persisted control attributes consumed by `DbRecordsMutateDao` are declared and documented in `DbRecordsControlAtts`:
- `__disableAudit`, `__contentCreated`, `__contentCreator`
- `__disableEvents`
- `__disableCounters`
- `__updateCounterAtt`, `__updateId`, `__updateType`, `__updateWorkspace`, `__updatePermissions`, `__updateCalculatedAtts`
- `__fullAtts`, `__releaseChild`

### Permissions System

Permissions are deeply integrated at every layer:
- `DbPermsComponent`: Interface for permission calculation
- `DbRecordsPermsDao`: Handles permission queries/updates
- `QueryPermsPolicy`: Controls query behavior (`OWN`, `PUBLIC`, `DEFAULT`)
- All queries and mutations automatically enforce permissions based on policy

### Content Management

File attachments handled via `DbContentService`:
- Pluggable storage backends (`EcosContentStorage`)
- Local DB storage or remote system storage, including chunked uploads and range reads
- Linked to records, supports cloning

## Key Files for Navigation

### Core DAO & Services
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/records/DbRecordsDao.kt` - Main records API
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/records/DbRecordsControlAtts.kt` - Mutation control attributes and contracts
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/service/DbDataServiceImpl.kt` - Core data service
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/records/dao/DbRecordsDaoCtx.kt` - DAO context bundle

### Repository & Entity
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/repo/entity/DbEntity.kt` - Entity model
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/repo/DbEntityRepo.kt` - Repository interface

### Backends
- `ecos-data-sql-pg/src/main/java/ru/citeck/ecos/data/sql/pg/DbEntityRepoPg.kt` - PostgreSQL query generation
- `ecos-data-sql-pg/src/main/java/ru/citeck/ecos/data/sql/pg/DbSchemaDaoPg.kt` - PostgreSQL schema operations
- `ecos-data-sql-pg/src/main/java/ru/citeck/ecos/data/sql/pg/PgDataServiceFactory.kt` - PostgreSQL setup & converters
- `ecos-data-inmem/src/main/java/ru/citeck/ecos/data/sql/inmem/InMemEntityRepo.kt` - In-memory query engine
- `ecos-data-inmem/src/main/java/ru/citeck/ecos/data/sql/inmem/InMemSchemaDao.kt` - In-memory schema operations
- `ecos-data-inmem/src/main/java/ru/citeck/ecos/data/sql/inmem/InMemDataServiceFactory.kt` - In-memory setup

### Sub-DAOs (`ecos-data-sql/.../records/dao/`)
- `atts/DbRecordsAttsDao.kt`, `atts/DbRecord.kt` - Attribute retrieval & record view
- `mutate/DbRecordsMutateDao.kt`, `mutate/MutationComputeContext.kt`, `mutate/MutLocalRecForLocalId.kt`, `mutate/RecMutAssocHandler.kt` - Insert/update logic, computed attributes & associations
- `query/DbRecordsQueryDao.kt` - Query execution
- `delete/DbRecordsDeleteDao.kt` - Delete operations
- `content/DbRecordsContentDao.kt` - File attachments
- `perms/DbRecordsPermsDao.kt` - Permissions

### Schema, Migrations & Types
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/schema/DbSchemaDao.kt` - Schema interface
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/migration/column/` - Background column type/multiplicity migrations
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/type/DbTypesConverter.kt` - Type conversion
- `ecos-data-sql/src/main/java/ru/citeck/ecos/data/sql/dto/DbColumnDef.kt` - Column definitions

### Testing
- `ecos-data-test/src/main/java/ru/citeck/ecos/data/sql/test/records/DbRecordsTestBase.kt` - Base class for shared Records tests
- `ecos-data-test/src/main/java/ru/citeck/ecos/data/sql/test/records/DataMockFactory.kt` - Test harness & mocks

## Development Guidelines

### Writing Tests

Place new Records/DAO tests in `ecos-data-test` extending `DbRecordsTestBase` so they run automatically on both PostgreSQL (`ecos-data-sql-pg`) and in-memory (`ecos-data-inmem`). Put backend-specific tests inside `ecos-data-sql-pg/src/test` or `ecos-data-inmem/src/test`.

### Adding a New Database Backend

1. Create module `ecos-data-sql-<db>` with dependency on `ecos-data-sql`
2. Implement `DbEntityRepo` for query generation (see `DbEntityRepoPg`)
3. Implement `DbSchemaDao` for schema operations (see `DbSchemaDaoPg`)
4. Create `DbDataServiceFactory` to register type converters
5. Wire `DbRecordsTestBackendFactory` via `META-INF/services` so the `ecos-data-test` suite runs against it

### Schema Management

Schema changes are tracked via `DbTableMetaDto` with versioning:
- Tables store schema version in metadata
- Migrations are explicit and versioned
- Use `DbSchemaDao.addColumns()` to extend schema

### Type Conversion

Register custom converters in `DbDataServiceFactory`:

```kotlin
typesConverter.register(CustomType::class) { value ->
    // Convert to DB format
}
```

## Dependencies

### Core ECOS Libraries (versions in root `pom.xml`)
- `ecos-records`: Record management abstraction
- `ecos-commons`: Shared utilities (`MLText`, `ObjectData`, `Json`)
- `ecos-model-lib`: Type system (`TypeInfo`, `AttributeDef`, `ComputedAttsService`)
- `ecos-txn-lib`: Transaction management (`TxnContext`)

### External
- PostgreSQL JDBC Driver (`provided` scope)
- Apache Commons DBCP2 (`test` only)
- Jakarta Transaction API (`test` only)

## Git Workflow

- Default / main branch for PRs: `develop`
- Create feature branches from `develop` and target PRs back to `develop`
- Run `mvn ktlint:check` and relevant tests on both `ecos-data-sql-pg` and `ecos-data-inmem` before finalizing changes
