package ru.citeck.ecos.data.sql.pg.migration

import org.assertj.core.api.Assertions.assertThat
import org.assertj.core.api.Assertions.assertThatThrownBy
import org.junit.jupiter.api.Test
import ru.citeck.ecos.context.lib.ctx.GlobalEcosContext
import ru.citeck.ecos.data.sql.batch.DbBatchTaskEntity
import ru.citeck.ecos.data.sql.columnmeta.DbColumnMetaEntity
import ru.citeck.ecos.data.sql.context.DbDataSourceContext
import ru.citeck.ecos.data.sql.context.DbSchemaContext
import ru.citeck.ecos.data.sql.datasource.DbDataSource
import ru.citeck.ecos.data.sql.datasource.DbDataSourceImpl
import ru.citeck.ecos.data.sql.domain.migration.DbMigrationService
import ru.citeck.ecos.data.sql.pg.PgDataServiceFactory
import ru.citeck.ecos.data.sql.records.assocs.DbAssocBackupEntity
import ru.citeck.ecos.data.sql.records.assocs.DbAssocEntity
import ru.citeck.ecos.data.sql.records.attnames.DbEcosAttributeEntity
import ru.citeck.ecos.data.sql.test.records.RequiresFreshSchema
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.test.commons.EcosWebAppApiMock
import ru.citeck.ecos.test.commons.containers.TestContainers
import ru.citeck.ecos.txn.lib.TxnContext
import ru.citeck.ecos.txn.lib.manager.EcosTxnProps
import ru.citeck.ecos.txn.lib.manager.TransactionManagerImpl
import ru.citeck.ecos.webapp.api.datasource.JdbcDataSource
import java.io.ByteArrayOutputStream
import java.io.PrintStream
import java.sql.Timestamp
import java.time.Instant

/**
 * Upgrade-path tests for [DbMigrationService.runSchemaMigrations] - the first this repository has
 * had for a schema migration (deferred, because nothing existed yet to test an upgrade
 * *into*).
 *
 * Every test here observes whether a [ru.citeck.ecos.data.sql.domain.migration.schema.DbSchemaMigration]
 * actually ran through the one honest, code-owned signal available: `runSchemaMigrations` logs
 * `"Run schema migration: <ClassName> for schema '<schema>'"` at INFO for every migration it runs,
 * so capturing stderr (slf4j-simple, the test binding, writes there by default - the same pattern
 * [ru.citeck.ecos.data.sql.test.records.DbLargeTableMigrationTest] established) and asserting on
 * that line is a real observable, not a guess about internal state.
 *
 * Each test gets its own [TestContainers.getPostgres] key. Today that is belt and braces -
 * `getPostgres(key, "")` only opts out of per-test release when `key == image && image == ""`, so a
 * non-blank key is released (and the container disposed) at the end of every test method anyway -
 * but the fresh-schema test below is an *absence* assertion, and on a database an earlier method
 * already migrated it would pass vacuously (the version would already be
 * [DbSchemaContext.NEW_SCHEMA_VERSION], so `runSchemaMigrations` returns before doing anything).
 * That validity must not hinge on a release-semantics detail of the test framework.
 */
// What is under test here IS schema creation and the upgrade path into it, so a schema the
// record suite already built and cached would make every assertion below vacuous. The class
// happens to use its own container key today and would survive without this, but that is a
// property of the container framework, not a statement of what this test needs.
@RequiresFreshSchema
class DbSchemaMigrationTest {

    companion object {
        /**
         * A real, named schema. The schema name is mandatory - [DbDataSourceContext.getSchemaContext]
         * rejects a blank one - and a named schema is also what makes this test exercise the honest
         * new-schema path: `runSchemaMigrations` asks `isSchemaExists()`, which for a named schema
         * really does answer "no" on a fresh database.
         */
        private const val SCHEMA = "schema_migration_test"
    }

    private fun createDsCtx(containerKey: String): Pair<DbDataSource, DbDataSourceContext> {
        // A transaction manager is required, not decorative: DbSchemaContext registers an
        // onSchemaCreated listener that defers setVersion() through TxnContext.doBeforeCommit, and
        // that call runs the action *inline* when there is no transaction (TxnContext.kt:
        // `getTxnOrNull() ?: return action.invoke()`). Inline means setVersion() re-enters
        // DbSchemaDaoPg.createTableInSync while it is still creating ed_schema_meta, and the second
        // CREATE TABLE fails with "relation already exists". Installing the manager - exactly as
        // ru.citeck.ecos.data.sql.pg.PgUtils does, and as a real webapp always has - defers the hook
        // to commit, which is where it was meant to run.
        val txnManager = TransactionManagerImpl()
        txnManager.init(EcosWebAppApiMock(), EcosTxnProps())
        TxnContext.setManager(txnManager)

        val postgres = TestContainers.getPostgres(containerKey, "")
        val jdbcDataSource = object : JdbcDataSource {
            override fun getKey() = "key"
            override fun getJavaDataSource() = postgres.getDataSource()
            override fun isManaged() = false
        }
        val dataSource = DbDataSourceImpl(jdbcDataSource)
        val dsCtx = DbDataSourceContext(
            dataSource,
            PgDataServiceFactory(),
            DbMigrationService(),
            EcosWebAppApiMock("test"),
            GlobalEcosContext.getContext()
        )
        return dataSource to dsCtx
    }

    private fun captureStderr(action: () -> Unit): String {
        val original = System.err
        val captured = ByteArrayOutputStream()
        System.setErr(PrintStream(captured, true))
        try {
            action()
        } finally {
            System.setErr(original)
        }
        return captured.toString()
    }

    /**
     * A fresh schema is created straight at [DbSchemaContext.NEW_SCHEMA_VERSION] - every system
     * table, `ed_column_meta` included, is created directly through `createTableIfNotExists()`
     * calls inside `runSchemaMigrations`'s `version == 0` branch, which sets the version and
     * *returns before* the `while (version < NEW_SCHEMA_VERSION)` loop that runs the migration
     * list. No [ru.citeck.ecos.data.sql.domain.migration.schema.DbSchemaMigration] is meant to run
     * on a fresh install; this pins that nothing quietly changes that. An absence assertion with no
     * corroborating positive control is worse than no test at all - see
     * [upgradeFrom8To9RecreatesColumnMetaTableAndLogsTheMigrationTest] below for the other half.
     */
    @Test
    fun freshSchemaRunsNoSchemaMigrationTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-fresh")

        val log = captureStderr {
            dsCtx.getSchemaContext(SCHEMA)
        }

        assertThat(log)
            .describedAs(
                "a fresh schema is created straight at NEW_SCHEMA_VERSION - no migration in the " +
                    "list should ever run against it"
            )
            .doesNotContain("Run schema migration:")

        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)
        assertThat(schemaCtx.getVersion())
            .describedAs("the version must still land on NEW_SCHEMA_VERSION even though no migration ran")
            .isEqualTo(DbSchemaContext.NEW_SCHEMA_VERSION)

        val columnMetaTableRef = schemaCtx.getTableRef(DbColumnMetaEntity.TABLE)
        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(columnMetaTableRef))
                .describedAs("ed_column_meta must exist even though it was never reached by a migration")
                .isTrue()
        }

        val batchTaskTableRef = schemaCtx.getTableRef(DbBatchTaskEntity.TABLE)
        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(batchTaskTableRef))
                .describedAs("ed_batch_task must exist on a fresh schema too, created directly and not by a migration")
                .isTrue()
        }

        val assocBackupTableRef = schemaCtx.getTableRef(DbAssocBackupEntity.TABLE)
        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(assocBackupTableRef))
                .describedAs(
                    "ed_associations_backup must exist on a fresh schema too - a migration step " +
                        "alone would never reach it, and the first attribute to leave the " +
                        "association group would have nowhere to put its links"
                )
                .isTrue()
        }
    }

    /**
     * The positive control for [freshSchemaRunsNoSchemaMigrationTest]: without this, "no
     * 'Run schema migration:' line captured" could equally mean the capture itself is broken, and
     * this plan has already been bitten more than once by an assertion that passed for the wrong
     * reason. A schema already at version 9 has its version rolled back to 8 and `ed_column_meta`
     * dropped, reproducing what an installation that predates this plan looks like one version
     * short of it, and `runSchemaMigrations` is asked to bring it forward again - which must both
     * recreate the table and log that it ran `EnsureColumnMetaTableExists`, through the exact same
     * capture mechanism the fresh-schema test relies on.
     */
    @Test
    fun upgradeFrom8To9RecreatesColumnMetaTableAndLogsTheMigrationTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-upgrade")

        // a brand-new schema is created straight at NEW_SCHEMA_VERSION (version == 0's fast path),
        // so it already has ed_column_meta - roll both back to reproduce an 8-to-9 upgrade.
        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)
        val columnMetaTableRef = schemaCtx.getTableRef(DbColumnMetaEntity.TABLE)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                dataSource.updateSchema("DROP TABLE ${columnMetaTableRef.fullName}")
                schemaCtx.setVersion(8)
            }
        }
        schemaCtx.resetColumnsCache()
        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(columnMetaTableRef))
                .describedAs("the table was just dropped, so the upgrade below has something real to do")
                .isFalse()
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log)
            .describedAs(
                "the positive control: this capture mechanism must actually see a migration run " +
                    "when one really does, or the fresh-schema test's absence assertion proves nothing"
            )
            .contains("Run schema migration: EnsureColumnMetaTableExists")
        assertThat(log)
            .describedAs(
                "only the 9th step was pending, so the rollback to 8 really took effect and the " +
                    "loop did not restart from an earlier version"
            )
            .doesNotContain("Run schema migration: EnsureUploadSessionTableExists")

        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(columnMetaTableRef))
                .describedAs("the 8-to-9 migration (EnsureColumnMetaTableExists) must recreate it")
                .isTrue()
        }
    }

    /**
     * The 9-to-10 upgrade, written the same way the 8-to-9 one is: roll a fresh schema back to 9
     * with `ed_batch_task` dropped, which is exactly what an installation that predates the batch
     * engine looks like, and require that bringing it forward both recreates the table and logs
     * that it ran [ru.citeck.ecos.data.sql.domain.migration.schema.EnsureBatchTaskTableExists].
     */
    @Test
    fun upgradeFrom9To10RecreatesBatchTaskTableAndLogsTheMigrationTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-upgrade-9-10")

        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)
        val batchTaskTableRef = schemaCtx.getTableRef(DbBatchTaskEntity.TABLE)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                dataSource.updateSchema("DROP TABLE ${batchTaskTableRef.fullName}")
                schemaCtx.setVersion(9)
            }
        }
        schemaCtx.resetColumnsCache()
        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(batchTaskTableRef))
                .describedAs("the table was just dropped, so the upgrade below has something real to do")
                .isFalse()
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log)
            .describedAs("the 9-to-10 step must actually run")
            .contains("Run schema migration: EnsureBatchTaskTableExists")
        assertThat(log)
            .describedAs(
                "only the 10th step was pending, so the rollback to 9 really took effect and the " +
                    "loop did not restart from an earlier version"
            )
            .doesNotContain("Run schema migration: EnsureColumnMetaTableExists")

        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(batchTaskTableRef))
                .describedAs("the 9-to-10 migration must recreate it")
                .isTrue()
        }
    }

    /**
     * The 10-to-11 upgrade, written the same way the two before it are: roll a fresh schema back to
     * 10 with `ed_associations_backup` dropped, which is exactly what an installation that predates
     * the association backup looks like, and require that bringing it forward both recreates the
     * table and logs that it ran
     * [ru.citeck.ecos.data.sql.domain.migration.schema.EnsureAssocBackupTableExists].
     */
    @Test
    fun upgradeFrom10To11RecreatesAssocBackupTableAndLogsTheMigrationTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-upgrade-10-11")

        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)
        val assocBackupTableRef = schemaCtx.getTableRef(DbAssocBackupEntity.TABLE)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                dataSource.updateSchema("DROP TABLE ${assocBackupTableRef.fullName}")
                schemaCtx.setVersion(10)
            }
        }
        schemaCtx.resetColumnsCache()
        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(assocBackupTableRef))
                .describedAs("the table was just dropped, so the upgrade below has something real to do")
                .isFalse()
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log)
            .describedAs("the 10-to-11 step must actually run")
            .contains("Run schema migration: EnsureAssocBackupTableExists")
        assertThat(log)
            .describedAs(
                "only the 11th step was pending, so the rollback to 10 really took effect and the " +
                    "loop did not restart from an earlier version"
            )
            .doesNotContain("Run schema migration: EnsureBatchTaskTableExists")

        dataSource.withTransaction(true) {
            assertThat(schemaCtx.isTableExists(assocBackupTableRef))
                .describedAs("the 10-to-11 migration must recreate it")
                .isTrue()
        }
    }

    /**
     * The 11-to-12 upgrade: `ed_associations_backup` gets an index on `__source_id`.
     *
     * Not a tidying-up. Every record deletion asks this table two questions keyed on the source
     * alone - which of my children are parked, and drop what I parked - and the indexes the table
     * was created with both lead on `__column_meta_id`, which no such query names. Without one on
     * `__source_id` every delete on the installation reads the whole backup, and that table is as
     * large as the type changes an administrator has made.
     *
     * A schema created fresh gets the index from the entity's own `@Indexes`; a schema that already
     * holds the table - which is every installation of `1.73.0` - can only get it from here, because
     * `DbDataServiceImpl.addIndexesAndConstraintsForNewColumns` adds indexes for **new columns**
     * and returns at once when there are none.
     */
    @Test
    fun upgradeFrom11To12AddsTheSourceIndexToTheAssocBackupTableTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-upgrade-11-12")

        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)
        val assocBackupTableRef = schemaCtx.getTableRef(DbAssocBackupEntity.TABLE)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                // the table as 1.73.0 created it: the two indexes of the entity as it was then,
                // both leading on __column_meta_id
                dataSource.updateSchema("DROP TABLE ${assocBackupTableRef.fullName}")
                schemaCtx.setVersion(10)
            }
        }
        schemaCtx.resetColumnsCache()
        DbMigrationService().runSchemaMigrations(schemaCtx)

        dataSource.withTransaction(true) {
            assertThat(indexedColumnsOf(dataSource, assocBackupTableRef.table))
                .describedAs("the source id has an index of its own after the upgrade")
                .anyMatch { it.startsWith("__source_id") }
        }
    }

    /**
     * Exact production crash regression (Case 1): before 1.65.0 (schema v5), `ed_attributes.__ext_id`
     * had a non-unique index, so duplicate rows `(min_id, extId)` and `(dup_id, extId)` could exist.
     * When `ed_associations` holds BOTH `(source, min_id, target)` AND `(source, dup_id, target)`,
     * `MakeAttributesExtIdUnique` must deduplicate colliding rows before remapping so unique indexes
     * on `ed_associations` are not violated, preferring `__child = true`, then canonical `min_id`,
     * then smallest `id`.
     */
    @Test
    fun upgradeFrom5DeduplicatesCanonicalAndDuplicateAssocRowsTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-v5-canonical-dup")
        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)

        prepareSchemaAtVersion5(dataSource, schemaCtx, dropAssocBackup = true)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                insertAttribute(dataSource, schemaCtx, 85L, "members")
                insertAttribute(dataSource, schemaCtx, 123L, "members")
                insertAttribute(dataSource, schemaCtx, 200L, "otherAtt")
                insertAttribute(dataSource, schemaCtx, 300L, "secondDup")
                insertAttribute(dataSource, schemaCtx, 301L, "secondDup")

                // Production crash pair: canonical has __child=false, duplicate has __child=true -> dup wins & remaps
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 1L, 62633L, 85L, 60446L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 2L, 62633L, 123L, 60446L, true)

                // Second source to the same target in the same duplicate group (pins __source_id in PARTITION BY)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 3L, 62634L, 123L, 60446L, false)

                // Second duplicated attribute group on the same (source, target) (pins d.min_id in PARTITION BY)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 4L, 62633L, 300L, 60446L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 5L, 62633L, 301L, 60446L, false)

                // Tie on __child=false where dup has smaller id -> canonical row (att=85, id=20) still wins
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 10L, 100L, 123L, 200L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 20L, 100L, 85L, 200L, false)

                // Tie on __child=true where dup has smaller id -> canonical row (att=85, id=30) wins
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 25L, 101L, 123L, 201L, true)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 30L, 101L, 85L, 201L, true)

                // Unrelated non-duplicated attribute on the same (source, target) must remain untouched
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 40L, 62633L, 200L, 60446L, false)
            }
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log).contains("Run schema migration: MakeAttributesExtIdUnique")
        assertThat(schemaCtx.getVersion()).isEqualTo(DbSchemaContext.NEW_SCHEMA_VERSION)

        dataSource.withTransaction(true) {
            assertThat(readAttributes(dataSource, schemaCtx))
                .containsExactly(85L to "members", 200L to "otherAtt", 300L to "secondDup")
            assertThat(hasUniqueExtIdIndex(dataSource))
                .describedAs("unique index on ed_attributes.__ext_id must be created")
                .isTrue()
            assertThat(readAssocs(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE))
                .containsExactly(
                    AssocRow(id = 2L, sourceId = 62633L, attributeId = 85L, targetId = 60446L, child = true),
                    AssocRow(id = 3L, sourceId = 62634L, attributeId = 85L, targetId = 60446L, child = false),
                    AssocRow(id = 4L, sourceId = 62633L, attributeId = 300L, targetId = 60446L, child = false),
                    AssocRow(id = 20L, sourceId = 100L, attributeId = 85L, targetId = 200L, child = false),
                    AssocRow(id = 30L, sourceId = 101L, attributeId = 85L, targetId = 201L, child = true),
                    AssocRow(id = 40L, sourceId = 62633L, attributeId = 200L, targetId = 60446L, child = false)
                )
        }

        // Verify the unique index actually rejects duplicate __ext_id inserts
        assertThatThrownBy {
            TxnContext.doInNewTxn {
                dataSource.withTransaction(false) {
                    insertAttribute(dataSource, schemaCtx, 999L, "members")
                }
            }
        }.isInstanceOf(Exception::class.java)
    }

    /**
     * Case 2 (3+ duplicate attributes): `ed_associations` holds `(source, dup1_id, target)` and
     * `(source, dup2_id, target)` with NO canonical `min_id` row. Deduplication must pick one winner
     * per `(source, min_id, target)` before remapping to `min_id`.
     */
    @Test
    fun upgradeFrom5DeduplicatesMultipleNonCanonicalDuplicateAssocRowsTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-v5-multi-dup")
        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)

        prepareSchemaAtVersion5(dataSource, schemaCtx, dropAssocBackup = true)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                insertAttribute(dataSource, schemaCtx, 10L, "dup3")
                insertAttribute(dataSource, schemaCtx, 20L, "dup3")
                insertAttribute(dataSource, schemaCtx, 30L, "dup3")

                // Both non-canonical, both __child=false, smaller id has larger attId -> id=5 still wins by id ASC
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 5L, 1L, 30L, 2L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 6L, 1L, 20L, 2L, false)

                // Both non-canonical, larger id (8) has __child=true -> id=8 wins and remaps to 10
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 7L, 1L, 20L, 3L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 8L, 1L, 30L, 3L, true)
            }
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log).contains("Run schema migration: MakeAttributesExtIdUnique")
        assertThat(schemaCtx.getVersion()).isEqualTo(DbSchemaContext.NEW_SCHEMA_VERSION)

        dataSource.withTransaction(true) {
            assertThat(readAttributes(dataSource, schemaCtx))
                .containsExactly(10L to "dup3")
            assertThat(hasUniqueExtIdIndex(dataSource)).isTrue()
            assertThat(readAssocs(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE))
                .containsExactly(
                    AssocRow(id = 5L, sourceId = 1L, attributeId = 10L, targetId = 2L, child = false),
                    AssocRow(id = 8L, sourceId = 1L, attributeId = 10L, targetId = 3L, child = true)
                )
        }
    }

    /**
     * Case 3 & Case 4: colliding rows in `ed_associations_deleted` are deduplicated before remapping,
     * non-colliding rows referencing duplicate attribute IDs in both `ed_associations` and
     * `ed_associations_deleted` are preserved and remapped to `min_id`, and `ed_associations_backup`
     * (when present) also has its `__attribute_id` remapped cleanly.
     */
    @Test
    fun upgradeFrom5DeduplicatesDeletedAssocsAndRemapsNonCollidingRowsTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-v5-deleted-and-noncolliding")
        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)

        prepareSchemaAtVersion5(dataSource, schemaCtx, dropAssocBackup = false)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                insertAttribute(dataSource, schemaCtx, 10L, "links")
                insertAttribute(dataSource, schemaCtx, 25L, "links")
                insertAttribute(dataSource, schemaCtx, 40L, "links")

                // Colliding rows in ed_associations_deleted (canonical + dup, dup has __child=true)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.DELETED_TABLE, 1L, 10L, 10L, 20L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.DELETED_TABLE, 2L, 10L, 25L, 20L, true)

                // Colliding rows in ed_associations_deleted (dup1 + dup2, no canonical)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.DELETED_TABLE, 3L, 11L, 25L, 21L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.DELETED_TABLE, 4L, 11L, 40L, 21L, false)

                // Non-colliding row in ed_associations_deleted referencing dup
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.DELETED_TABLE, 5L, 12L, 25L, 22L, false)

                // Non-colliding rows in ed_associations referencing dups
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 10L, 50L, 25L, 60L, false)
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 11L, 51L, 40L, 61L, true)

                // Row in ed_associations_backup referencing dup
                val backupRef = schemaCtx.getTableRef(DbAssocBackupEntity.TABLE)
                dataSource.update(
                    "INSERT INTO ${backupRef.fullName}" +
                        " (id, \"__column_meta_id\", \"__source_id\", \"__target_id\"," +
                        " \"__attribute_id\", \"__child\", \"__index\", \"__created\", \"__creator\")" +
                        " VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    listOf(1L, 500L, 70L, 80L, 25L, false, 0, Timestamp.from(Instant.EPOCH), 1L)
                )
            }
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log).contains("Run schema migration: MakeAttributesExtIdUnique")
        assertThat(schemaCtx.getVersion()).isEqualTo(DbSchemaContext.NEW_SCHEMA_VERSION)

        dataSource.withTransaction(true) {
            assertThat(readAttributes(dataSource, schemaCtx))
                .containsExactly(10L to "links")
            assertThat(readAssocs(dataSource, schemaCtx, DbAssocEntity.DELETED_TABLE))
                .containsExactly(
                    AssocRow(id = 2L, sourceId = 10L, attributeId = 10L, targetId = 20L, child = true),
                    AssocRow(id = 3L, sourceId = 11L, attributeId = 10L, targetId = 21L, child = false),
                    AssocRow(id = 5L, sourceId = 12L, attributeId = 10L, targetId = 22L, child = false)
                )
            assertThat(readAssocs(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE))
                .containsExactly(
                    AssocRow(id = 10L, sourceId = 50L, attributeId = 10L, targetId = 60L, child = false),
                    AssocRow(id = 11L, sourceId = 51L, attributeId = 10L, targetId = 61L, child = true)
                )
            val backupRef = schemaCtx.getTableRef(DbAssocBackupEntity.TABLE)
            val backupAttIds = dataSource.query(
                "SELECT \"${DbAssocBackupEntity.ATTRIBUTE}\" FROM ${backupRef.fullName} ORDER BY id",
                emptyList()
            ) { rs ->
                val result = ArrayList<Long>()
                while (rs.next()) {
                    result.add(rs.getLong(1))
                }
                result
            }
            assertThat(backupAttIds).containsExactly(10L)
        }
    }

    /**
     * Case 5: domain tables in the schema with a `BIGINT` `"_parentAtt"` column referencing a
     * duplicate attribute ID must be remapped to `min_id` before duplicate `ed_attributes` rows are
     * deleted, while legacy `TEXT` `"_parentAtt"` tables and views are left untouched.
     */
    @Test
    fun upgradeFrom5RemapsBigintParentAttInDomainTablesBeforeDeletingDuplicateAttributesTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-v5-parent-att")
        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)

        prepareSchemaAtVersion5(dataSource, schemaCtx, dropAssocBackup = true)

        val bigintTableRef = schemaCtx.getTableRef("domain_bigint_parent")
        val textTableRef = schemaCtx.getTableRef("domain_text_parent")
        val viewRef = schemaCtx.getTableRef("domain_bigint_parent_view")
        val parentAttCol = RecordConstants.ATT_PARENT_ATT

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                insertAttribute(dataSource, schemaCtx, 15L, "children")
                insertAttribute(dataSource, schemaCtx, 99L, "children")
                insertAttribute(dataSource, schemaCtx, 150L, "otherChildren")

                dataSource.updateSchema(
                    "CREATE TABLE ${bigintTableRef.fullName} (" +
                        "id BIGINT PRIMARY KEY, \"$parentAttCol\" BIGINT" +
                        ")"
                )
                dataSource.update(
                    "INSERT INTO ${bigintTableRef.fullName} (id, \"$parentAttCol\") VALUES (?, ?), (?, ?), (?, ?), (?, ?)",
                    listOf(1L, 99L, 2L, 15L, 3L, 150L, 4L, null)
                )

                // Legacy TEXT "_parentAtt" column must be skipped by the data_type = 'bigint' filter
                dataSource.updateSchema(
                    "CREATE TABLE ${textTableRef.fullName} (" +
                        "id BIGINT PRIMARY KEY, \"$parentAttCol\" TEXT" +
                        ")"
                )
                dataSource.update(
                    "INSERT INTO ${textTableRef.fullName} (id, \"$parentAttCol\") VALUES (?, ?)",
                    listOf(1L, "99")
                )

                // Non-updatable view (SELECT DISTINCT) exposing BIGINT "_parentAtt" must be skipped by BASE TABLE filter
                dataSource.updateSchema(
                    "CREATE VIEW ${viewRef.fullName} AS SELECT DISTINCT id, \"$parentAttCol\" FROM ${bigintTableRef.fullName}"
                )
            }
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log)
            .contains("Run schema migration: MakeAttributesExtIdUnique")
            .doesNotContain(viewRef.table)
        assertThat(schemaCtx.getVersion()).isEqualTo(DbSchemaContext.NEW_SCHEMA_VERSION)

        dataSource.withTransaction(true) {
            assertThat(readAttributes(dataSource, schemaCtx))
                .containsExactly(15L to "children", 150L to "otherChildren")
            assertThat(hasUniqueExtIdIndex(dataSource)).isTrue()

            val remappedRows = dataSource.query(
                "SELECT id, \"$parentAttCol\" FROM ${bigintTableRef.fullName} ORDER BY id",
                emptyList()
            ) { rs ->
                val result = ArrayList<Pair<Long, Long?>>()
                while (rs.next()) {
                    val attVal = rs.getObject(2) as? Number
                    result.add(rs.getLong(1) to attVal?.toLong())
                }
                result
            }
            assertThat(remappedRows).containsExactly(
                1L to 15L,
                2L to 15L,
                3L to 150L,
                4L to null
            )

            val legacyTextVal = dataSource.query(
                "SELECT \"$parentAttCol\" FROM ${textTableRef.fullName} WHERE id = 1",
                emptyList()
            ) { rs ->
                rs.next()
                rs.getString(1)
            }
            assertThat(legacyTextVal).isEqualTo("99")
        }
    }

    /**
     * Fast-path verification: when `ed_attributes` contains no duplicate `__ext_id` values,
     * `MakeAttributesExtIdUnique` skips deduplication/remapping work and still creates the unique
     * index cleanly.
     */
    @Test
    fun upgradeFrom5WithNoDuplicateAttributesFastPathCreatesUniqueIndexTest() {

        val (dataSource, dsCtx) = createDsCtx("schema-migration-test-v5-no-dups")
        val schemaCtx = dsCtx.getSchemaContext(SCHEMA)

        prepareSchemaAtVersion5(dataSource, schemaCtx, dropAssocBackup = true)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                insertAttribute(dataSource, schemaCtx, 1L, "alpha")
                insertAttribute(dataSource, schemaCtx, 2L, "beta")
                insertAssoc(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE, 1L, 10L, 1L, 20L, false)
            }
        }

        val log = captureStderr {
            DbMigrationService().runSchemaMigrations(schemaCtx)
        }

        assertThat(log)
            .contains("Run schema migration: MakeAttributesExtIdUnique")
            .contains("No duplicate \"${DbEcosAttributeEntity.EXT_ID}\" rows found")
        assertThat(schemaCtx.getVersion()).isEqualTo(DbSchemaContext.NEW_SCHEMA_VERSION)

        dataSource.withTransaction(true) {
            assertThat(readAttributes(dataSource, schemaCtx))
                .containsExactly(1L to "alpha", 2L to "beta")
            assertThat(hasUniqueExtIdIndex(dataSource)).isTrue()
            assertThat(readAssocs(dataSource, schemaCtx, DbAssocEntity.MAIN_TABLE))
                .containsExactly(
                    AssocRow(id = 1L, sourceId = 10L, attributeId = 1L, targetId = 20L, child = false)
                )
        }
    }

    private fun prepareSchemaAtVersion5(
        dataSource: DbDataSource,
        schemaCtx: DbSchemaContext,
        dropAssocBackup: Boolean
    ) {
        val attributesRef = schemaCtx.getTableRef(DbEcosAttributeEntity.TABLE)
        val assocBackupRef = schemaCtx.getTableRef(DbAssocBackupEntity.TABLE)

        TxnContext.doInNewTxn {
            dataSource.withTransaction(false) {
                val nonPkIndexes = dataSource.query(
                    "SELECT indexname FROM pg_indexes" +
                        " WHERE schemaname = ? AND tablename = ? AND indexname NOT LIKE '%_pkey'",
                    listOf(SCHEMA, DbEcosAttributeEntity.TABLE)
                ) { rs ->
                    val result = ArrayList<String>()
                    while (rs.next()) {
                        result.add(rs.getString(1))
                    }
                    result
                }
                for (indexName in nonPkIndexes) {
                    dataSource.updateSchema("DROP INDEX IF EXISTS \"$SCHEMA\".\"$indexName\"")
                }
                // Replicate pre-1.65.0 non-unique index on ed_attributes.__ext_id
                dataSource.updateSchema(
                    "CREATE INDEX \"${attributesRef.table}_${DbEcosAttributeEntity.EXT_ID}_idx\"" +
                        " ON ${attributesRef.fullName} (\"${DbEcosAttributeEntity.EXT_ID}\")"
                )
                if (dropAssocBackup) {
                    dataSource.updateSchema("DROP TABLE IF EXISTS ${assocBackupRef.fullName}")
                }
                schemaCtx.setVersion(5)
            }
        }
        schemaCtx.resetColumnsCache()
    }

    private fun insertAttribute(dataSource: DbDataSource, schemaCtx: DbSchemaContext, id: Long, extId: String) {
        val attributesRef = schemaCtx.getTableRef(DbEcosAttributeEntity.TABLE)
        dataSource.update(
            "INSERT INTO ${attributesRef.fullName} (id, \"${DbEcosAttributeEntity.EXT_ID}\") VALUES (?, ?)",
            listOf(id, extId)
        )
    }

    private fun insertAssoc(
        dataSource: DbDataSource,
        schemaCtx: DbSchemaContext,
        table: String,
        id: Long,
        sourceId: Long,
        attId: Long,
        targetId: Long,
        child: Boolean
    ) {
        val assocRef = schemaCtx.getTableRef(table)
        dataSource.update(
            "INSERT INTO ${assocRef.fullName}" +
                " (id, \"${DbAssocEntity.SOURCE_ID}\", \"${DbAssocEntity.TARGET_ID}\"," +
                " \"${DbAssocEntity.ATTRIBUTE}\", \"${DbAssocEntity.CHILD}\"," +
                " \"${DbAssocEntity.INDEX}\", \"${DbAssocEntity.CREATED}\", \"${DbAssocEntity.CREATOR}\")" +
                " VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            listOf(id, sourceId, targetId, attId, child, 0, Timestamp.from(Instant.EPOCH), 1L)
        )
    }

    private fun readAttributes(dataSource: DbDataSource, schemaCtx: DbSchemaContext): List<Pair<Long, String>> {
        val attributesRef = schemaCtx.getTableRef(DbEcosAttributeEntity.TABLE)
        return dataSource.query(
            "SELECT id, \"${DbEcosAttributeEntity.EXT_ID}\" FROM ${attributesRef.fullName} ORDER BY id",
            emptyList()
        ) { rs ->
            val result = ArrayList<Pair<Long, String>>()
            while (rs.next()) {
                result.add(rs.getLong(1) to rs.getString(2))
            }
            result
        }
    }

    private fun readAssocs(dataSource: DbDataSource, schemaCtx: DbSchemaContext, table: String): List<AssocRow> {
        val assocRef = schemaCtx.getTableRef(table)
        return dataSource.query(
            "SELECT id, \"${DbAssocEntity.SOURCE_ID}\", \"${DbAssocEntity.ATTRIBUTE}\"," +
                " \"${DbAssocEntity.TARGET_ID}\", \"${DbAssocEntity.CHILD}\"" +
                " FROM ${assocRef.fullName} ORDER BY id",
            emptyList()
        ) { rs ->
            val result = ArrayList<AssocRow>()
            while (rs.next()) {
                result.add(
                    AssocRow(
                        id = rs.getLong(1),
                        sourceId = rs.getLong(2),
                        attributeId = rs.getLong(3),
                        targetId = rs.getLong(4),
                        child = rs.getBoolean(5)
                    )
                )
            }
            result
        }
    }

    private fun hasUniqueExtIdIndex(dataSource: DbDataSource): Boolean {
        return dataSource.query(
            "SELECT EXISTS (" +
                " SELECT 1 FROM pg_indexes" +
                " WHERE schemaname = ? AND tablename = ?" +
                "  AND indexdef LIKE 'CREATE UNIQUE INDEX %'" +
                "  AND (indexdef LIKE '%(${DbEcosAttributeEntity.EXT_ID})%'" +
                "   OR indexdef LIKE '%(\"${DbEcosAttributeEntity.EXT_ID}\")%')" +
                ")",
            listOf(SCHEMA, DbEcosAttributeEntity.TABLE)
        ) { rs ->
            rs.next() && rs.getBoolean(1)
        }
    }

    private data class AssocRow(
        val id: Long,
        val sourceId: Long,
        val attributeId: Long,
        val targetId: Long,
        val child: Boolean
    )

    /**
     * The column lists of every index of one table, in the order each index names them, read from
     * the catalog rather than guessed from the entity - the point of the assertion being what the
     * database really has.
     */
    private fun indexedColumnsOf(dataSource: DbDataSource, table: String): List<String> {
        return dataSource.query(
            "SELECT indexdef FROM pg_indexes WHERE schemaname = ? AND tablename = ?",
            listOf(SCHEMA, table)
        ) { rs ->
            val result = ArrayList<String>()
            while (rs.next()) {
                result.add(
                    rs.getString(1).substringAfterLast('(').substringBefore(')').replace("\"", "")
                )
            }
            result
        }
    }
}
