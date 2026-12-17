package ru.citeck.ecos.data.sql.domain.migration.schema

import io.github.oshai.kotlinlogging.KotlinLogging
import ru.citeck.ecos.data.sql.context.DbSchemaContext
import ru.citeck.ecos.data.sql.records.assocs.DbAssocBackupEntity
import ru.citeck.ecos.data.sql.records.assocs.DbAssocEntity
import ru.citeck.ecos.data.sql.records.attnames.DbEcosAttributeEntity
import ru.citeck.ecos.records2.RecordConstants

class MakeAttributesExtIdUnique : DbSchemaMigration {

    companion object {
        private val log = KotlinLogging.logger {}

        private fun quoteIdentifier(ident: String): String {
            return "\"${ident.replace("\"", "\"\"")}\""
        }

        private fun formatTableName(schema: String, table: String): String {
            return if (schema.isEmpty()) {
                quoteIdentifier(table)
            } else {
                "${quoteIdentifier(schema)}.${quoteIdentifier(table)}"
            }
        }
    }

    override fun run(context: DbSchemaContext) {

        val tableRef = context.getTableRef(DbEcosAttributeEntity.TABLE)
        if (!context.isTableExists(tableRef)) {
            return
        }

        log.info { "Migration started for ${tableRef.fullName}" }

        val dataSource = context.dataSourceCtx.dataSource
        val extId = DbEcosAttributeEntity.EXT_ID
        val attCol = DbAssocEntity.ATTRIBUTE
        val sourceCol = DbAssocEntity.SOURCE_ID
        val targetCol = DbAssocEntity.TARGET_ID
        val childCol = DbAssocEntity.CHILD
        val idCol = DbAssocEntity.ID

        val hasDuplicates = dataSource.query(
            "SELECT EXISTS (" +
                "SELECT 1 FROM ${tableRef.fullName} GROUP BY \"$extId\" HAVING COUNT(*) > 1" +
                ")",
            emptyList()
        ) { rs ->
            rs.next() && rs.getBoolean(1)
        }

        if (hasDuplicates) {
            // Deduplicate colliding rows before remapping duplicate attribute ids to the canonical (min id)
            for (assocTable in listOf(DbAssocEntity.MAIN_TABLE, DbAssocEntity.DELETED_TABLE)) {
                val assocRef = context.getTableRef(assocTable)
                if (!context.isTableExists(assocRef)) {
                    continue
                }
                val deduplicated = dataSource.update(
                    "WITH duplicate_atts AS (" +
                        " SELECT a.id AS att_id, m.min_id" +
                        " FROM ${tableRef.fullName} a" +
                        " JOIN (" +
                        "  SELECT \"$extId\", MIN(id) AS min_id FROM ${tableRef.fullName}" +
                        "  GROUP BY \"$extId\" HAVING COUNT(*) > 1" +
                        " ) m ON a.\"$extId\" = m.\"$extId\"" +
                        "), ranked AS (" +
                        " SELECT assoc.\"$idCol\"," +
                        "  ROW_NUMBER() OVER (" +
                        "   PARTITION BY assoc.\"$sourceCol\", d.min_id, assoc.\"$targetCol\"" +
                        "   ORDER BY" +
                        "    CASE WHEN assoc.\"$childCol\" THEN 1 ELSE 0 END DESC," +
                        "    CASE WHEN assoc.\"$attCol\" = d.min_id THEN 1 ELSE 0 END DESC," +
                        "    assoc.\"$idCol\" ASC" +
                        "  ) AS rn" +
                        " FROM ${assocRef.fullName} assoc" +
                        " JOIN duplicate_atts d ON assoc.\"$attCol\" = d.att_id" +
                        ")" +
                        " DELETE FROM ${assocRef.fullName} assoc" +
                        " USING ranked" +
                        " WHERE assoc.\"$idCol\" = ranked.\"$idCol\" AND ranked.rn > 1",
                    emptyList()
                )
                val deduplicatedCount = deduplicated.firstOrNull() ?: 0L
                log.info { "Deleted $deduplicatedCount colliding duplicate assoc rows in ${assocRef.fullName}" }

                val remapped = dataSource.update(
                    "UPDATE ${assocRef.fullName} assoc SET \"$attCol\" = min_ids.min_id" +
                        " FROM ${tableRef.fullName} dup" +
                        " JOIN (SELECT \"$extId\", MIN(id) AS min_id FROM ${tableRef.fullName}" +
                        " GROUP BY \"$extId\" HAVING COUNT(*) > 1) min_ids" +
                        " ON dup.\"$extId\" = min_ids.\"$extId\"" +
                        " WHERE assoc.\"$attCol\" = dup.id AND dup.id > min_ids.min_id",
                    emptyList()
                )
                val remappedCount = remapped.firstOrNull() ?: 0L
                log.info { "Remapped $remappedCount assoc rows in ${assocRef.fullName}" }
            }

            // Remap duplicate attribute ids in ed_associations_backup if it exists (added at schema v11)
            val assocBackupRef = context.getTableRef(DbAssocBackupEntity.TABLE)
            if (context.isTableExists(assocBackupRef)) {
                val backupAttCol = DbAssocBackupEntity.ATTRIBUTE
                val remappedBackup = dataSource.update(
                    "UPDATE ${assocBackupRef.fullName} backup SET \"$backupAttCol\" = min_ids.min_id" +
                        " FROM ${tableRef.fullName} dup" +
                        " JOIN (SELECT \"$extId\", MIN(id) AS min_id FROM ${tableRef.fullName}" +
                        " GROUP BY \"$extId\" HAVING COUNT(*) > 1) min_ids" +
                        " ON dup.\"$extId\" = min_ids.\"$extId\"" +
                        " WHERE backup.\"$backupAttCol\" = dup.id AND dup.id > min_ids.min_id",
                    emptyList()
                )
                val remappedBackupCount = remappedBackup.firstOrNull() ?: 0L
                log.info { "Remapped $remappedBackupCount assoc backup rows in ${assocBackupRef.fullName}" }
            }

            // Remap BIGINT "_parentAtt" columns in domain tables of this schema before deleting duplicate attributes
            val parentAttCol = RecordConstants.ATT_PARENT_ATT
            val parentAttTables = findTablesWithBigintColumn(context, parentAttCol)
            for (domainTable in parentAttTables) {
                val qualifiedTable = formatTableName(context.schema, domainTable)
                val quotedParentAtt = quoteIdentifier(parentAttCol)
                val remappedParentAtt = dataSource.update(
                    "UPDATE $qualifiedTable tbl SET $quotedParentAtt = min_ids.min_id" +
                        " FROM ${tableRef.fullName} dup" +
                        " JOIN (SELECT \"$extId\", MIN(id) AS min_id FROM ${tableRef.fullName}" +
                        " GROUP BY \"$extId\" HAVING COUNT(*) > 1) min_ids" +
                        " ON dup.\"$extId\" = min_ids.\"$extId\"" +
                        " WHERE tbl.$quotedParentAtt = dup.id AND dup.id > min_ids.min_id",
                    emptyList()
                )
                val remappedCount = remappedParentAtt.firstOrNull() ?: 0L
                log.info { "Remapped $remappedCount \"$parentAttCol\" rows in $qualifiedTable" }
            }

            // Remove duplicates keeping the row with the smallest id
            val deleted = dataSource.update(
                "DELETE FROM ${tableRef.fullName} a USING ${tableRef.fullName} b" +
                    " WHERE a.\"$extId\" = b.\"$extId\" AND a.id > b.id",
                emptyList()
            )
            val deletedCount = deleted.firstOrNull() ?: 0L
            log.info { "Deleted $deletedCount duplicate rows from ${tableRef.fullName}" }
        } else {
            log.info { "No duplicate \"$extId\" rows found in ${tableRef.fullName}" }
        }

        // Create unique index (old non-unique index is redundant but harmless)
        dataSource.updateSchema(
            "CREATE UNIQUE INDEX IF NOT EXISTS \"${tableRef.table}_${extId}_unique\"" +
                " ON ${tableRef.fullName} (\"$extId\")"
        )

        log.info { "Migration completed for ${tableRef.fullName}" }
    }

    private fun findTablesWithBigintColumn(context: DbSchemaContext, columnName: String): List<String> {
        val schemaCondition = if (context.schema.isBlank()) {
            "c.table_schema = current_schema()"
        } else {
            "c.table_schema = ?"
        }
        val params = if (context.schema.isBlank()) {
            listOf(columnName)
        } else {
            listOf(context.schema, columnName)
        }
        val query = "SELECT c.table_name" +
            " FROM information_schema.columns c" +
            " JOIN information_schema.tables t" +
            "  ON c.table_schema = t.table_schema AND c.table_name = t.table_name" +
            " WHERE $schemaCondition" +
            "  AND c.column_name = ?" +
            "  AND c.data_type = 'bigint'" +
            "  AND t.table_type = 'BASE TABLE'" +
            " ORDER BY c.table_name"
        return context.dataSourceCtx.dataSource.query(query, params) { rs ->
            val result = ArrayList<String>()
            while (rs.next()) {
                result.add(rs.getString(1))
            }
            result
        }
    }

    override fun getAppliedVersions(): Int {
        return 6
    }
}
