package ru.citeck.ecos.data.sql.records.dao.perms

import io.github.oshai.kotlinlogging.KotlinLogging
import ru.citeck.ecos.context.lib.auth.AuthContext
import ru.citeck.ecos.context.lib.auth.data.SimpleAuthData
import ru.citeck.ecos.data.sql.perms.DbEntityPermsDto
import ru.citeck.ecos.data.sql.perms.DbEntityPermsService
import ru.citeck.ecos.data.sql.records.DbRecordsUtils
import ru.citeck.ecos.data.sql.records.dao.DbRecordsDaoCtx
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecord
import ru.citeck.ecos.data.sql.records.perms.DbRecordAllowedAllPerms
import ru.citeck.ecos.data.sql.records.perms.DbRecordDeniedAllPerms
import ru.citeck.ecos.data.sql.records.perms.DbRecordPerms
import ru.citeck.ecos.data.sql.records.perms.DbRecordPermsContext
import ru.citeck.ecos.data.sql.repo.entity.DbEntity
import ru.citeck.ecos.model.lib.utils.ModelUtils
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.records2.predicate.model.Predicates
import ru.citeck.ecos.records3.record.atts.schema.ScalarType
import ru.citeck.ecos.records3.record.request.RequestContext
import ru.citeck.ecos.txn.lib.TxnContext
import kotlin.system.measureTimeMillis

class DbRecordsPermsDao(
    private val daoCtx: DbRecordsDaoCtx
) {

    companion object {
        private val log = KotlinLogging.logger {}
    }

    private val serviceFactory = daoCtx.recordsServiceFactory
    private val permsComponent = daoCtx.permsComponent

    private val dataService = daoCtx.dataService
    private val entityPermsService: DbEntityPermsService = dataService.getTableContext().getPermsService()

    fun getRecordPerms(record: Any): DbRecordPermsContext {
        val auth = AuthContext.getCurrentRunAsAuth()
        val currentUser = auth.getUser()
        val currentAuthorities = DbRecordsUtils.getCurrentAuthorities(auth)
        return getRecordPerms(record, currentUser, currentAuthorities)
    }

    fun getRecordPerms(record: Any, user: String, authorities: Set<String>): DbRecordPermsContext {
        // Optimization to enable caching
        return RequestContext.doWithCtx(
            serviceFactory,
            {
                it.withReadOnly(true)
            },
            {
                TxnContext.doInTxn(true) {
                    AuthContext.runAsSystem {
                        val recordToGetPerms = if (record is String) {
                            daoCtx.attsDao.findDbEntityByExtId(record)?.let { DbRecord(daoCtx, it) }
                        } else {
                            record
                        }
                        var perms: DbRecordPerms? = null
                        if (recordToGetPerms != null) {
                            val authData = SimpleAuthData(user, authorities.toList())
                            if (!AuthContext.isSystemAuth(authData)) {
                                val workspaceId = if (recordToGetPerms is DbRecord) {
                                    recordToGetPerms.getWorkspaceId().orEmpty()
                                } else {
                                    daoCtx.recordsService.getAtt(
                                        recordToGetPerms,
                                        "${RecordConstants.ATT_WORKSPACE}${ScalarType.LOCAL_ID_SCHEMA}"
                                    ).asText()
                                }
                                if (!daoCtx.workspaceService.isWorkspaceWithGlobalEntities(workspaceId)) {
                                    if (authorities.contains(ModelUtils.WORKSPACE_SYSTEM_ROLE)) {
                                        perms = if (daoCtx.workspaceService.isSystemOrWsSystemAuth(
                                                authData,
                                                workspaceId
                                            )
                                        ) {
                                            DbRecordAllowedAllPerms
                                        } else {
                                            DbRecordDeniedAllPerms
                                        }
                                    } else {
                                        val userWorkspaces = if (user.isNotBlank()) {
                                            daoCtx.workspaceService.getUserWorkspaces(user)
                                        } else {
                                            emptySet()
                                        }
                                        if (!userWorkspaces.contains(workspaceId)) {
                                            perms = if (isVisibleInWorkspaces(recordToGetPerms, userWorkspaces)) {
                                                ReadOnlyRecordPerms(
                                                    permsComponent.getRecordPerms(user, authorities, recordToGetPerms)
                                                )
                                            } else {
                                                DbRecordDeniedAllPerms
                                            }
                                        }
                                    }
                                }
                            }
                            if (perms == null) {
                                perms = permsComponent.getRecordPerms(user, authorities, recordToGetPerms)
                            }
                        }
                        DbRecordPermsContext(perms ?: DbRecordAllowedAllPerms)
                    }
                }
            }
        )
    }

    fun updatePermissions(records: List<String>) {
        val time = measureTimeMillis {
            TxnContext.doInTxn {
                val perms = AuthContext.runAsSystem { getEntitiesPerms(records) }
                entityPermsService.setReadPerms(perms)
            }
        }

        log.trace { "Update permissions for <$records> in $time ms" }
    }

    fun getEntitiesPerms(recordIds: Collection<String>): List<DbEntityPermsDto> {
        val recordIdsList: List<String> = if (recordIds is List<String>) {
            recordIds
        } else {
            ArrayList(recordIds)
        }
        val refIds = getEntityRefIds(recordIdsList)
        return AuthContext.runAsSystem {
            val result = arrayListOf<DbEntityPermsDto>()
            for ((idx, refId) in refIds.withIndex()) {
                if (refId != -1L) {
                    result.add(
                        DbEntityPermsDto(
                            refId,
                            getRecordPerms(recordIdsList[idx]).getAuthoritiesWithReadPermission()
                        )
                    )
                }
            }
            result
        }
    }

    private fun isVisibleInWorkspaces(record: Any, userWorkspaces: Set<String>): Boolean {
        if (userWorkspaces.isEmpty()) {
            return false
        }
        return if (record is DbRecord) {
            record.isUserHasAccessByVisibleInWorkspaces(userWorkspaces)
        } else {
            val visibleInWorkspaces = daoCtx.recordsService.getAtt(
                record,
                "${DbRecord.ATT_VISIBLE_IN_WORKSPACES}[]${ScalarType.LOCAL_ID_SCHEMA}"
            ).asStrList()
            visibleInWorkspaces.any { userWorkspaces.contains(it) }
        }
    }

    private fun getEntityRefIds(recordIds: List<String>): List<Long> {
        val entitiesByExtId = dataService.findAll(
            Predicates.inVals(DbEntity.EXT_ID, recordIds)
        ).associateBy { it.extId }
        return recordIds.map {
            entitiesByExtId[it]?.refId ?: -1
        }
    }

    private class ReadOnlyRecordPerms(
        private val delegate: DbRecordPerms
    ) : DbRecordPerms {

        override fun getAdditionalPerms(): Set<String> = emptySet()

        override fun getAuthoritiesWithReadPermission(): Set<String> = delegate.getAuthoritiesWithReadPermission()

        override fun hasReadPerms(): Boolean = delegate.hasReadPerms()

        override fun hasWritePerms(): Boolean = false

        override fun hasAttWritePerms(name: String): Boolean = false

        override fun hasAttReadPerms(name: String): Boolean = delegate.hasAttReadPerms(name)
    }
}
