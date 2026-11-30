package ru.citeck.ecos.data.sql.records.perms

import ru.citeck.ecos.context.lib.auth.AuthContext
import ru.citeck.ecos.context.lib.auth.AuthGroup
import ru.citeck.ecos.context.lib.auth.data.SimpleAuthData
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecPermsValue
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecord
import ru.citeck.ecos.model.lib.utils.ModelUtils
import ru.citeck.ecos.model.lib.workspace.WorkspaceService
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.records3.RecordsService
import ru.citeck.ecos.records3.record.atts.schema.annotation.AttName
import ru.citeck.ecos.webapp.api.entity.EntityRef
import ru.citeck.ecos.webapp.api.entity.toEntityRef

class DefaultDbPermsComponent(
    private val recordsService: RecordsService,
    private val workspaceService: WorkspaceService
) : DbPermsComponent {

    companion object {
        private val DENIED_PERMS_ATTS = PermsAtts(
            canRead = false,
            canWrite = false,
            authoritiesWithReadPerms = emptyList(),
            additionalPerms = emptyList()
        )
        private val READ_ONLY_PERMS_ATTS = PermsAtts(
            canRead = true,
            canWrite = false,
            authoritiesWithReadPerms = listOf(AuthGroup.EVERYONE),
            additionalPerms = emptyList()
        )
    }

    override fun getRecordPerms(user: String, authorities: Set<String>, record: Any): DbRecordPerms {
        val parentRef = AuthContext.runAsSystem {
            recordsService.getAtt(record, "${RecordConstants.ATT_PARENT}?id").asText().toEntityRef()
        }

        val parentAtts = if (EntityRef.isEmpty(parentRef)) {
            val recAtts = AuthContext.runAsSystem {
                recordsService.getAtts(record, RecWoParentAtts::class.java)
            }
            val userAuthData = SimpleAuthData(user, authorities.toList())
            if (!workspaceService.isWorkspaceWithGlobalEntities(recAtts.workspace) &&
                !workspaceService.isSystemOrWsSystemAuth(userAuthData, recAtts.workspace)
            ) {
                if (authorities.contains(ModelUtils.WORKSPACE_SYSTEM_ROLE)) {
                    DENIED_PERMS_ATTS
                } else {
                    val userWorkspaces = if (user.isNotBlank()) {
                        AuthContext.runAsSystem {
                            workspaceService.getUserWorkspaces(user)
                        }
                    } else {
                        emptySet()
                    }
                    if (!userWorkspaces.contains(recAtts.workspace)) {
                        if (recAtts.visibleInWorkspaces.any { userWorkspaces.contains(it) }) {
                            READ_ONLY_PERMS_ATTS
                        } else {
                            DENIED_PERMS_ATTS
                        }
                    } else {
                        createAllowedPermsAtts(recAtts, userAuthData)
                    }
                }
            } else {
                createAllowedPermsAtts(recAtts, userAuthData)
            }
        } else {
            AuthContext.runAs(user, authorities.toList()) {
                recordsService.getAtts(parentRef, PermsAtts::class.java)
            }
        }
        return DefaultRecPerms(parentAtts)
    }

    private fun createAllowedPermsAtts(recAtts: RecWoParentAtts, userAuthData: SimpleAuthData): PermsAtts {
        val canWrite = !recAtts.hasSystemType ||
            workspaceService.isSystemOrWsSystemOrAdminAuth(
                userAuthData,
                recAtts.workspace
            )
        return PermsAtts(
            canRead = true,
            canWrite = canWrite,
            authoritiesWithReadPerms = listOf(AuthGroup.EVERYONE),
            additionalPerms = listOf(DbRecPermsValue.ADDITIONAL_PERMS_ALL)
        )
    }

    private class RecWoParentAtts(
        @AttName("${RecordConstants.ATT_TYPE}.system?bool!")
        val hasSystemType: Boolean,
        @AttName("_workspace?localId!")
        val workspace: String,
        @AttName("${DbRecord.ATT_VISIBLE_IN_WORKSPACES}[]?localId!")
        val visibleInWorkspaces: List<String> = emptyList()
    )

    private class PermsAtts(
        @AttName("${DbRecord.ATT_PERMISSIONS}._has.${DbRecPermsValue.PERMS_READ}?bool!")
        val canRead: Boolean,

        @AttName("${DbRecord.ATT_PERMISSIONS}._has.${DbRecPermsValue.PERMS_WRITE}?bool!")
        val canWrite: Boolean,

        @AttName("${DbRecord.ATT_PERMISSIONS}.${DbRecPermsValue.ATT_AUTHORITIES_WITH_READ_PERMS}[]!")
        val authoritiesWithReadPerms: List<String>,

        @AttName("${DbRecord.ATT_PERMISSIONS}.${DbRecPermsValue.ATT_ADDITIONAL_PERMS}[]!")
        val additionalPerms: List<String>,
    )

    private inner class DefaultRecPerms(private val permsAtts: PermsAtts) : DbRecordPerms {

        override fun getAdditionalPerms(): Set<String> {
            return permsAtts.additionalPerms.toSet()
        }

        override fun getAuthoritiesWithReadPermission(): Set<String> {
            return permsAtts.authoritiesWithReadPerms.toSet()
        }

        override fun hasReadPerms(): Boolean {
            return permsAtts.canRead
        }

        override fun hasWritePerms(): Boolean {
            return permsAtts.canWrite
        }

        // We should return true for write/read for case when using permissions matrix without atts
        // Its safe because higher level checks will block access if needed
        override fun hasAttWritePerms(name: String): Boolean {
            return true
        }

        override fun hasAttReadPerms(name: String): Boolean {
            return true
        }
    }
}
