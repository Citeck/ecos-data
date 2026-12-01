package ru.citeck.ecos.data.sql.test.records

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import ru.citeck.ecos.commons.data.ObjectData
import ru.citeck.ecos.commons.exception.I18nRuntimeException
import ru.citeck.ecos.context.lib.auth.AuthContext
import ru.citeck.ecos.context.lib.auth.AuthGroup
import ru.citeck.ecos.context.lib.auth.AuthRole
import ru.citeck.ecos.context.lib.auth.AuthUser
import ru.citeck.ecos.context.lib.auth.data.EmptyAuth
import ru.citeck.ecos.data.sql.records.DbRecordsControlAtts
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecPermsValue
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecord
import ru.citeck.ecos.data.sql.records.dao.mutate.RecMutAssocHandler
import ru.citeck.ecos.data.sql.records.perms.DefaultDbPermsComponent
import ru.citeck.ecos.data.sql.records.workspace.DbWorkspaceDesc
import ru.citeck.ecos.model.lib.attributes.dto.AttributeDef
import ru.citeck.ecos.model.lib.attributes.dto.AttributeType
import ru.citeck.ecos.model.lib.type.dto.QueryPermsPolicy
import ru.citeck.ecos.model.lib.type.dto.WorkspaceScope
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.txn.lib.TxnContext
import ru.citeck.ecos.webapp.api.entity.EntityRef

class DbRecordsWorkspacePermsAndParentDeleteTest : DbRecordsTestBase() {

    private fun registerPrivateWorkspaceType(defaultWorkspace: String = "ws-private") {
        registerType()
            .withAttributes(
                AttributeDef.create().withId("text").build(),
                AttributeDef.create().withId("secret").build(),
                AttributeDef.create()
                    .withId("childAssoc")
                    .withType(AttributeType.ASSOC)
                    .withMultiple(true)
                    .withConfig(ObjectData.create().set("child", true))
                    .build(),
                AttributeDef.create()
                    .withId("detachableAssoc")
                    .withType(AttributeType.ASSOC)
                    .withMultiple(true)
                    .withConfig(ObjectData.create().set("child", true).set("allowChildDetach", true))
                    .build()
            )
            .withDefaultWorkspace(defaultWorkspace)
            .withWorkspaceScope(WorkspaceScope.PRIVATE)
            .register()
        setQueryPermsPolicy(QueryPermsPolicy.OWN)
    }

    private fun assertRecordExists(ref: EntityRef, expectedText: String? = null) {
        AuthContext.runAsSystem {
            assertThat(records.getAtt(ref, "${RecordConstants.ATT_NOT_EXISTS}?bool").asBoolean()).isFalse()
            if (expectedText != null) {
                assertThat(records.getAtt(ref, "text").asText()).isEqualTo(expectedText)
            }
        }
    }

    private fun assertRecordNotExists(ref: EntityRef) {
        AuthContext.runAsSystem {
            assertThat(records.getAtt(ref, "${RecordConstants.ATT_NOT_EXISTS}?bool").asBoolean()).isTrue()
        }
    }

    @Test
    fun nonMemberCannotDeleteOrModifyPrivateWorkspaceRecord() {
        registerPrivateWorkspaceType()

        val recDefaultPerms = AuthContext.runAsSystem {
            createRecord("text" to "default-perms-doc")
        }
        val recEveryoneWrite = AuthContext.runAsSystem {
            createRecord("text" to "everyone-write-doc")
        }
        setAuthoritiesWithWritePerms(
            recEveryoneWrite,
            AuthGroup.EVERYONE,
            AuthRole.ADMIN,
            AuthRole.USER,
            "outsider",
            "outsider-admin"
        )

        workspaceService.setUserWorkspaces("outsider", setOf("other-ws"))
        workspaceService.setUserWorkspaces("outsider-admin", setOf("other-ws"))

        val nonMembers = listOf(
            "outsider" to listOf(AuthRole.USER, AuthGroup.EVERYONE),
            "outsider-admin" to listOf(AuthRole.ADMIN, AuthRole.USER, AuthGroup.EVERYONE)
        )

        for (rec in listOf(recDefaultPerms, recEveryoneWrite)) {
            for ((user, authorities) in nonMembers) {
                AuthContext.runAs(user, authorities) {
                    val perms = recordsDao.getRecordPerms(rec.getLocalId())
                    assertThat(perms.hasReadPerms()).isFalse()
                    assertThat(perms.hasWritePerms()).isFalse()
                    assertThat(perms.hasAttReadPerms("text")).isFalse()
                    assertThat(perms.hasAttWritePerms("text")).isFalse()
                    assertThat(perms.getAdditionalPerms()).isEmpty()
                    assertThat(perms.getAuthoritiesWithReadPermission()).isEmpty()

                    val permsByRef = recordsDao.getRecordPerms(rec, user, (authorities + user).toSet())
                    assertThat(permsByRef.hasReadPerms()).isFalse()
                    assertThat(permsByRef.hasWritePerms()).isFalse()

                    assertThrows<RuntimeException> {
                        records.mutateAtt(rec, "text", "hacked-by-$user")
                    }
                    assertThrows<RuntimeException> {
                        records.delete(rec)
                    }
                }
            }

            AuthContext.runAs(EmptyAuth) {
                val perms = recordsDao.getRecordPerms(rec.getLocalId())
                assertThat(perms.hasReadPerms()).isFalse()
                assertThat(perms.hasWritePerms()).isFalse()
                assertThrows<RuntimeException> {
                    records.delete(rec)
                }
            }
        }

        assertRecordExists(recDefaultPerms, "default-perms-doc")
        assertRecordExists(recEveryoneWrite, "everyone-write-doc")
    }

    @Test
    fun memberCanReadEditAndDeletePrivateWorkspaceRecord() {
        registerPrivateWorkspaceType()

        workspaceService.setUserWorkspaces("member", setOf("ws-private"))

        val rec = AuthContext.runAsSystem {
            createRecord("text" to "initial")
        }
        setAuthoritiesWithWritePerms(rec, "member")

        AuthContext.runAs("member", listOf(AuthRole.USER, AuthGroup.EVERYONE)) {
            val perms = recordsDao.getRecordPerms(rec.getLocalId())
            assertThat(perms.hasReadPerms()).isTrue()
            assertThat(perms.hasWritePerms()).isTrue()

            assertThat(records.getAtt(rec, "text").asText()).isEqualTo("initial")

            records.mutateAtt(rec, "text", "updated")
            assertThat(records.getAtt(rec, "text").asText()).isEqualTo("updated")

            records.delete(rec)
        }

        assertRecordNotExists(rec)
    }

    @Test
    fun visibleInWorkspacesGrantsReadOnlyAccessWithoutWriteOrDelete() {
        registerPrivateWorkspaceType()

        val rec = AuthContext.runAsSystem {
            createRecord(
                "text" to "shared-doc",
                "secret" to "top-secret",
                DbRecord.ATT_VISIBLE_IN_WORKSPACES to listOf(DbWorkspaceDesc.getRef("ws-viewer"))
            )
        }
        setAuthoritiesWithWritePerms(rec, AuthGroup.EVERYONE, "viewer", "member")
        setAuthoritiesWithAttReadPerms(rec, "secret", "member")
        addAdditionalPermission(rec, "viewer", "create-children")

        workspaceService.setUserWorkspaces("viewer", setOf("ws-viewer"))
        workspaceService.setUserWorkspaces("member", setOf("ws-private"))

        AuthContext.runAs("viewer", listOf(AuthRole.USER, AuthGroup.EVERYONE)) {
            val perms = recordsDao.getRecordPerms(rec.getLocalId())
            assertThat(perms.hasReadPerms()).isTrue()
            assertThat(perms.hasWritePerms()).isFalse()
            assertThat(perms.hasAttReadPerms("text")).isTrue()
            assertThat(perms.hasAttReadPerms("secret")).isFalse()
            assertThat(perms.hasAttWritePerms("text")).isFalse()
            assertThat(perms.getAdditionalPerms()).isEmpty()
            assertThat(perms.getAuthoritiesWithReadPermission()).contains(AuthGroup.EVERYONE)

            val permsByRef = recordsDao.getRecordPerms(rec, "viewer", setOf("viewer", AuthRole.USER, AuthGroup.EVERYONE))
            assertThat(permsByRef.hasReadPerms()).isTrue()
            assertThat(permsByRef.hasWritePerms()).isFalse()
            assertThat(permsByRef.hasAttWritePerms("text")).isFalse()
            assertThat(permsByRef.getAdditionalPerms()).isEmpty()

            assertThat(records.getAtt(rec, "text").asText()).isEqualTo("shared-doc")
            assertThat(records.getAtt(rec, "secret").asJavaObj()).isNull()
            assertThat(records.getAtt(rec, "permissions._has.Read?bool").asBoolean()).isTrue()
            assertThat(records.getAtt(rec, "permissions._has.Write?bool").asBoolean()).isFalse()

            assertThrows<RuntimeException> {
                records.mutateAtt(rec, "text", "modified-by-viewer")
            }
            assertThrows<RuntimeException> {
                records.delete(rec)
            }
        }

        assertRecordExists(rec, "shared-doc")

        // If base permissions deny read, _visibleInWorkspaces must not bypass record-level read permissions
        setAuthoritiesWithReadPerms(rec, "member")
        AuthContext.runAs("viewer", listOf(AuthRole.USER, AuthGroup.EVERYONE)) {
            val perms = recordsDao.getRecordPerms(rec.getLocalId())
            assertThat(perms.hasReadPerms()).isFalse()
            assertThat(perms.hasWritePerms()).isFalse()
            assertThat(records.getAtt(rec, "text").asJavaObj()).isNull()
        }
    }

    @Test
    fun defaultDbPermsComponentWorkspaceIsolationWithoutParent() {
        val nonSystemTypeId = "non-system-private-type"
        records.mutate(
            "emodel/type@",
            mapOf(
                "id" to nonSystemTypeId,
                "system" to false
            )
        )
        val nonSystemDaoCtx = registerType()
            .withId(nonSystemTypeId)
            .withSourceId(nonSystemTypeId)
            .withAttributes(AttributeDef.create().withId("text").build())
            .withWorkspaceScope(WorkspaceScope.PRIVATE)
            .register()

        val systemTypeId = "system-private-type"
        records.mutate(
            "emodel/type@",
            mapOf(
                "id" to systemTypeId,
                "system" to true
            )
        )
        val systemDaoCtx = registerType()
            .withId(systemTypeId)
            .withSourceId(systemTypeId)
            .withAttributes(AttributeDef.create().withId("text").build())
            .withWorkspaceScope(WorkspaceScope.PRIVATE)
            .register()

        val publicTypeId = "non-system-public-type"
        records.mutate(
            "emodel/type@",
            mapOf(
                "id" to publicTypeId,
                "system" to false
            )
        )
        val publicDaoCtx = registerType()
            .withId(publicTypeId)
            .withSourceId(publicTypeId)
            .withAttributes(AttributeDef.create().withId("text").build())
            .withWorkspaceScope(WorkspaceScope.PUBLIC)
            .register()

        val privateRec = AuthContext.runAsSystem {
            nonSystemDaoCtx.createRecord(
                "text" to "priv",
                RecordConstants.ATT_WORKSPACE to "ws-private",
                DbRecord.ATT_VISIBLE_IN_WORKSPACES to listOf(DbWorkspaceDesc.getRef("ws-viewer"))
            )
        }
        val privateSystemRec = AuthContext.runAsSystem {
            systemDaoCtx.createRecord(
                "text" to "sys-priv",
                RecordConstants.ATT_WORKSPACE to "ws-private"
            )
        }
        val defaultWsRec = AuthContext.runAsSystem {
            nonSystemDaoCtx.createRecord(
                "text" to "default-ws",
                RecordConstants.ATT_WORKSPACE to DbRecord.WS_DEFAULT
            )
        }
        val publicRec = AuthContext.runAsSystem {
            publicDaoCtx.createRecord("text" to "pub")
        }

        workspaceService.setUserWorkspaces("outsider", setOf("ws-other"))
        workspaceService.setUserWorkspaces("outsider-admin", setOf("ws-other"))
        workspaceService.setUserWorkspaces("viewer", setOf("ws-viewer"))
        workspaceService.setUserWorkspaces("member", setOf("ws-private"))
        workspaceService.setUserWorkspaces("member-admin", setOf("ws-private"))

        val component = DefaultDbPermsComponent(records, modelServiceFactory.workspaceService)

        // Private workspace: non-member (regular user) -> denied, but hasAtt*Perms preserved (ECOSCOM-5928)
        val outsiderPerms = component.getRecordPerms("outsider", setOf("outsider", AuthRole.USER), privateRec)
        assertThat(outsiderPerms.hasReadPerms()).isFalse()
        assertThat(outsiderPerms.hasWritePerms()).isFalse()
        assertThat(outsiderPerms.getAuthoritiesWithReadPermission()).isEmpty()
        assertThat(outsiderPerms.getAdditionalPerms()).isEmpty()
        assertThat(outsiderPerms.hasAttReadPerms("text")).isTrue()
        assertThat(outsiderPerms.hasAttWritePerms("text")).isTrue()

        // Private workspace: non-member ADMIN -> denied
        val outsiderAdminPerms = component.getRecordPerms(
            "outsider-admin",
            setOf("outsider-admin", AuthRole.ADMIN),
            privateRec
        )
        assertThat(outsiderAdminPerms.hasReadPerms()).isFalse()
        assertThat(outsiderAdminPerms.hasWritePerms()).isFalse()
        assertThat(outsiderAdminPerms.getAuthoritiesWithReadPermission()).isEmpty()
        assertThat(outsiderAdminPerms.getAdditionalPerms()).isEmpty()

        // Private workspace: anonymous / blank user -> denied
        val anonPerms = component.getRecordPerms("", emptySet(), privateRec)
        assertThat(anonPerms.hasReadPerms()).isFalse()
        assertThat(anonPerms.hasWritePerms()).isFalse()

        // Private workspace: _visibleInWorkspaces -> read-only
        val viewerPerms = component.getRecordPerms("viewer", setOf("viewer", AuthRole.USER), privateRec)
        assertThat(viewerPerms.hasReadPerms()).isTrue()
        assertThat(viewerPerms.hasWritePerms()).isFalse()
        assertThat(viewerPerms.getAuthoritiesWithReadPermission()).containsExactly(AuthGroup.EVERYONE)
        assertThat(viewerPerms.getAdditionalPerms()).isEmpty()

        // Private workspace: member (non-system type) -> read & write allowed
        val memberPerms = component.getRecordPerms("member", setOf("member", AuthRole.USER), privateRec)
        assertThat(memberPerms.hasReadPerms()).isTrue()
        assertThat(memberPerms.hasWritePerms()).isTrue()
        assertThat(memberPerms.getAuthoritiesWithReadPermission()).containsExactly(AuthGroup.EVERYONE)
        assertThat(memberPerms.getAdditionalPerms()).containsExactly(DbRecPermsValue.ADDITIONAL_PERMS_ALL)

        // Private workspace: member vs member-admin on system type
        val memberSysPerms = component.getRecordPerms("member", setOf("member", AuthRole.USER), privateSystemRec)
        assertThat(memberSysPerms.hasReadPerms()).isTrue()
        assertThat(memberSysPerms.hasWritePerms()).isFalse()

        val memberAdminSysPerms = component.getRecordPerms(
            "member-admin",
            setOf("member-admin", AuthRole.ADMIN),
            privateSystemRec
        )
        assertThat(memberAdminSysPerms.hasReadPerms()).isTrue()
        assertThat(memberAdminSysPerms.hasWritePerms()).isTrue()

        // Private workspace: SYSTEM -> allowed
        val systemPerms = component.getRecordPerms(
            AuthUser.SYSTEM,
            setOf(AuthUser.SYSTEM, AuthRole.SYSTEM),
            privateRec
        )
        assertThat(systemPerms.hasReadPerms()).isTrue()
        assertThat(systemPerms.hasWritePerms()).isTrue()
        assertThat(systemPerms.getAuthoritiesWithReadPermission()).containsExactly(AuthGroup.EVERYONE)
        assertThat(systemPerms.getAdditionalPerms()).containsExactly(DbRecPermsValue.ADDITIONAL_PERMS_ALL)

        // Private workspace: matching ws_system -> allowed
        workspaceService.impl.runAsWsSystem("ws-private") {
            val auth = AuthContext.getCurrentRunAsAuth()
            val wsSysPerms = component.getRecordPerms(
                auth.getUser(),
                auth.getAuthorities().toSet() + auth.getUser(),
                privateRec
            )
            assertThat(wsSysPerms.hasReadPerms()).isTrue()
            assertThat(wsSysPerms.hasWritePerms()).isTrue()
            assertThat(wsSysPerms.getAuthoritiesWithReadPermission()).containsExactly(AuthGroup.EVERYONE)
            assertThat(wsSysPerms.getAdditionalPerms()).containsExactly(DbRecPermsValue.ADDITIONAL_PERMS_ALL)
        }

        // Private workspace: foreign ws_system -> denied
        workspaceService.impl.runAsWsSystem("ws-other") {
            val auth = AuthContext.getCurrentRunAsAuth()
            val otherWsSysPerms = component.getRecordPerms(
                auth.getUser(),
                auth.getAuthorities().toSet() + auth.getUser(),
                privateRec
            )
            assertThat(otherWsSysPerms.hasReadPerms()).isFalse()
            assertThat(otherWsSysPerms.hasWritePerms()).isFalse()
            assertThat(otherWsSysPerms.getAuthoritiesWithReadPermission()).isEmpty()
            assertThat(otherWsSysPerms.getAdditionalPerms()).isEmpty()
        }

        // Global / default workspaces -> existing behavior preserved
        for (globalRec in listOf(defaultWsRec, publicRec)) {
            val globalPerms = component.getRecordPerms("outsider", setOf("outsider", AuthRole.USER), globalRec)
            assertThat(globalPerms.hasReadPerms()).isTrue()
            assertThat(globalPerms.hasWritePerms()).isTrue()
            assertThat(globalPerms.getAuthoritiesWithReadPermission()).containsExactly(AuthGroup.EVERYONE)
            assertThat(globalPerms.getAdditionalPerms()).containsExactly(DbRecPermsValue.ADDITIONAL_PERMS_ALL)
        }
    }

    @Test
    fun mutationFromParentDeleteBypassIsBlockedWithoutParentWritePerms() {
        registerPrivateWorkspaceType()

        workspaceService.setUserWorkspaces("user", setOf("ws-private"))
        workspaceService.setUserWorkspaces("owner", setOf("ws-private"))

        val parent = AuthContext.runAsSystem {
            createRecord("text" to "parent")
        }
        val child = AuthContext.runAsSystem {
            createRecord(
                "text" to "child",
                RecordConstants.ATT_PARENT to parent,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }
        val grandChild = AuthContext.runAsSystem {
            createRecord(
                "text" to "grandchild",
                RecordConstants.ATT_PARENT to child,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }

        // user has WRITE on child & grandchild, but only READ on parent
        setAuthoritiesWithReadPerms(parent, "user", "owner")
        setAuthoritiesWithWritePerms(parent, "owner")
        setAuthoritiesWithWritePerms(child, "user", "owner")
        setAuthoritiesWithWritePerms(grandChild, "user", "owner")

        // Spoofed __mutationFromParent + _parent=null must be rejected
        AuthContext.runAs("user", listOf(AuthRole.USER)) {
            val ex = assertThrows<I18nRuntimeException> {
                records.mutate(
                    child,
                    mapOf(
                        RecMutAssocHandler.MUTATION_FROM_PARENT_FLAG to true,
                        RecordConstants.ATT_PARENT to null
                    )
                )
            }
            assertThat(ex.message).contains("Permissions Denied. You can't delete record")
        }

        // Child, grandchild, and parent's childAssoc must all remain intact
        assertRecordExists(parent, "parent")
        assertRecordExists(child, "child")
        assertRecordExists(grandChild, "grandchild")
        AuthContext.runAsSystem {
            assertThat(records.getAtt(parent, "childAssoc[]?id").asList(EntityRef::class.java))
                .containsExactly(child)
            assertThat(records.getAtt(child, "childAssoc[]?id").asList(EntityRef::class.java))
                .containsExactly(grandChild)
        }

        // Legitimate removal via parent mutation by user with parent write perms still works
        AuthContext.runAs("owner", listOf(AuthRole.USER)) {
            records.mutateAtt(parent, "att_rem_childAssoc", child)
        }
        assertRecordExists(parent, "parent")
        assertRecordNotExists(child)
        assertRecordNotExists(grandChild)
        AuthContext.runAsSystem {
            assertThat(records.getAtt(parent, "childAssoc[]?id").asList(EntityRef::class.java))
                .isEmpty()
        }

        // Direct __mutationFromParent by user with write perms on local parent + childAssoc
        // must also notify parent so no dangling link remains in parent.childAssoc
        val child2 = AuthContext.runAsSystem {
            createRecord(
                "text" to "child2",
                RecordConstants.ATT_PARENT to parent,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }
        setAuthoritiesWithWritePerms(child2, "owner")
        AuthContext.runAs("owner", listOf(AuthRole.USER)) {
            records.mutate(
                child2,
                mapOf(
                    RecMutAssocHandler.MUTATION_FROM_PARENT_FLAG to true,
                    RecordConstants.ATT_PARENT to null
                )
            )
        }
        assertRecordNotExists(child2)
        AuthContext.runAsSystem {
            assertThat(records.getAtt(parent, "childAssoc[]?id").asList(EntityRef::class.java))
                .isEmpty()
        }

        // Legitimate cascade delete of parent still works
        val child3 = AuthContext.runAsSystem {
            createRecord(
                "text" to "child3",
                RecordConstants.ATT_PARENT to parent,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }
        val grandChild3 = AuthContext.runAsSystem {
            createRecord(
                "text" to "grandchild3",
                RecordConstants.ATT_PARENT to child3,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }
        setAuthoritiesWithWritePerms(child3, "owner")
        setAuthoritiesWithWritePerms(grandChild3, "owner")

        AuthContext.runAs("owner", listOf(AuthRole.USER)) {
            records.delete(parent)
        }
        assertRecordNotExists(parent)
        assertRecordNotExists(child3)
        assertRecordNotExists(grandChild3)
    }

    @Test
    fun parentDroppingRegistryIsCleanedUpOnFailureInSameTxn() {
        registerPrivateWorkspaceType()

        workspaceService.setUserWorkspaces("owner", setOf("ws-private"))

        val parent = AuthContext.runAsSystem { createRecord("text" to "parent") }
        val child = AuthContext.runAsSystem {
            createRecord(
                "text" to "child",
                RecordConstants.ATT_PARENT to parent,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }
        // owner has write on parent, but NOT on child -> delete inside updateParentRefOfChildren fails
        setAuthoritiesWithWritePerms(parent, "owner")
        setAuthoritiesWithReadPerms(child, "owner")
        setAuthoritiesWithWritePerms(child, "someone-else")

        AuthContext.runAs("owner", listOf(AuthRole.USER)) {
            TxnContext.doInTxn {
                assertThrows<RuntimeException> {
                    RecMutAssocHandler.updateParentRefOfChildren(
                        records,
                        parent,
                        "childAssoc",
                        listOf(child),
                        add = false
                    )
                }
                assertThat(RecMutAssocHandler.isParentDroppingChildInCurrentTxn(parent, child)).isFalse()
            }
        }

        assertRecordExists(child, "child")
    }

    @Test
    fun mutationFromParentDeleteIsBlockedWhenParentAssocAttIsProtected() {
        registerPrivateWorkspaceType()

        workspaceService.setUserWorkspaces("user", setOf("ws-private"))
        workspaceService.setUserWorkspaces("owner", setOf("ws-private"))

        val parent = AuthContext.runAsSystem {
            createRecord("text" to "parent")
        }
        val child = AuthContext.runAsSystem {
            createRecord(
                "text" to "child",
                RecordConstants.ATT_PARENT to parent,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }
        val grandChild = AuthContext.runAsSystem {
            createRecord(
                "text" to "grandchild",
                RecordConstants.ATT_PARENT to child,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }

        // user has record-level WRITE on parent and child, but childAssoc attribute on parent is protected for user
        setAuthoritiesWithWritePerms(parent, "user", "owner")
        setAuthoritiesWithAttWritePerms(parent, "childAssoc", "owner")
        setAuthoritiesWithWritePerms(child, "user", "owner")
        setAuthoritiesWithWritePerms(grandChild, "user", "owner")

        AuthContext.runAs("user", listOf(AuthRole.USER)) {
            assertThat(records.getAtt(parent, "_edge.childAssoc.protected?bool").asBoolean()).isTrue()

            val ex = assertThrows<I18nRuntimeException> {
                records.mutate(
                    child,
                    mapOf(
                        RecMutAssocHandler.MUTATION_FROM_PARENT_FLAG to true,
                        RecordConstants.ATT_PARENT to null
                    )
                )
            }
            assertThat(ex.message).contains("Permissions Denied. You can't delete record")
        }

        assertRecordExists(parent, "parent")
        assertRecordExists(child, "child")
        assertRecordExists(grandChild, "grandchild")
        AuthContext.runAsSystem {
            assertThat(records.getAtt(parent, "childAssoc[]?id").asList(EntityRef::class.java))
                .containsExactly(child)
        }

        // owner has write on both parent and childAssoc -> normal removal via parent succeeds
        AuthContext.runAs("owner", listOf(AuthRole.USER)) {
            assertThat(records.getAtt(parent, "_edge.childAssoc.protected?bool").asBoolean()).isFalse()
            records.mutateAtt(parent, "att_rem_childAssoc", child)
        }
        assertRecordNotExists(child)
        assertRecordNotExists(grandChild)
        AuthContext.runAsSystem {
            assertThat(records.getAtt(parent, "childAssoc[]?id").asList(EntityRef::class.java))
                .isEmpty()
        }
    }

    @Test
    fun releaseChildControlAttCannotBypassParentPermsWhileLegitimateDetachStillWorks() {
        registerPrivateWorkspaceType()

        workspaceService.setUserWorkspaces("user", setOf("ws-private"))
        workspaceService.setUserWorkspaces("owner", setOf("ws-private"))

        val parent = AuthContext.runAsSystem {
            createRecord("text" to "parent")
        }
        val child = AuthContext.runAsSystem {
            createRecord(
                "text" to "child",
                RecordConstants.ATT_PARENT to parent,
                RecordConstants.ATT_PARENT_ATT to "childAssoc"
            )
        }
        val detachableChild = AuthContext.runAsSystem {
            createRecord(
                "text" to "detachable",
                RecordConstants.ATT_PARENT to parent,
                RecordConstants.ATT_PARENT_ATT to "detachableAssoc"
            )
        }

        // user has WRITE on child & detachableChild, but only READ on parent
        setAuthoritiesWithReadPerms(parent, "user", "owner")
        setAuthoritiesWithWritePerms(parent, "owner")
        setAuthoritiesWithWritePerms(child, "user", "owner")
        setAuthoritiesWithWritePerms(detachableChild, "user", "owner")

        // Spoofed __releaseChild by user without parent write perms must be rejected
        AuthContext.runAs("user", listOf(AuthRole.USER)) {
            val ex = assertThrows<RuntimeException> {
                records.mutate(
                    child,
                    mapOf(
                        RecMutAssocHandler.MUTATION_FROM_PARENT_FLAG to true,
                        DbRecordsControlAtts.RELEASE_CHILD to true,
                        RecordConstants.ATT_PARENT to null,
                        RecordConstants.ATT_PARENT_ATT to null
                    )
                )
            }
            assertThat(ex.message).contains(DbRecordsControlAtts.RELEASE_CHILD)
        }

        // Direct __releaseChild even by owner (bypassing parent) must be rejected for local parent
        AuthContext.runAs("owner", listOf(AuthRole.USER)) {
            val ex = assertThrows<RuntimeException> {
                records.mutate(
                    child,
                    mapOf(
                        RecMutAssocHandler.MUTATION_FROM_PARENT_FLAG to true,
                        DbRecordsControlAtts.RELEASE_CHILD to true,
                        RecordConstants.ATT_PARENT to null,
                        RecordConstants.ATT_PARENT_ATT to null
                    )
                )
            }
            assertThat(ex.message).contains(DbRecordsControlAtts.RELEASE_CHILD)
        }

        // Parent link and child._parent must remain intact
        AuthContext.runAsSystem {
            assertThat(records.getAtt(child, "${RecordConstants.ATT_PARENT}?id").asText())
                .isEqualTo(parent.toString())
            assertThat(records.getAtt(child, RecordConstants.ATT_PARENT_ATT).asText())
                .isEqualTo("childAssoc")
            assertThat(records.getAtt(parent, "childAssoc[]?id").asList(EntityRef::class.java))
                .containsExactly(child)
        }

        // Legitimate detach via parent mutation on allowChildDetach=true association still works for non-system user
        AuthContext.runAs("owner", listOf(AuthRole.USER)) {
            records.mutateAtt(parent, "att_rem_detachableAssoc", detachableChild)
        }
        assertRecordExists(detachableChild, "detachable")
        AuthContext.runAsSystem {
            assertThat(records.getAtt(detachableChild, "${RecordConstants.ATT_PARENT}?id").asText()).isEmpty()
            assertThat(records.getAtt(parent, "detachableAssoc[]?id").asList(EntityRef::class.java)).isEmpty()
        }
    }
}
