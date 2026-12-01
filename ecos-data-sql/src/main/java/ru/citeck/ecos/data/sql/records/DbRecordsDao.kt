package ru.citeck.ecos.data.sql.records

import io.github.oshai.kotlinlogging.KotlinLogging
import ru.citeck.ecos.commons.data.ObjectData
import ru.citeck.ecos.commons.exception.I18nRuntimeException
import ru.citeck.ecos.context.lib.auth.AuthContext
import ru.citeck.ecos.data.sql.columnmeta.DbColumnSemanticType
import ru.citeck.ecos.data.sql.columnmeta.DbExpectedAttTypes
import ru.citeck.ecos.data.sql.content.DbContentService
import ru.citeck.ecos.data.sql.content.storage.EcosContentStorageConfig
import ru.citeck.ecos.data.sql.context.DbSchemaContext
import ru.citeck.ecos.data.sql.context.DbTableContext
import ru.citeck.ecos.data.sql.dto.DbTableRef
import ru.citeck.ecos.data.sql.ecostype.DbEcosModelService
import ru.citeck.ecos.data.sql.meta.table.dto.DbTableMetaDto
import ru.citeck.ecos.data.sql.records.assocs.DbAssocsService
import ru.citeck.ecos.data.sql.records.computed.DbComputedAttsComponent
import ru.citeck.ecos.data.sql.records.dao.DbRecordsDaoCtx
import ru.citeck.ecos.data.sql.records.dao.DbRecordsDaoCtxAware
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecPermsValue
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecord
import ru.citeck.ecos.data.sql.records.dao.content.DbRecordsContentDao
import ru.citeck.ecos.data.sql.records.dao.mutate.RecMutAssocHandler
import ru.citeck.ecos.data.sql.records.listener.*
import ru.citeck.ecos.data.sql.records.perms.DbPermsComponent
import ru.citeck.ecos.data.sql.records.perms.DbRecordPermsContext
import ru.citeck.ecos.data.sql.records.refs.DbGlobalRefCalculator
import ru.citeck.ecos.data.sql.records.refs.DbRecordRefService
import ru.citeck.ecos.data.sql.records.refs.DefaultDbGlobalRefCalculator
import ru.citeck.ecos.data.sql.remote.DbRecordsRemoteActionsClient
import ru.citeck.ecos.data.sql.repo.entity.DbEntity
import ru.citeck.ecos.data.sql.service.DbDataService
import ru.citeck.ecos.model.lib.ModelServiceFactory
import ru.citeck.ecos.model.lib.type.dto.QueryPermsPolicy
import ru.citeck.ecos.model.lib.type.dto.TypeInfo
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.records3.RecordsServiceFactory
import ru.citeck.ecos.records3.record.atts.dto.LocalRecordAtts
import ru.citeck.ecos.records3.record.atts.value.AttValue
import ru.citeck.ecos.records3.record.dao.AbstractRecordsDao
import ru.citeck.ecos.records3.record.dao.atts.RecordsAttsDao
import ru.citeck.ecos.records3.record.dao.delete.DelStatus
import ru.citeck.ecos.records3.record.dao.delete.RecordsDeleteDao
import ru.citeck.ecos.records3.record.dao.mutate.RecordMutateDao
import ru.citeck.ecos.records3.record.dao.query.RecordsQueryDao
import ru.citeck.ecos.records3.record.dao.query.RecsGroupQueryDao
import ru.citeck.ecos.records3.record.dao.query.dto.query.RecordsQuery
import ru.citeck.ecos.records3.record.dao.query.dto.res.RecsQueryRes
import ru.citeck.ecos.txn.lib.TxnContext
import ru.citeck.ecos.webapp.api.constants.AppName
import ru.citeck.ecos.webapp.api.content.EcosContentData
import ru.citeck.ecos.webapp.api.content.EcosContentWriter
import ru.citeck.ecos.webapp.api.entity.EntityRef
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.collections.ArrayList

class DbRecordsDao(
    private val config: DbRecordsDaoConfig,
    private val modelServices: ModelServiceFactory,
    private val dataService: DbDataService<DbEntity>,
    private val permsComponent: DbPermsComponent,
    private val computedAttsComponent: DbComputedAttsComponent?,
    private val globalRefCalculator: DbGlobalRefCalculator?,
    private val onInitialized: () -> Unit = {}
) : AbstractRecordsDao(),
    RecordsAttsDao,
    RecordsQueryDao,
    RecordMutateDao,
    RecordsDeleteDao,
    RecsGroupQueryDao {

    companion object {
        private val log = KotlinLogging.logger {}
    }

    private lateinit var ecosTypeService: DbEcosModelService
    private lateinit var daoCtx: DbRecordsDaoCtx
    private val daoCtxInitialized = AtomicBoolean(false)

    private val tableContext: DbTableContext = dataService.getTableContext()
    private val recordRefService: DbRecordRefService = tableContext.getRecordRefsService()
    private val assocsService: DbAssocsService = tableContext.getAssocsService()
    private val contentService: DbContentService = tableContext.getContentService()

    private val listeners: MutableList<DbRecordsListener> = CopyOnWriteArrayList()

    private var defaultContentStorage: EcosContentStorageConfig? = null

    fun uploadFile(
        ecosType: String? = null,
        name: String? = null,
        mimeType: String? = null,
        encoding: String? = null,
        attributes: ObjectData? = null,
        writer: (EcosContentWriter) -> Unit
    ): EntityRef {
        return daoCtx.contentDao.uploadFile(ecosType, name, mimeType, encoding, attributes, writer)
    }

    @JvmOverloads
    fun getContent(recordId: String, attribute: String = "", index: Int = 0): EcosContentData? {
        return daoCtx.contentDao.getContent(recordId, attribute, index)
    }

    fun getContentDao(): DbRecordsContentDao {
        return daoCtx.contentDao
    }

    fun runMigrations(typeRef: EntityRef, mock: Boolean = true, diff: Boolean = true): List<String> {
        return TxnContext.doInTxn {
            val typeInfo = getRecordsTypeInfo(typeRef) ?: error("Type is null. Migration can't be executed")
            val attColumns = ecosTypeService.getColumnsForTypes(listOf(typeInfo))
            val attTypes = DbExpectedAttTypes(
                attColumns.associate { it.column.name to DbColumnSemanticType.Model(it.attribute.type) },
                attColumns.filter { DbRecordsUtils.isChildAssocAttribute(it.attribute) }
                    .mapTo(LinkedHashSet()) { it.column.name }
            ) {
                val tableAttTypes = ecosTypeService.getTableAttTypes(typeInfo)
                DbExpectedAttTypes.ConflictsInfo(tableAttTypes.conflicts, tableAttTypes.groupingMayBeOverBroad)
            }
            dataService.resetColumnsCache()
            val migrations = ArrayList(dataService.runMigrations(attColumns.map { it.column }, attTypes, mock, diff))
            migrations
        }
    }

    fun updatePermissions(records: List<String>) {
        daoCtx.permsDao.updatePermissions(records)
    }

    fun getRecordsDaoCtx(): DbRecordsDaoCtx {
        return daoCtx
    }

    /**
     * The schema this dao's records live in, and with it everything that belongs to a schema rather
     * than to a dao - the content rows, the upload sessions, the storage service. Answered here so
     * that a caller holding a dao can reach schema-level state without walking a chain of contexts
     * to find it.
     */
    fun getSchemaCtx(): DbSchemaContext {
        return daoCtx.tableCtx.getSchemaCtx()
    }

    fun getTableRef(): DbTableRef {
        return daoCtx.tableRef
    }

    /**
     * The type this DAO stores, as configured. Unlike [getRecordsTypeRef] this never falls back to
     * a record's own type: the model-change index groups DAOs by what they were declared to hold.
     */
    fun getTypeRef(): EntityRef {
        return config.typeRef
    }

    fun getTableMeta(): DbTableMetaDto {
        return dataService.getTableMeta()
    }

    private fun getRecordsTypeInfo(typeRef: EntityRef): TypeInfo? {
        val type = getRecordsTypeRef(typeRef)
        if (EntityRef.isEmpty(type)) {
            log.warn { "Type is not defined for Records DAO" }
            return null
        }
        return ecosTypeService.getTypeInfo(type.getLocalId())
    }

    private fun getRecordsTypeRef(typeRef: EntityRef): EntityRef {
        return if (EntityRef.isEmpty(typeRef)) {
            config.typeRef
        } else {
            typeRef
        }
    }

    override fun getRecordsAtts(recordIds: List<String>): List<AttValue> {
        return daoCtx.attsDao.getRecordsAtts(recordIds)
    }

    override fun queryRecords(recsQuery: RecordsQuery): RecsQueryRes<DbRecord> {
        return TxnContext.doInTxn(readOnly = true) {
            daoCtx.queryDao.queryRecords(recsQuery)
        }
    }

    override fun delete(recordIds: List<String>): List<DelStatus> {
        return delete(recordIds, true)
    }

    private fun delete(recordIds: List<String>, notifyParent: Boolean): List<DelStatus> {

        if (!config.deletable) {
            error("Records DAO is not deletable. Records can't be deleted: '$recordIds'")
        }
        return TxnContext.doInTxn {
            if (!AuthContext.isRunAsSystem()) {
                recordIds.forEach {
                    val recordPerms = getRecordPerms(it)
                    if (!recordPerms.hasWritePerms()) {
                        throw I18nRuntimeException(
                            "ecos-data.permission-denied.delete",
                            mapOf("recordRef" to daoCtx.getGlobalRef(it))
                        )
                    }
                }
            }
            daoCtx.deleteDao.delete(recordIds, daoCtx.getRecsCurrentlyInDeletion(), notifyParent)
        }
    }

    override fun mutate(record: LocalRecordAtts): String {
        if (record.id.isNotEmpty() &&
            record.getAtt(RecMutAssocHandler.MUTATION_FROM_PARENT_FLAG).asBoolean() &&
            record.hasAtt(RecordConstants.ATT_PARENT) &&
            record.getAtt(RecordConstants.ATT_PARENT).isNull() &&
            !record.getAtt(DbRecordsControlAtts.RELEASE_CHILD).asBoolean()
        ) {
            return TxnContext.doInTxn {
                val entity = dataService.doWithPermsPolicy(QueryPermsPolicy.PUBLIC) {
                    dataService.findByExtId(record.id, emptyMap())
                }
                if (entity != null) {
                    val notifyParent = resolveMutationFromParentDeleteNotifyParent(record.id, entity)
                    delete(listOf(record.id), notifyParent)
                    record.id
                } else {
                    daoCtx.mutateDao.mutate(record)
                }
            }
        }
        return daoCtx.mutateDao.mutate(record)
    }

    private fun resolveMutationFromParentDeleteNotifyParent(recordId: String, entity: DbEntity): Boolean {
        if (AuthContext.isRunAsSystem()) {
            return false
        }
        val parentRefId = entity.attributes[RecordConstants.ATT_PARENT] as? Long
        if (parentRefId == null || parentRefId < 0L) {
            return false
        }
        val parentRef = daoCtx.recordRefService.getEntityRefById(parentRefId)
        if (EntityRef.isEmpty(parentRef) || parentRef.getAppName() == AppName.ALFRESCO) {
            return false
        }
        if (daoCtx.workspaceService.isRunAsSystemOrWsSystem(DbRecord(daoCtx, entity).getWorkspaceId())) {
            return false
        }
        if (isParentDroppingChildInCurrentTxn(parentRef, recordId, entity)) {
            return false
        }
        val childGlobalRef = daoCtx.getGlobalRef(recordId)
        if (!hasParentAssocWritePerms(parentRef, entity)) {
            throw I18nRuntimeException(
                "ecos-data.permission-denied.delete",
                mapOf("recordRef" to childGlobalRef)
            )
        }
        // For a local parent that is NOT dropping this child in the current transaction,
        // notifyParent=true ensures parent.<parentAtt> is cleaned up instead of leaving a dangling reference.
        return isLocalParentRef(parentRef)
    }

    internal fun isLocalParentRef(parentRef: EntityRef): Boolean {
        val parentAppName = parentRef.getAppName()
        return parentAppName.isEmpty() || parentAppName == daoCtx.appName
    }

    internal fun isParentDroppingChildInCurrentTxn(
        parentRef: EntityRef,
        recordId: String,
        entity: DbEntity
    ): Boolean {
        val normalizedParentRef = parentRef.withDefaultAppName(daoCtx.appName)
        val childGlobalRef = daoCtx.getGlobalRef(recordId)
        if (RecMutAssocHandler.isParentDroppingChildInCurrentTxn(parentRef, childGlobalRef) ||
            RecMutAssocHandler.isParentDroppingChildInCurrentTxn(normalizedParentRef, childGlobalRef)
        ) {
            return true
        }
        if (entity.refId >= 0L) {
            val childRefById = daoCtx.recordRefService.getEntityRefById(entity.refId)
            val normalizedChildRefById = childRefById.withDefaultAppName(daoCtx.appName)
            return RecMutAssocHandler.isParentDroppingChildInCurrentTxn(parentRef, childRefById) ||
                RecMutAssocHandler.isParentDroppingChildInCurrentTxn(normalizedParentRef, childRefById) ||
                RecMutAssocHandler.isParentDroppingChildInCurrentTxn(normalizedParentRef, normalizedChildRefById)
        }
        return false
    }

    internal fun hasParentAssocWritePerms(parentRef: EntityRef, entity: DbEntity): Boolean {
        val parentAttId = entity.attributes[RecordConstants.ATT_PARENT_ATT] as? Long
        val parentAtt = if (parentAttId != null && parentAttId >= 0L) {
            daoCtx.assocsService.getAttById(parentAttId)
        } else {
            ""
        }
        val writeAtt = "${DbRecord.ATT_PERMISSIONS}._has.${DbRecPermsValue.PERMS_WRITE}?bool!false"
        val protectedAtt = if (parentAtt.isNotBlank()) {
            "${RecordConstants.ATT_EDGE}.$parentAtt.protected?bool!false"
        } else {
            null
        }
        val attsToReq = if (protectedAtt != null) {
            listOf(writeAtt, protectedAtt)
        } else {
            listOf(writeAtt)
        }
        val parentPermsAtts = daoCtx.recordsService.getAtts(parentRef, attsToReq)
        val hasParentWritePerms = parentPermsAtts.getAtt(writeAtt).asBoolean()
        if (!hasParentWritePerms) {
            return false
        }
        return protectedAtt == null || !parentPermsAtts.getAtt(protectedAtt).asBoolean()
    }

    fun getRecordPerms(record: Any): DbRecordPermsContext {
        return daoCtx.permsDao.getRecordPerms(record)
    }

    fun getRecordPerms(record: Any, user: String, authorities: Set<String>): DbRecordPermsContext {
        return daoCtx.permsDao.getRecordPerms(record, user, authorities)
    }

    @Synchronized
    fun setDefaultContentStorage(storage: EcosContentStorageConfig?) {
        defaultContentStorage = storage
        if (daoCtxInitialized.get()) {
            daoCtx.contentDao.setDefaultContentStorage(storage)
        }
    }

    override fun getId(): String {
        return config.id
    }

    @Synchronized
    fun addListener(listener: DbRecordsListener) {
        this.listeners.add(listener)
        if (daoCtxInitialized.get() && listener is DbRecordsDaoCtxAware) {
            listener.setRecordsDaoCtx(daoCtx)
        }
    }

    fun removeListener(listener: DbRecordsListener) {
        this.listeners.remove(listener)
    }

    @Synchronized
    override fun setRecordsServiceFactory(serviceFactory: RecordsServiceFactory) {
        super.setRecordsServiceFactory(serviceFactory)

        val dataSourceCtx = dataService.getTableContext().getSchemaCtx().dataSourceCtx
        val remoteActionsClient: DbRecordsRemoteActionsClient? = dataSourceCtx.remoteActionsClient

        ecosTypeService = DbEcosModelService(modelServices)
        val appName = serviceFactory.webappProps.appName

        daoCtx = DbRecordsDaoCtx(
            appName,
            getId(),
            dataService.getTableRef(),
            dataService.getTableContext(),
            config,
            dataService,
            contentService,
            recordRefService,
            ecosTypeService,
            serviceFactory.recordsService,
            serviceFactory.attSchemaWriter,
            serviceFactory.getEcosWebAppApi()?.getContentApi(),
            listeners,
            this,
            serviceFactory.attValuesConverter,
            serviceFactory.getEcosWebAppApi()?.getWebClientApi(),
            modelServices.delegationService,
            assocsService,
            globalRefCalculator ?: DefaultDbGlobalRefCalculator(),
            dataSourceCtx.converter,
            remoteActionsClient,
            computedAttsComponent,
            serviceFactory,
            permsComponent,
            modelServices.workspaceService
        )
        daoCtx.contentDao.setDefaultContentStorage(defaultContentStorage)
        daoCtxInitialized.set(true)
        listeners.forEach {
            if (it is DbRecordsDaoCtxAware) {
                it.setRecordsDaoCtx(daoCtx)
            }
        }
        onInitialized()
        // Last, and after the listeners: publishing this table is what lets a concurrent drain
        // mutate a record of it, and a dao whose DbRecordsDaoCtxAware listeners have not been wired
        // yet would put that mutation through half a dao. See DbSchemaContext.registerRecordsService
        // for what the background column migration needs it for - the `_parent`/`_parentAtt`
        // back-reference of a child association arriving in or leaving
        // this table.
        dataService.getTableContext().getSchemaCtx().registerRecordsService(
            dataService.getTableRef().table,
            serviceFactory.recordsService
        )
        // Same reasoning, one level up: a model change resolved through the index must not reach a
        // dao whose listeners are not wired yet, so this is the last thing that happens here.
        dataSourceCtx.recordsDaoIndex.register(this, daoCtx.recordsService)
        // And only then the subscription, for the third time the same reason: the first event may
        // arrive on the publishing thread before this method returns, and what it reaches has to be
        // an index that already holds this dao. Idempotent - one subscription per data source,
        // whichever dao registers first.
        dataSourceCtx.modelChangeQueue.subscribeToTypeChanges(modelServices.typesRepo)
    }
}
