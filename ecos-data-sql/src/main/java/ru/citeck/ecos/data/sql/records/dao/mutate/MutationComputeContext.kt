package ru.citeck.ecos.data.sql.records.dao.mutate

import ru.citeck.ecos.commons.data.DataValue
import ru.citeck.ecos.commons.data.ObjectData
import ru.citeck.ecos.data.sql.dto.DbColumnDef
import ru.citeck.ecos.data.sql.dto.DbColumnType
import ru.citeck.ecos.data.sql.ecostype.EcosAttColumnDef
import ru.citeck.ecos.data.sql.records.dao.DbRecordsDaoCtx
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecord
import ru.citeck.ecos.model.lib.attributes.dto.AttributeDef
import ru.citeck.ecos.model.lib.attributes.dto.AttributeType
import ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttDef
import ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttStoringType
import ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttType
import ru.citeck.ecos.model.lib.type.dto.TypeInfo
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.webapp.api.entity.EntityRef

class MutationComputeContext(
    val daoCtx: DbRecordsDaoCtx,
    val counterAttsToUpdate: Set<String>,
    val disableCounters: Boolean = false
) {
    companion object {
        private const val COUNTER_CONFIG_TEMPLATE_KEY = "numTemplateRef"
    }

    val preCalculatedComputedAtts: MutableMap<String, Any?> = HashMap()

    fun preFillDisabledCounters(
        typeInfo: TypeInfo,
        attributes: ObjectData,
        typeAttColumnsByAtt: Map<String, EcosAttColumnDef> = emptyMap()
    ) {
        if (!disableCounters) {
            return
        }
        if (EntityRef.isNotEmpty(typeInfo.numTemplateRef)) {
            preCalculatedComputedAtts[RecordConstants.ATT_DOC_NUM] = extractCounterValue(
                attributes = attributes,
                attId = RecordConstants.ATT_DOC_NUM,
                column = DbRecord.DOC_NUM_COLUMN
            )
        }
        for (attribute in typeInfo.model.getAllAttributes()) {
            if (attribute.computed.type == ComputedAttType.COUNTER) {
                preCalculatedComputedAtts[attribute.id] = extractCounterValue(
                    attributes = attributes,
                    attId = attribute.id,
                    column = typeAttColumnsByAtt[attribute.id]?.column
                )
            }
        }
    }

    fun convertDisabledCounterValue(rawValue: DataValue, attId: String, attType: AttributeType): Any? {
        if (rawValue.isNull() || (rawValue.isTextual() && rawValue.asText().isBlank())) {
            return null
        }
        val columnType = when {
            attId == RecordConstants.ATT_DOC_NUM -> DbRecord.DOC_NUM_COLUMN.type
            attType == AttributeType.NUMBER -> DbColumnType.DOUBLE
            attType == AttributeType.TEXT -> DbColumnType.TEXT
            else -> null
        }
        return if (columnType != null) {
            convertForColumn(rawValue, multiple = false, columnType = columnType)
        } else {
            rawValue.asJavaObj()
        }
    }

    private fun extractCounterValue(attributes: ObjectData, attId: String, column: DbColumnDef?): Any? {
        if (!attributes.has(attId)) {
            return null
        }
        val value = attributes[attId]
        if (value.isNull() || (value.isTextual() && value.asText().isBlank())) {
            return null
        }
        if (column == null) {
            return value.asJavaObj()
        }
        return convertForColumn(value, column.multiple, column.type)
    }

    private fun convertForColumn(value: DataValue, multiple: Boolean, columnType: DbColumnType): Any? {
        val converted = daoCtx.mutConverter.convert(value, multiple, columnType) ?: return null
        if (converted is String && converted.isBlank()) {
            return null
        }
        if (converted is Double) {
            val longVal = converted.toLong()
            if (longVal.toDouble() == converted) {
                return longVal
            }
        }
        return converted
    }

    fun createDocNumAttDef(templateRef: EntityRef): AttributeDef {
        val config = ObjectData.create()
        config[COUNTER_CONFIG_TEMPLATE_KEY] = templateRef
        return AttributeDef.create()
            .withId(RecordConstants.ATT_DOC_NUM)
            .withType(AttributeType.NUMBER)
            .withComputed(
                ComputedAttDef.create()
                    .withType(ComputedAttType.COUNTER)
                    .withConfig(config)
                    .withStoringType(ComputedAttStoringType.ON_CREATE)
                    .build()
            ).build()
    }

    fun updateCountersIfRequired(record: Any, atts: ObjectData, typeInfo: TypeInfo) {

        daoCtx.computedAttsComponent ?: return
        if (counterAttsToUpdate.isEmpty()) return

        val attDefById = typeInfo.model.attributes.associateBy { it.id }
        for (counterAtt in counterAttsToUpdate) {
            val attDef = if (counterAtt == RecordConstants.ATT_DOC_NUM) {
                if (typeInfo.numTemplateRef.isEmpty()) continue
                createDocNumAttDef(typeInfo.numTemplateRef)
            } else {
                attDefById[counterAtt] ?: continue
            }
            if (attDef.computed.type != ComputedAttType.COUNTER) {
                continue
            }
            val computedDef = if (attDef.computed.storingType == ComputedAttStoringType.ON_EMPTY) {
                attDef.computed.copy { storingType = ComputedAttStoringType.ON_MUTATE }
            } else {
                attDef.computed
            }
            atts[counterAtt] = calculateAtt(
                record = record,
                attId = counterAtt,
                attributeType = attDef.type,
                attComputedDef = computedDef
            )
        }
    }

    fun calculateAtt(record: Any, attId: String, attributeType: AttributeType, attComputedDef: ComputedAttDef): Any? {
        if (preCalculatedComputedAtts.containsKey(attId)) {
            return preCalculatedComputedAtts[attId]
        }
        if (disableCounters && attComputedDef.type == ComputedAttType.COUNTER) {
            return null
        }
        daoCtx.computedAttsComponent ?: return null
        val computeRes = daoCtx.computedAttsComponent.computeAtt(
            record,
            attId,
            attributeType,
            attComputedDef
        )
        if (computeRes.stateful) {
            preCalculatedComputedAtts[attId] = computeRes.value
        }
        return computeRes.value
    }
}
