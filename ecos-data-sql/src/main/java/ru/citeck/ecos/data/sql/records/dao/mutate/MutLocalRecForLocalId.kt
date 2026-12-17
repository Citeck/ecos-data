package ru.citeck.ecos.data.sql.records.dao.mutate

import ru.citeck.ecos.commons.data.DataValue
import ru.citeck.ecos.commons.data.ObjectData
import ru.citeck.ecos.model.lib.attributes.dto.AttributeDef
import ru.citeck.ecos.model.lib.attributes.dto.AttributeType
import ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttType
import ru.citeck.ecos.model.lib.type.dto.TypeInfo
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.records3.record.atts.value.AttValue
import ru.citeck.ecos.webapp.api.entity.EntityRef

class MutLocalRecForLocalId(
    private val attributes: ObjectData,
    private val typeInfo: TypeInfo,
    private val mutComputeCtx: MutationComputeContext
) : AttValue {

    companion object {
        private val ATT_ID_DEF = AttributeDef.create().withId("id").build()
    }

    private val attDefById = typeInfo.model.getAllAttributes().associateBy { it.id }
    private val currentResolvingAtts = HashSet<String>(4)

    override fun getAtt(name: String): Any? {
        if (name.isBlank()) {
            return null
        }
        val wasAddedToResolvingAtts = currentResolvingAtts.add(name)
        return try {
            getAttImpl(name, !wasAddedToResolvingAtts)
        } finally {
            if (wasAddedToResolvingAtts) {
                currentResolvingAtts.remove(name)
            }
        }
    }

    private fun getAttImpl(name: String, isRecursiveCall: Boolean): Any? {
        val attDef = when (name) {
            "id" -> ATT_ID_DEF
            RecordConstants.ATT_DOC_NUM -> {
                if (typeInfo.numTemplateRef.isEmpty()) {
                    return null
                }
                mutComputeCtx.createDocNumAttDef(typeInfo.numTemplateRef)
            }
            else -> attDefById[name] ?: error("Attribute is not found: '$name'")
        }
        if (!isRecursiveCall) {
            if (attDef.computed.type != ComputedAttType.NONE) {
                if (attDef.computed.type == ComputedAttType.COUNTER) {
                    if (mutComputeCtx.disableCounters) {
                        if (!attributes.has(name)) {
                            return null
                        }
                        val counterValue = attributes[name]
                        if (!isNonEmptyCounterValue(counterValue)) {
                            return null
                        }
                        return mutComputeCtx.convertDisabledCounterValue(counterValue, name, attDef.type)
                    }
                    if (attributes.has(name) && !mutComputeCtx.counterAttsToUpdate.contains(name)) {
                        val counterValue = attributes[name]
                        if (isNonEmptyCounterValue(counterValue)) {
                            return counterValue
                        }
                    }
                }
                return mutComputeCtx.calculateAtt(
                    this,
                    name,
                    attDef.type,
                    attDef.computed
                )
            }
            if (!attributes.has(name)) {
                error("Attribute '$name' required for localIdTemplate is not present. Type: '${typeInfo.id}'")
            }
        }
        val rawValue = attributes[name]
        if (AttributeType.isAssocLike(attDef.type)) {
            return convertToAssocValue(rawValue)
        }
        return rawValue
    }

    private fun isNonEmptyCounterValue(value: DataValue): Boolean {
        if (!value.isValueNode() || value.isNull()) {
            return false
        }
        return !value.isTextual() || value.isNotEmpty()
    }

    private fun convertToAssocValue(value: DataValue): Any? {
        if (value.isNull()) {
            return null
        }
        if (value.isArray()) {
            return value.map { convertToAssocValue(it) }
        }
        if (value.isTextual()) {
            return EntityRef.valueOf(value.asText())
        }
        return null
    }
}
