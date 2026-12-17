package ru.citeck.ecos.data.sql.test.records

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import ru.citeck.ecos.commons.data.MLText
import ru.citeck.ecos.commons.data.ObjectData
import ru.citeck.ecos.context.lib.auth.AuthContext
import ru.citeck.ecos.context.lib.auth.AuthRole
import ru.citeck.ecos.data.sql.records.DbRecordsControlAtts
import ru.citeck.ecos.model.lib.attributes.dto.AttributeDef
import ru.citeck.ecos.model.lib.attributes.dto.AttributeType
import ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttDef
import ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttStoringType
import ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttType
import ru.citeck.ecos.model.lib.num.dto.NumTemplateDef
import ru.citeck.ecos.model.lib.type.dto.TypeInfo
import ru.citeck.ecos.model.lib.type.dto.TypeModelDef
import ru.citeck.ecos.records2.RecordConstants
import ru.citeck.ecos.webapp.api.entity.EntityRef

class DbRecordsDisableCountersTest : DbRecordsTestBase() {

    companion object {
        private const val DOC_NUM_TEMPLATE = "doc-num-template"
        private const val CUSTOM_COUNTER_TEMPLATE = "custom-counter-template"
        private const val ON_EMPTY_COUNTER_TEMPLATE = "on-empty-counter-template"

        private const val CUSTOM_COUNTER = "customCounter"
        private const val ON_EMPTY_COUNTER = "onEmptyCounter"
        private const val TEMPLATE_ATT = "templateAtt"
        private const val SCRIPT_ATT = "scriptAtt"
        private const val TEXT_ATT = "text"
    }

    @Test
    fun createWithDisableCountersAndExplicitDocNumPreservesValueAndComputesDependents() {
        registerTypeWithDocNumAndDependents()

        val imported = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to 42,
            TEXT_ATT to "migrated"
        )

        assertThat(records.getAtt(imported, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(42)
        assertThat(records.getAtt(imported, TEMPLATE_ATT).asText()).isEqualTo("DOC-42")
        assertThat(records.getAtt(imported, SCRIPT_ATT).asText()).isEqualTo("SCRIPT-42")
        assertThat(records.getAtt(imported, "?disp").asText()).isEqualTo("Document #42")

        // Control attribute must not be persisted as a column or record attribute
        assertThat(getColumns().map { it.name }).doesNotContain(DbRecordsControlAtts.DISABLE_COUNTERS)
        assertThat(records.getAtt(imported, DbRecordsControlAtts.DISABLE_COUNTERS).isNull()).isTrue()

        // Counter was not incremented: the next regular create gets 1, not 2
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
        assertThat(records.getAtt(regular, TEMPLATE_ATT).asText()).isEqualTo("DOC-1")
        assertThat(records.getAtt(regular, SCRIPT_ATT).asText()).isEqualTo("SCRIPT-1")
        assertThat(records.getAtt(regular, "?disp").asText()).isEqualTo("Document #1")
    }

    @Test
    fun createWithDisableCountersAndNullOrOmittedDocNumKeepsNullWithoutIncrementingCounter() {
        registerTypeWithDocNumAndDependents()

        val withExplicitNull = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to null,
            TEXT_ATT to "explicit-null"
        )
        assertThat(records.getAtt(withExplicitNull, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()
        assertThat(records.getAtt(withExplicitNull, "${RecordConstants.ATT_DOC_NUM}?num").isNull()).isTrue()
        assertThat(records.getAtt(withExplicitNull, TEMPLATE_ATT).asText()).isEqualTo("DOC-")
        assertThat(records.getAtt(withExplicitNull, SCRIPT_ATT).asText()).isEqualTo("SCRIPT-none")
        assertThat(records.getAtt(withExplicitNull, "?disp").asText()).isEqualTo("Document #")

        val withoutDocNumKey = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            TEXT_ATT to "no-key"
        )
        assertThat(records.getAtt(withoutDocNumKey, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()
        assertThat(records.getAtt(withoutDocNumKey, "${RecordConstants.ATT_DOC_NUM}?num").isNull()).isTrue()
        assertThat(records.getAtt(withoutDocNumKey, TEMPLATE_ATT).asText()).isEqualTo("DOC-")
        assertThat(records.getAtt(withoutDocNumKey, SCRIPT_ATT).asText()).isEqualTo("SCRIPT-none")
        assertThat(records.getAtt(withoutDocNumKey, "?disp").asText()).isEqualTo("Document #")

        // Counter was not touched by either creation
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
    }

    @Test
    fun createWithDisableCountersForCustomCounterAttributes() {
        registerNumTemplate(NumTemplateDef.create().withId(CUSTOM_COUNTER_TEMPLATE).build())
        registerNumTemplate(NumTemplateDef.create().withId(ON_EMPTY_COUNTER_TEMPLATE).build())

        registerType()
            .withAttributes(
                AttributeDef.create().withId(TEXT_ATT),
                AttributeDef.create()
                    .withId(CUSTOM_COUNTER)
                    .withType(AttributeType.NUMBER)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.COUNTER)
                            .withConfig(ObjectData.create().set("numTemplateRef", CUSTOM_COUNTER_TEMPLATE))
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    ),
                AttributeDef.create()
                    .withId(ON_EMPTY_COUNTER)
                    .withType(AttributeType.NUMBER)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.COUNTER)
                            .withConfig(ObjectData.create().set("numTemplateRef", ON_EMPTY_COUNTER_TEMPLATE))
                            .withStoringType(ComputedAttStoringType.ON_EMPTY)
                            .build()
                    ),
                AttributeDef.create()
                    .withId(TEMPLATE_ATT)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.TEMPLATE)
                            .withConfig(ObjectData.create().set("template", "C-\${$CUSTOM_COUNTER}-\${$ON_EMPTY_COUNTER}"))
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    )
            )
            .register()

        val withExplicitValues = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            CUSTOM_COUNTER to 77,
            ON_EMPTY_COUNTER to 88
        )
        assertThat(records.getAtt(withExplicitValues, "$CUSTOM_COUNTER?num").asInt()).isEqualTo(77)
        assertThat(records.getAtt(withExplicitValues, "$ON_EMPTY_COUNTER?num").asInt()).isEqualTo(88)
        assertThat(records.getAtt(withExplicitValues, TEMPLATE_ATT).asText()).isEqualTo("C-77-88")

        val withNullValues = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            CUSTOM_COUNTER to null,
            ON_EMPTY_COUNTER to null
        )
        assertThat(records.getAtt(withNullValues, CUSTOM_COUNTER).isNull()).isTrue()
        assertThat(records.getAtt(withNullValues, ON_EMPTY_COUNTER).isNull()).isTrue()

        val withoutKeys = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            TEXT_ATT to "omitted"
        )
        assertThat(records.getAtt(withoutKeys, CUSTOM_COUNTER).isNull()).isTrue()
        assertThat(records.getAtt(withoutKeys, ON_EMPTY_COUNTER).isNull()).isTrue()

        // Neither custom counter was incremented
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(records.getAtt(regular, "$CUSTOM_COUNTER?num").asInt()).isEqualTo(1)
        assertThat(records.getAtt(regular, "$ON_EMPTY_COUNTER?num").asInt()).isEqualTo(1)
        assertThat(records.getAtt(regular, TEMPLATE_ATT).asText()).isEqualTo("C-1-1")
    }

    @Test
    fun createWithLocalIdTemplateUsingDocNumAndDisableCountersDoesNotSpendCounter() {
        registerNumTemplate(NumTemplateDef.create().withId(DOC_NUM_TEMPLATE).build())
        registerNumTemplate(NumTemplateDef.create().withId(CUSTOM_COUNTER_TEMPLATE).build())

        registerType()
            .withNumTemplateRef(EntityRef.valueOf(DOC_NUM_TEMPLATE))
            .withLocalIdTemplate("DOC-\${${RecordConstants.ATT_DOC_NUM}}")
            .withAttributes(
                AttributeDef.create().withId(TEXT_ATT),
                AttributeDef.create()
                    .withId(CUSTOM_COUNTER)
                    .withType(AttributeType.NUMBER)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.COUNTER)
                            .withConfig(ObjectData.create().set("numTemplateRef", CUSTOM_COUNTER_TEMPLATE))
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    )
            )
            .register()

        val imported = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to 42,
            TEXT_ATT to "migrated"
        )
        assertThat(imported.getLocalId()).isEqualTo("DOC-42")
        assertThat(records.getAtt(imported, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(42)
        assertThat(records.getAtt(imported, CUSTOM_COUNTER).isNull()).isTrue()

        // Even when a counter referenced by localIdTemplate is omitted/null, counter must not be spent
        val invalidIdErr = assertThrows<RuntimeException> {
            createRecord(
                DbRecordsControlAtts.DISABLE_COUNTERS to true,
                TEXT_ATT to "no-doc-num"
            )
        }
        assertThat(invalidIdErr.message).contains("Invalid id: 'DOC-'")

        // Next regular create gets 1 for both counters
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(regular.getLocalId()).isEqualTo("DOC-1")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
        assertThat(records.getAtt(regular, "$CUSTOM_COUNTER?num").asInt()).isEqualTo(1)
    }

    @Test
    fun createWithLocalIdTemplateFallbackAndOmittedCounterDoesNotSpendCounter() {
        registerNumTemplate(NumTemplateDef.create().withId(DOC_NUM_TEMPLATE).build())
        registerType()
            .withNumTemplateRef(EntityRef.valueOf(DOC_NUM_TEMPLATE))
            .withLocalIdTemplate("DOC-\${${RecordConstants.ATT_DOC_NUM}!$TEXT_ATT}")
            .withAttributes(AttributeDef.create().withId(TEXT_ATT))
            .register()

        val withoutDocNum = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            TEXT_ATT to "fallback-id"
        )
        assertThat(withoutDocNum.getLocalId()).isEqualTo("DOC-fallback-id")
        assertThat(records.getAtt(withoutDocNum, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()

        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(regular.getLocalId()).isEqualTo("DOC-1")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
    }

    @Test
    fun disableCountersOutsideSystemContextIsRejectedWithoutSpendingCounter() {
        registerNumTemplate(NumTemplateDef.create().withId(DOC_NUM_TEMPLATE).build())
        registerType()
            .withNumTemplateRef(EntityRef.valueOf(DOC_NUM_TEMPLATE))
            .withLocalIdTemplate("DOC-\${${RecordConstants.ATT_DOC_NUM}}")
            .withAttributes(AttributeDef.create().withId(TEXT_ATT))
            .register()

        val userErr = assertThrows<RuntimeException> {
            AuthContext.runAs("user") {
                createRecord(
                    DbRecordsControlAtts.DISABLE_COUNTERS to true,
                    TEXT_ATT to "by-user"
                )
            }
        }
        assertThat(userErr.message).contains(DbRecordsControlAtts.DISABLE_COUNTERS)

        val adminErr = assertThrows<RuntimeException> {
            AuthContext.runAs("admin", listOf(AuthRole.ADMIN)) {
                createRecord(
                    DbRecordsControlAtts.DISABLE_COUNTERS to true,
                    TEXT_ATT to "by-admin"
                )
            }
        }
        assertThat(adminErr.message).contains(DbRecordsControlAtts.DISABLE_COUNTERS)

        // Rejected calls must not have spent a number
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(regular.getLocalId()).isEqualTo("DOC-1")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
    }

    @Test
    fun disableCountersCombinedWithUpdateCounterAttIsRejectedWithoutSpendingCounter() {
        registerNumTemplate(NumTemplateDef.create().withId(DOC_NUM_TEMPLATE).build())
        registerType()
            .withNumTemplateRef(EntityRef.valueOf(DOC_NUM_TEMPLATE))
            .withLocalIdTemplate("DOC-\${${RecordConstants.ATT_DOC_NUM}}")
            .withAttributes(AttributeDef.create().withId(TEXT_ATT))
            .register()

        val createErr = assertThrows<RuntimeException> {
            createRecord(
                DbRecordsControlAtts.DISABLE_COUNTERS to true,
                DbRecordsControlAtts.UPDATE_COUNTER_ATT to RecordConstants.ATT_DOC_NUM,
                TEXT_ATT to "conflict-on-create"
            )
        }
        assertThat(createErr.message)
            .contains(DbRecordsControlAtts.DISABLE_COUNTERS)
            .contains(DbRecordsControlAtts.UPDATE_COUNTER_ATT)

        // Rejected create must not have spent a number
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(regular.getLocalId()).isEqualTo("DOC-1")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)

        val updateErr = assertThrows<RuntimeException> {
            updateRecord(
                regular,
                DbRecordsControlAtts.DISABLE_COUNTERS to true,
                DbRecordsControlAtts.UPDATE_COUNTER_ATT to RecordConstants.ATT_DOC_NUM
            )
        }
        assertThat(updateErr.message)
            .contains(DbRecordsControlAtts.DISABLE_COUNTERS)
            .contains(DbRecordsControlAtts.UPDATE_COUNTER_ATT)

        // Rejected update must not have spent a number either
        val second = createRecord(TEXT_ATT to "second")
        assertThat(second.getLocalId()).isEqualTo("DOC-2")
        assertThat(records.getAtt(second, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(2)
    }

    @Test
    fun createWithoutDisableCountersStillIgnoresPassedDocNumAndUsesCounter() {
        registerTypeWithDocNumAndDependents()

        val rec1 = createRecord(
            RecordConstants.ATT_DOC_NUM to 42,
            TEXT_ATT to "passed-42"
        )
        assertThat(records.getAtt(rec1, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
        assertThat(records.getAtt(rec1, TEMPLATE_ATT).asText()).isEqualTo("DOC-1")
        assertThat(records.getAtt(rec1, "?disp").asText()).isEqualTo("Document #1")

        val rec2 = createRecord(
            RecordConstants.ATT_DOC_NUM to null,
            TEXT_ATT to "passed-null"
        )
        assertThat(records.getAtt(rec2, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(2)
        assertThat(records.getAtt(rec2, TEMPLATE_ATT).asText()).isEqualTo("DOC-2")
        assertThat(records.getAtt(rec2, "?disp").asText()).isEqualTo("Document #2")
    }

    @Test
    fun updateExistingRecordWithDisableCountersKeepsCountersUnchanged() {
        registerTypeWithDocNumAndDependents()

        val regular = createRecord(TEXT_ATT to "initial")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)

        updateRecord(
            regular,
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            TEXT_ATT to "updated"
        )
        assertThat(records.getAtt(regular, TEXT_ATT).asText()).isEqualTo("updated")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)

        val importedNull = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            TEXT_ATT to "null-num"
        )
        assertThat(records.getAtt(importedNull, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()

        updateRecord(
            importedNull,
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            TEXT_ATT to "null-num-updated"
        )
        assertThat(records.getAtt(importedNull, TEXT_ATT).asText()).isEqualTo("null-num-updated")
        assertThat(records.getAtt(importedNull, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()

        // Counter still at 1, so next regular create gets 2
        val next = createRecord(TEXT_ATT to "next")
        assertThat(records.getAtt(next, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(2)
    }

    @Test
    fun copyByMutationPreservesDisableCounters() {
        registerTypeWithDocNumAndDependents()

        val source = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to 10,
            TEXT_ATT to "source"
        )
        assertThat(records.getAtt(source, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(10)

        val copyWithNum = updateRecord(
            source,
            "id" to "copied-with-num",
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to 42
        )
        assertThat(copyWithNum.getLocalId()).isEqualTo("copied-with-num")
        assertThat(records.getAtt(copyWithNum, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(42)
        assertThat(records.getAtt(copyWithNum, TEMPLATE_ATT).asText()).isEqualTo("DOC-42")
        assertThat(records.getAtt(copyWithNum, SCRIPT_ATT).asText()).isEqualTo("SCRIPT-42")
        assertThat(records.getAtt(copyWithNum, "?disp").asText()).isEqualTo("Document #42")

        val copyWithoutNum = updateRecord(
            source,
            "id" to "copied-without-num",
            DbRecordsControlAtts.DISABLE_COUNTERS to true
        )
        assertThat(copyWithoutNum.getLocalId()).isEqualTo("copied-without-num")
        assertThat(records.getAtt(copyWithoutNum, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()

        // Counter was not spent by either copy
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
    }

    @Test
    fun updateIdOnExistingRecordKeepsNormalBehaviorWhenDisableCountersIsPassed() {
        registerNumTemplate(NumTemplateDef.create().withId(DOC_NUM_TEMPLATE).build())
        registerType()
            .withNumTemplateRef(EntityRef.valueOf(DOC_NUM_TEMPLATE))
            .withLocalIdTemplate("DOC-\${${RecordConstants.ATT_DOC_NUM}!$TEXT_ATT}")
            .withAttributes(AttributeDef.create().withId(TEXT_ATT))
            .register()

        val imported = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            TEXT_ATT to "legacy"
        )
        assertThat(imported.getLocalId()).isEqualTo("DOC-legacy")
        assertThat(records.getAtt(imported, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()

        val renamed = updateRecord(
            imported,
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            DbRecordsControlAtts.UPDATE_ID to true
        )
        assertThat(renamed.getLocalId()).isEqualTo("DOC-1")
    }

    @Test
    fun createWithDisableCountersNormalizesStringAndBlankCounterValues() {
        registerTypeWithDocNumAndDependents()

        val fromPaddedString = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to "0042",
            TEXT_ATT to "padded"
        )
        assertThat(records.getAtt(fromPaddedString, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(42)
        assertThat(records.getAtt(fromPaddedString, TEMPLATE_ATT).asText()).isEqualTo("DOC-42")
        assertThat(records.getAtt(fromPaddedString, SCRIPT_ATT).asText()).isEqualTo("SCRIPT-42")
        assertThat(records.getAtt(fromPaddedString, "?disp").asText()).isEqualTo("Document #42")

        val fromBlankString = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to "",
            TEXT_ATT to "blank"
        )
        assertThat(records.getAtt(fromBlankString, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()
        assertThat(records.getAtt(fromBlankString, TEMPLATE_ATT).asText()).isEqualTo("DOC-")
        assertThat(records.getAtt(fromBlankString, SCRIPT_ATT).asText()).isEqualTo("SCRIPT-none")
        assertThat(records.getAtt(fromBlankString, "?disp").asText()).isEqualTo("Document #")

        // Counter was not spent
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(records.getAtt(regular, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(1)
    }

    @Test
    fun createWithLocalIdTemplateNormalizesStringAndBlankDocNumWithDisableCounters() {
        registerNumTemplate(NumTemplateDef.create().withId(DOC_NUM_TEMPLATE).build())
        registerType()
            .withNumTemplateRef(EntityRef.valueOf(DOC_NUM_TEMPLATE))
            .withLocalIdTemplate("DOC-\${${RecordConstants.ATT_DOC_NUM}!$TEXT_ATT}")
            .withAttributes(AttributeDef.create().withId(TEXT_ATT))
            .register()

        val padded = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to "0042",
            TEXT_ATT to "fallback"
        )
        assertThat(padded.getLocalId()).isEqualTo("DOC-42")
        assertThat(records.getAtt(padded, "${RecordConstants.ATT_DOC_NUM}?num").asInt()).isEqualTo(42)

        val blank = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            RecordConstants.ATT_DOC_NUM to "",
            TEXT_ATT to "blank-fallback"
        )
        assertThat(blank.getLocalId()).isEqualTo("DOC-blank-fallback")
        assertThat(records.getAtt(blank, RecordConstants.ATT_DOC_NUM).isNull()).isTrue()

        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(regular.getLocalId()).isEqualTo("DOC-1")
    }

    @Test
    fun createWithDisableCountersRespectsAttOperationsOnCounterAttribute() {
        registerNumTemplate(NumTemplateDef.create().withId(ON_EMPTY_COUNTER_TEMPLATE).build())
        registerType()
            .withAttributes(
                AttributeDef.create().withId(TEXT_ATT),
                AttributeDef.create()
                    .withId(ON_EMPTY_COUNTER)
                    .withType(AttributeType.NUMBER)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.COUNTER)
                            .withConfig(ObjectData.create().set("numTemplateRef", ON_EMPTY_COUNTER_TEMPLATE))
                            .withStoringType(ComputedAttStoringType.ON_EMPTY)
                            .build()
                    ),
                AttributeDef.create()
                    .withId(TEMPLATE_ATT)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.TEMPLATE)
                            .withConfig(ObjectData.create().set("template", "S-\${$ON_EMPTY_COUNTER}"))
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    )
            )
            .register()

        val imported = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            "att_add_$ON_EMPTY_COUNTER" to 55
        )
        assertThat(records.getAtt(imported, "$ON_EMPTY_COUNTER?num").asInt()).isEqualTo(55)
        assertThat(records.getAtt(imported, TEMPLATE_ATT).asText()).isEqualTo("S-55")

        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(records.getAtt(regular, "$ON_EMPTY_COUNTER?num").asInt()).isEqualTo(1)
        assertThat(records.getAtt(regular, TEMPLATE_ATT).asText()).isEqualTo("S-1")
    }

    @Test
    fun copyByMutationWithDisableCountersDoesNotInheritModelCounterAttributes() {
        registerNumTemplate(NumTemplateDef.create().withId(CUSTOM_COUNTER_TEMPLATE).build())
        registerType()
            .withAttributes(
                AttributeDef.create().withId(TEXT_ATT),
                AttributeDef.create()
                    .withId(CUSTOM_COUNTER)
                    .withType(AttributeType.NUMBER)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.COUNTER)
                            .withConfig(ObjectData.create().set("numTemplateRef", CUSTOM_COUNTER_TEMPLATE))
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    )
            )
            .register()

        val source = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            CUSTOM_COUNTER to 77,
            TEXT_ATT to "source"
        )
        assertThat(records.getAtt(source, "$CUSTOM_COUNTER?num").asInt()).isEqualTo(77)

        // Omitting customCounter on copy with __disableCounters must leave it null, not inherit 77
        val copyOmitted = updateRecord(
            source,
            "id" to "copy-omitted-counter",
            DbRecordsControlAtts.DISABLE_COUNTERS to true
        )
        assertThat(copyOmitted.getLocalId()).isEqualTo("copy-omitted-counter")
        assertThat(records.getAtt(copyOmitted, TEXT_ATT).asText()).isEqualTo("source")
        assertThat(records.getAtt(copyOmitted, CUSTOM_COUNTER).isNull()).isTrue()

        // Explicitly passing customCounter on copy stores the supplied value
        val copyExplicit = updateRecord(
            source,
            "id" to "copy-explicit-counter",
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            CUSTOM_COUNTER to 99
        )
        assertThat(copyExplicit.getLocalId()).isEqualTo("copy-explicit-counter")
        assertThat(records.getAtt(copyExplicit, "$CUSTOM_COUNTER?num").asInt()).isEqualTo(99)

        // Counter was not spent by source or copies
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(records.getAtt(regular, "$CUSTOM_COUNTER?num").asInt()).isEqualTo(1)
    }

    @Test
    fun createWithDisableCountersNormalizesBlankTextCounterToNull() {
        registerNumTemplate(NumTemplateDef.create().withId(CUSTOM_COUNTER_TEMPLATE).build())
        registerType()
            .withLocalIdTemplate("TXT-\${$CUSTOM_COUNTER!$TEXT_ATT}")
            .withAttributes(
                AttributeDef.create().withId(TEXT_ATT),
                AttributeDef.create()
                    .withId(CUSTOM_COUNTER)
                    .withType(AttributeType.TEXT)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.COUNTER)
                            .withConfig(ObjectData.create().set("numTemplateRef", CUSTOM_COUNTER_TEMPLATE))
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    ),
                AttributeDef.create()
                    .withId(TEMPLATE_ATT)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.TEMPLATE)
                            .withConfig(ObjectData.create().set("template", "T-\${$CUSTOM_COUNTER}"))
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    ),
                AttributeDef.create()
                    .withId(SCRIPT_ATT)
                    .withComputed(
                        ComputedAttDef.create()
                            .withType(ComputedAttType.SCRIPT)
                            .withConfig(
                                ObjectData.create().set(
                                    "fn",
                                    """
                                    var c = value.load('$CUSTOM_COUNTER');
                                    return 'S-' + (c == null ? 'none' : c);
                                    """.trimIndent()
                                )
                            )
                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                            .build()
                    )
            )
            .register()

        val fromEmpty = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            CUSTOM_COUNTER to "",
            TEXT_ATT to "empty-fallback"
        )
        assertThat(fromEmpty.getLocalId()).isEqualTo("TXT-empty-fallback")
        assertThat(records.getAtt(fromEmpty, CUSTOM_COUNTER).isNull()).isTrue()
        assertThat(records.getAtt(fromEmpty, TEMPLATE_ATT).asText()).isEqualTo("T-")
        assertThat(records.getAtt(fromEmpty, SCRIPT_ATT).asText()).isEqualTo("S-none")

        val fromWhitespace = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            CUSTOM_COUNTER to "   ",
            TEXT_ATT to "ws-fallback"
        )
        assertThat(fromWhitespace.getLocalId()).isEqualTo("TXT-ws-fallback")
        assertThat(records.getAtt(fromWhitespace, CUSTOM_COUNTER).isNull()).isTrue()
        assertThat(records.getAtt(fromWhitespace, TEMPLATE_ATT).asText()).isEqualTo("T-")
        assertThat(records.getAtt(fromWhitespace, SCRIPT_ATT).asText()).isEqualTo("S-none")

        val explicit = createRecord(
            DbRecordsControlAtts.DISABLE_COUNTERS to true,
            CUSTOM_COUNTER to "0042",
            TEXT_ATT to "unused"
        )
        assertThat(explicit.getLocalId()).isEqualTo("TXT-0042")
        assertThat(records.getAtt(explicit, CUSTOM_COUNTER).asText()).isEqualTo("0042")
        assertThat(records.getAtt(explicit, TEMPLATE_ATT).asText()).isEqualTo("T-0042")
        assertThat(records.getAtt(explicit, SCRIPT_ATT).asText()).isEqualTo("S-0042")

        // Counter was not spent
        val regular = createRecord(TEXT_ATT to "regular")
        assertThat(regular.getLocalId()).isEqualTo("TXT-1")
        assertThat(records.getAtt(regular, CUSTOM_COUNTER).asText()).isEqualTo("1")
    }

    private fun registerTypeWithDocNumAndDependents() {
        registerNumTemplate(NumTemplateDef.create().withId(DOC_NUM_TEMPLATE).build())
        registerType(
            TypeInfo.create {
                withId(REC_TEST_TYPE_ID)
                withNumTemplateRef(EntityRef.valueOf(DOC_NUM_TEMPLATE))
                withDispNameTemplate(MLText("Document #\${${RecordConstants.ATT_DOC_NUM}}"))
                withModel(
                    TypeModelDef.create {
                        withAttributes(
                            listOf(
                                AttributeDef.create().withId(TEXT_ATT).build(),
                                AttributeDef.create()
                                    .withId(TEMPLATE_ATT)
                                    .withComputed(
                                        ComputedAttDef.create()
                                            .withType(ComputedAttType.TEMPLATE)
                                            .withConfig(
                                                ObjectData.create().set(
                                                    "template",
                                                    "DOC-\${${RecordConstants.ATT_DOC_NUM}}"
                                                )
                                            )
                                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                                            .build()
                                    )
                                    .build(),
                                AttributeDef.create()
                                    .withId(SCRIPT_ATT)
                                    .withComputed(
                                        ComputedAttDef.create()
                                            .withType(ComputedAttType.SCRIPT)
                                            .withConfig(
                                                ObjectData.create().set(
                                                    "fn",
                                                    """
                                                    var n = value.load('${RecordConstants.ATT_DOC_NUM}');
                                                    return 'SCRIPT-' + (n == null ? 'none' : n);
                                                    """.trimIndent()
                                                )
                                            )
                                            .withStoringType(ComputedAttStoringType.ON_CREATE)
                                            .build()
                                    )
                                    .build()
                            )
                        )
                    }
                )
            }
        )
    }
}
