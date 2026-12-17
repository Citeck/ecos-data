package ru.citeck.ecos.data.sql.test.records

import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import ru.citeck.ecos.commons.data.ObjectData
import ru.citeck.ecos.context.lib.auth.AuthContext
import ru.citeck.ecos.data.sql.context.DbSchemaContext
import ru.citeck.ecos.data.sql.records.DbRecordsDao
import ru.citeck.ecos.data.sql.records.DbRecordsDaoConfig
import ru.citeck.ecos.data.sql.records.dao.atts.DbRecord
import ru.citeck.ecos.data.sql.records.perms.DefaultDbPermsComponent
import ru.citeck.ecos.data.sql.repo.entity.DbEntity
import ru.citeck.ecos.data.sql.repo.find.DbFindQuery
import ru.citeck.ecos.data.sql.service.DbDataServiceConfig
import ru.citeck.ecos.data.sql.service.DbDataServiceImpl
import ru.citeck.ecos.model.lib.aspect.dto.AspectInfo
import ru.citeck.ecos.model.lib.attributes.dto.AttributeDef
import ru.citeck.ecos.model.lib.attributes.dto.AttributeType
import ru.citeck.ecos.model.lib.type.dto.QueryPermsPolicy
import ru.citeck.ecos.model.lib.type.dto.TypeInfo
import ru.citeck.ecos.model.lib.type.dto.TypeModelDef
import ru.citeck.ecos.model.lib.utils.ModelUtils
import ru.citeck.ecos.records2.predicate.model.Predicate
import ru.citeck.ecos.records2.predicate.model.Predicates
import ru.citeck.ecos.records2.predicate.model.ValuePredicate
import ru.citeck.ecos.records3.record.dao.query.dto.query.RecordsQuery
import ru.citeck.ecos.records3.record.dao.query.dto.query.SortBy
import ru.citeck.ecos.records3.record.dao.query.dto.res.RecsQueryRes
import ru.citeck.ecos.webapp.api.entity.EntityRef

class DbRecordsReverseAssocQueryTest : DbRecordsTestBase() {

    companion object {
        private const val SOURCE_TYPE_ID = "reverse-source-type"
        private const val TARGET_TYPE_ID = "reverse-target-type"
        private const val HOLDER_TYPE_ID = "reverse-holder-type"

        private val SOURCE_TYPE_REF = ModelUtils.getTypeRef(SOURCE_TYPE_ID)
        private val TARGET_TYPE_REF = ModelUtils.getTypeRef(TARGET_TYPE_ID)
        private val HOLDER_TYPE_REF = ModelUtils.getTypeRef(HOLDER_TYPE_ID)

        private const val ATT_SINGLE_ASSOC = "singleAssoc"
        private const val ATT_MULTI_ASSOC = "multiAssoc"
        private const val ATT_ASPECT_SINGLE_ASSOC = "aspect0:singleAssocAtt"
        private const val ATT_ASPECT_MULTI_ASSOC = "aspect0:multiAssocAtt"
        private const val ATT_HOLDER_SINGLE_TARGET = "targetRef"
        private const val ATT_HOLDER_MULTI_TARGET = "multiTargetRef"
    }

    private lateinit var sourceDao: RecordsDaoTestCtx
    private lateinit var targetDao: RecordsDaoTestCtx
    private lateinit var holderDao: RecordsDaoTestCtx

    @BeforeEach
    fun prepare() {
        registerAspect(
            AspectInfo.create {
                withId("aspect0")
                withAttributes(
                    listOf(
                        AttributeDef.create {
                            withId(ATT_ASPECT_SINGLE_ASSOC)
                            withType(AttributeType.ASSOC)
                            withConfig(ObjectData.create().set("typeRef", TARGET_TYPE_REF.toString()))
                        },
                        AttributeDef.create {
                            withId(ATT_ASPECT_MULTI_ASSOC)
                            withType(AttributeType.ASSOC)
                            withMultiple(true)
                            withConfig(ObjectData.create().set("typeRef", TARGET_TYPE_REF.toString()))
                        }
                    )
                )
            }
        )

        sourceDao = createRecordsDao(
            DEFAULT_TABLE_REF.withTable(SOURCE_TYPE_ID),
            SOURCE_TYPE_REF,
            SOURCE_TYPE_ID
        )
        registerType(
            TypeInfo.create {
                withId(SOURCE_TYPE_ID)
                withSourceId(SOURCE_TYPE_ID)
                withModel(
                    TypeModelDef.create {
                        withAttributes(
                            listOf(
                                AttributeDef.create {
                                    withId("sourceText")
                                    withType(AttributeType.TEXT)
                                },
                                AttributeDef.create {
                                    withId(ATT_SINGLE_ASSOC)
                                    withType(AttributeType.ASSOC)
                                    withConfig(ObjectData.create().set("typeRef", TARGET_TYPE_REF.toString()))
                                },
                                AttributeDef.create {
                                    withId(ATT_MULTI_ASSOC)
                                    withType(AttributeType.ASSOC)
                                    withMultiple(true)
                                    withConfig(ObjectData.create().set("typeRef", TARGET_TYPE_REF.toString()))
                                }
                            )
                        )
                    }
                )
            }
        )

        targetDao = createRecordsDao(
            DEFAULT_TABLE_REF.withTable(TARGET_TYPE_ID),
            TARGET_TYPE_REF,
            TARGET_TYPE_ID
        )
        registerType(
            TypeInfo.create {
                withId(TARGET_TYPE_ID)
                withSourceId(TARGET_TYPE_ID)
                withModel(
                    TypeModelDef.create {
                        withAttributes(
                            listOf(
                                AttributeDef.create {
                                    withId("targetText")
                                    withType(AttributeType.TEXT)
                                },
                                AttributeDef.create {
                                    withId("targetNum")
                                    withType(AttributeType.NUMBER)
                                }
                            )
                        )
                    }
                )
            }
        )

        holderDao = createRecordsDao(
            DEFAULT_TABLE_REF.withTable(HOLDER_TYPE_ID),
            HOLDER_TYPE_REF,
            HOLDER_TYPE_ID
        )
        registerType(
            TypeInfo.create {
                withId(HOLDER_TYPE_ID)
                withSourceId(HOLDER_TYPE_ID)
                withModel(
                    TypeModelDef.create {
                        withAttributes(
                            listOf(
                                AttributeDef.create {
                                    withId("holderText")
                                    withType(AttributeType.TEXT)
                                },
                                AttributeDef.create {
                                    withId(ATT_HOLDER_SINGLE_TARGET)
                                    withType(AttributeType.ASSOC)
                                    withConfig(ObjectData.create().set("typeRef", TARGET_TYPE_REF.toString()))
                                },
                                AttributeDef.create {
                                    withId(ATT_HOLDER_MULTI_TARGET)
                                    withType(AttributeType.ASSOC)
                                    withMultiple(true)
                                    withConfig(ObjectData.create().set("typeRef", TARGET_TYPE_REF.toString()))
                                }
                            )
                        )
                    }
                )
            }
        )
    }

    private fun reverseAtt(assocAtt: String): String = DbRecord.ASSOC_SRC_ATT_PREFIX + assocAtt

    private fun queryTargets(
        predicate: Predicate,
        configure: RecordsQuery.Builder.() -> Unit = {}
    ): RecsQueryRes<EntityRef> {
        return records.query(
            targetDao.baseQuery.copy {
                withQuery(predicate)
                configure()
            }
        )
    }

    private fun assertTargetQuery(predicate: Predicate, vararg expected: EntityRef) {
        val res = queryTargets(predicate)
        assertThat(res.getRecords())
            .describedAs("Predicate: $predicate")
            .containsExactlyInAnyOrder(*expected)
        assertThat(res.getTotalCount())
            .describedAs("totalCount for predicate: $predicate")
            .isEqualTo(expected.size.toLong())
    }

    @ParameterizedTest
    @ValueSource(strings = [ATT_SINGLE_ASSOC, ATT_ASPECT_SINGLE_ASSOC])
    fun singleAssocReversePredicateTest(assocAtt: String) {
        val t1 = targetDao.createRecord("targetText" to "t1", "targetNum" to 1)
        val t2 = targetDao.createRecord("targetText" to "t2", "targetNum" to 2)
        val t3 = targetDao.createRecord("targetText" to "t3", "targetNum" to 3)

        val src1 = sourceDao.createRecord("sourceText" to "s1", assocAtt to t1)
        val src2 = sourceDao.createRecord("sourceText" to "s2", assocAtt to t2)
        val src3 = sourceDao.createRecord("sourceText" to "s3", assocAtt to t1)

        val revAtt = reverseAtt(assocAtt)

        // Confirm target table does not carry any column named after the source's association attribute
        assertThat(targetDao.dataService.getTableContext().hasColumn(assocAtt)).isFalse()
        assertThat(targetDao.dataService.getTableContext().hasColumn(revAtt)).isFalse()

        assertTargetQuery(Predicates.eq(revAtt, src1), t1)
        assertTargetQuery(ValuePredicate.contains(revAtt, src2), t2)
        assertTargetQuery(Predicates.inVals(revAtt, listOf(src1, src2)), t1, t2)
        assertTargetQuery(ValuePredicate(revAtt, ValuePredicate.Type.CONTAINS, listOf(src1, src2)), t1, t2)

        // Multiple sources pointing to the same target must not duplicate target rows
        assertTargetQuery(Predicates.inVals(revAtt, listOf(src1, src3)), t1)
        assertTargetQuery(Predicates.inVals(revAtt, listOf(src1, src2, src3)), t1, t2)

        // NOT includes targets linked from other sources and targets with zero reverse links (t3)
        assertTargetQuery(Predicates.not(Predicates.eq(revAtt, src1)), t2, t3)
        assertTargetQuery(Predicates.not(Predicates.inVals(revAtt, listOf(src1, src2))), t3)
    }

    @ParameterizedTest
    @ValueSource(strings = [ATT_MULTI_ASSOC, ATT_ASPECT_MULTI_ASSOC])
    fun multipleAssocReversePredicateTest(assocAtt: String) {
        val t1 = targetDao.createRecord("targetText" to "t1", "targetNum" to 1)
        val t2 = targetDao.createRecord("targetText" to "t2", "targetNum" to 2)
        val t3 = targetDao.createRecord("targetText" to "t3", "targetNum" to 3)
        val t4 = targetDao.createRecord("targetText" to "t4", "targetNum" to 4)

        val src1 = sourceDao.createRecord("sourceText" to "s1", assocAtt to listOf(t1, t2))
        val src2 = sourceDao.createRecord("sourceText" to "s2", assocAtt to listOf(t2, t3))

        val revAtt = reverseAtt(assocAtt)

        assertTargetQuery(Predicates.eq(revAtt, src1), t1, t2)
        assertTargetQuery(ValuePredicate.contains(revAtt, src2), t2, t3)

        // Both src1 and src2 link to t2 -> no duplicate t2 and exact totalCount = 3
        assertTargetQuery(Predicates.inVals(revAtt, listOf(src1, src2)), t1, t2, t3)
        assertTargetQuery(ValuePredicate(revAtt, ValuePredicate.Type.CONTAINS, listOf(src1, src2)), t1, t2, t3)

        // NOT excludes only targets referenced by the given source(s), keeping t4 with zero reverse links
        assertTargetQuery(Predicates.not(Predicates.eq(revAtt, src1)), t3, t4)
        assertTargetQuery(Predicates.not(Predicates.inVals(revAtt, listOf(src1, src2))), t4)
    }

    @Test
    fun compositionsAndOrMergeTest() {
        val t1 = targetDao.createRecord("targetText" to "alpha", "targetNum" to 10)
        val t2 = targetDao.createRecord("targetText" to "beta", "targetNum" to 20)
        val t3 = targetDao.createRecord("targetText" to "alpha", "targetNum" to 30)
        val t4 = targetDao.createRecord("targetText" to "gamma", "targetNum" to 40)

        val src1 = sourceDao.createRecord(ATT_MULTI_ASSOC to listOf(t1, t2))
        val src2 = sourceDao.createRecord(ATT_MULTI_ASSOC to listOf(t2, t3))
        val revAtt = reverseAtt(ATT_MULTI_ASSOC)

        // AND with target attribute filter
        assertTargetQuery(
            Predicates.and(
                Predicates.eq(revAtt, src1),
                Predicates.eq("targetText", "alpha")
            ),
            t1
        )
        assertTargetQuery(
            Predicates.and(
                Predicates.eq(revAtt, src1),
                Predicates.eq(revAtt, src2)
            ),
            t2
        )

        // OR of two eq on the same assoc_src_<att> merges into a single IN AssocTableJoin
        val capturedQueries = ArrayList<DbFindQuery>()
        afterStorageRead = { tableRef, query, _ ->
            if (tableRef == targetDao.tableRef) {
                capturedQueries.add(query)
            }
        }
        try {
            assertTargetQuery(
                Predicates.or(
                    Predicates.eq(revAtt, src1),
                    Predicates.eq(revAtt, src2)
                ),
                t1,
                t2,
                t3
            )
            assertThat(capturedQueries).isNotEmpty()
            val mergedQuery = capturedQueries.last()
            assertThat(mergedQuery.assocTableJoins).hasSize(1)
            assertThat(mergedQuery.assocTableJoins[0].target).isFalse()
            assertThat(mergedQuery.predicate).isInstanceOf(ValuePredicate::class.java)
            assertThat((mergedQuery.predicate as ValuePredicate).getType()).isEqualTo(ValuePredicate.Type.IN)
        } finally {
            afterStorageRead = null
        }

        // OR with target attribute filter
        assertTargetQuery(
            Predicates.or(
                Predicates.eq(revAtt, src1),
                Predicates.eq("targetText", "gamma")
            ),
            t1,
            t2,
            t4
        )

        // OR(eq("assoc_src_x", src1), gt("assoc_src_x", src2)) must NOT merge unsupported gt into IN
        assertTargetQuery(
            Predicates.or(
                Predicates.eq(revAtt, src1),
                ValuePredicate(revAtt, ValuePredicate.Type.GT, src2)
            ),
            t1,
            t2
        )
        assertTargetQuery(
            Predicates.or(
                ValuePredicate(revAtt, ValuePredicate.Type.GT, src2),
                Predicates.eq(revAtt, src1)
            ),
            t1,
            t2
        )
        // Also verify numeric-valued gt is not merged into IN (using real linked src2 ref ID so merging would return t3)
        val src2RefId = dbRecordRefService.getIdByEntityRef(src2)
        assertThat(src2RefId).isGreaterThan(0L)
        assertTargetQuery(
            Predicates.or(
                Predicates.eq(revAtt, src1),
                Predicates.gt(revAtt, src2RefId)
            ),
            t1,
            t2
        )

        // Plain numeric OR(eq, gt) must NOT collapse into IN (regression for DbRecordsQueryUtils.joinOrPredicateElements)
        assertTargetQuery(
            Predicates.or(
                Predicates.eq("targetNum", 10),
                Predicates.gt("targetNum", 30)
            ),
            t1,
            t4
        )
    }

    @Test
    fun nestedAssocJoinWithReverseAssocPredicateTest() {
        val t1 = targetDao.createRecord("targetText" to "t1")
        val t2 = targetDao.createRecord("targetText" to "t2")
        val t3 = targetDao.createRecord("targetText" to "t3")

        val src1 = sourceDao.createRecord(ATT_MULTI_ASSOC to listOf(t1))
        val src2 = sourceDao.createRecord(ATT_MULTI_ASSOC to listOf(t2))

        val h1 = holderDao.createRecord("holderText" to "h1", ATT_HOLDER_SINGLE_TARGET to t1)
        val h2 = holderDao.createRecord("holderText" to "h2", ATT_HOLDER_SINGLE_TARGET to t2)
        val h3 = holderDao.createRecord("holderText" to "h3", ATT_HOLDER_SINGLE_TARGET to t3)
        val hNoLink = holderDao.createRecord("holderText" to "hNoLink")

        val hMulti12 = holderDao.createRecord("holderText" to "hm12", ATT_HOLDER_MULTI_TARGET to listOf(t1, t2))
        val hMulti3 = holderDao.createRecord("holderText" to "hm3", ATT_HOLDER_MULTI_TARGET to listOf(t3))

        fun assertHolderQuery(predicate: Predicate, vararg expected: EntityRef) {
            val res = records.query(
                holderDao.baseQuery.copy {
                    withQuery(predicate)
                }
            )
            assertThat(res.getRecords())
                .describedAs("Holder predicate: $predicate")
                .containsExactlyInAnyOrder(*expected)
            assertThat(res.getTotalCount())
                .describedAs("Holder totalCount: $predicate")
                .isEqualTo(expected.size.toLong())
        }

        val singlePath = "$ATT_HOLDER_SINGLE_TARGET.${reverseAtt(ATT_MULTI_ASSOC)}"
        val multiPath = "$ATT_HOLDER_MULTI_TARGET.${reverseAtt(ATT_MULTI_ASSOC)}"

        // Single outer assoc -> reverse assoc on target
        assertHolderQuery(Predicates.eq(singlePath, src1), h1)
        assertHolderQuery(Predicates.inVals(singlePath, listOf(src1, src2)), h1, h2)
        assertHolderQuery(
            Predicates.not(Predicates.eq(singlePath, src1)),
            h2,
            h3,
            hNoLink,
            hMulti12,
            hMulti3
        )

        // Multiple outer assoc -> reverse assoc on target
        assertHolderQuery(Predicates.eq(multiPath, src1), hMulti12)
        assertHolderQuery(Predicates.inVals(multiPath, listOf(src1, src2)), hMulti12)
        assertHolderQuery(
            Predicates.not(Predicates.eq(multiPath, src1)),
            h1,
            h2,
            h3,
            hNoLink,
            hMulti3
        )

        // Unknown source ref inside nested path degrades cleanly
        val unknownSrc = EntityRef.create(APP_NAME, SOURCE_TYPE_ID, "nonexistent-src")
        assertHolderQuery(Predicates.eq(singlePath, unknownSrc))
        assertHolderQuery(
            Predicates.not(Predicates.eq(singlePath, unknownSrc)),
            h1,
            h2,
            h3,
            hNoLink,
            hMulti12,
            hMulti3
        )
    }

    @Test
    fun paginationAndSortingTest() {
        val targets = (1..5).map { idx ->
            targetDao.createRecord("targetText" to "item-$idx", "targetNum" to idx * 10)
        }
        // Unlinked target must never appear in results or totalCount
        targetDao.createRecord("targetText" to "item-0", "targetNum" to 0)

        val src = sourceDao.createRecord(ATT_MULTI_ASSOC to targets)
        val revPred = Predicates.eq(reverseAtt(ATT_MULTI_ASSOC), src)

        // Count-only query (maxItems = 0)
        val zeroPage = queryTargets(revPred) {
            withMaxItems(0)
        }
        assertThat(zeroPage.getRecords()).isEmpty()
        assertThat(zeroPage.getTotalCount()).isEqualTo(5L)
        assertThat(zeroPage.getHasMore()).isTrue()

        // Ascending sort with pagination
        val ascPage1 = queryTargets(revPred) {
            withSortBy(SortBy("targetNum", true))
            withSkipCount(0)
            withMaxItems(2)
        }
        assertThat(ascPage1.getRecords()).containsExactly(targets[0], targets[1])
        assertThat(ascPage1.getTotalCount()).isEqualTo(5L)
        assertThat(ascPage1.getHasMore()).isTrue()

        val ascPage2 = queryTargets(revPred) {
            withSortBy(SortBy("targetNum", true))
            withSkipCount(2)
            withMaxItems(2)
        }
        assertThat(ascPage2.getRecords()).containsExactly(targets[2], targets[3])
        assertThat(ascPage2.getTotalCount()).isEqualTo(5L)
        assertThat(ascPage2.getHasMore()).isTrue()

        val ascPage3 = queryTargets(revPred) {
            withSortBy(SortBy("targetNum", true))
            withSkipCount(4)
            withMaxItems(2)
        }
        assertThat(ascPage3.getRecords()).containsExactly(targets[4])
        assertThat(ascPage3.getTotalCount()).isEqualTo(5L)
        assertThat(ascPage3.getHasMore()).isFalse()

        // Descending sort with pagination
        val descPage1 = queryTargets(revPred) {
            withSortBy(SortBy("targetNum", false))
            withSkipCount(1)
            withMaxItems(2)
        }
        assertThat(descPage1.getRecords()).containsExactly(targets[3], targets[2])
        assertThat(descPage1.getTotalCount()).isEqualTo(5L)
        assertThat(descPage1.getHasMore()).isTrue()
    }

    @Test
    fun assocRemovalAndOverwriteTest() {
        val t1 = targetDao.createRecord("targetText" to "t1")
        val t2 = targetDao.createRecord("targetText" to "t2")
        val t3 = targetDao.createRecord("targetText" to "t3")

        val srcMulti = sourceDao.createRecord(ATT_MULTI_ASSOC to listOf(t1, t2))
        val revMulti = reverseAtt(ATT_MULTI_ASSOC)
        assertTargetQuery(Predicates.eq(revMulti, srcMulti), t1, t2)

        // att_rem_ immediately removes t1 from reverse-assoc query results
        sourceDao.updateRecord(srcMulti, "att_rem_$ATT_MULTI_ASSOC" to t1)
        assertTargetQuery(Predicates.eq(revMulti, srcMulti), t2)

        // Overwrite replaces remaining link with t3
        sourceDao.updateRecord(srcMulti, ATT_MULTI_ASSOC to listOf(t3))
        assertTargetQuery(Predicates.eq(revMulti, srcMulti), t3)

        // Clear all links
        sourceDao.updateRecord(srcMulti, ATT_MULTI_ASSOC to emptyList<EntityRef>())
        assertTargetQuery(Predicates.eq(revMulti, srcMulti))

        // Single assoc removal & overwrite
        val srcSingle = sourceDao.createRecord(ATT_SINGLE_ASSOC to t1)
        val revSingle = reverseAtt(ATT_SINGLE_ASSOC)
        assertTargetQuery(Predicates.eq(revSingle, srcSingle), t1)

        sourceDao.updateRecord(srcSingle, ATT_SINGLE_ASSOC to t2)
        assertTargetQuery(Predicates.eq(revSingle, srcSingle), t2)

        sourceDao.updateRecord(srcSingle, "att_rem_$ATT_SINGLE_ASSOC" to t2)
        assertTargetQuery(Predicates.eq(revSingle, srcSingle))
    }

    @Test
    fun permissionsTest() {
        setQueryPermsPolicy(TARGET_TYPE_ID, QueryPermsPolicy.OWN)

        val t1 = targetDao.createRecord("targetText" to "t1", "targetNum" to 1)
        val t2 = targetDao.createRecord("targetText" to "t2", "targetNum" to 2)
        val t3 = targetDao.createRecord("targetText" to "t3", "targetNum" to 3)
        val t4 = targetDao.createRecord("targetText" to "t4", "targetNum" to 4)

        targetDao.setAuthoritiesWithReadPerms(t1, "user0", "admin")
        targetDao.setAuthoritiesWithReadPerms(t2, "user0", "user1", "admin")
        targetDao.setAuthoritiesWithReadPerms(t3, "user0", "admin")
        targetDao.setAuthoritiesWithReadPerms(t4, "user1", "admin")

        val src = sourceDao.createRecord(ATT_MULTI_ASSOC to listOf(t1, t2, t3, t4))
        val revPred = Predicates.eq(reverseAtt(ATT_MULTI_ASSOC), src)

        // System sees all 4
        assertTargetQuery(revPred, t1, t2, t3, t4)

        // user0 sees t1, t2, t3 with accurate totalCount and pagination
        AuthContext.runAs("user0") {
            val allRes = queryTargets(revPred) {
                withSortBy(SortBy("targetNum", true))
            }
            assertThat(allRes.getRecords()).containsExactly(t1, t2, t3)
            assertThat(allRes.getTotalCount()).isEqualTo(3L)
            assertThat(allRes.getHasMore()).isFalse()

            val page1 = queryTargets(revPred) {
                withSortBy(SortBy("targetNum", true))
                withSkipCount(0)
                withMaxItems(2)
            }
            assertThat(page1.getRecords()).containsExactly(t1, t2)
            assertThat(page1.getTotalCount()).isEqualTo(3L)
            assertThat(page1.getHasMore()).isTrue()

            val page2 = queryTargets(revPred) {
                withSortBy(SortBy("targetNum", true))
                withSkipCount(2)
                withMaxItems(2)
            }
            assertThat(page2.getRecords()).containsExactly(t3)
            assertThat(page2.getTotalCount()).isEqualTo(3L)
            assertThat(page2.getHasMore()).isFalse()
        }

        // user1 sees only t2, t4
        AuthContext.runAs("user1") {
            assertTargetQuery(revPred, t2, t4)
        }

        // user without read perms sees nothing
        AuthContext.runAs("no-perms-user") {
            val res = queryTargets(revPred) {
                withMaxItems(10)
            }
            assertThat(res.getRecords()).isEmpty()
            assertThat(res.getTotalCount()).isEqualTo(0L)
            assertThat(res.getHasMore()).isFalse()
        }
    }

    @Test
    fun missingAssocsTableTest() {
        // Build a dedicated schema context without EnsureSystemTablesExist and initialize only the
        // supporting system tables (deliberately omitting assocsService.createTableIfNotExists())
        // so ed_associations is genuinely absent on both PostgreSQL and InMem without invalidating
        // the shared schema cache.
        val noAssocsSchemaCtx = DbSchemaContext("no-assocs-schema", dataSourceCtx, webAppApi, ecosContext)
        noAssocsSchemaCtx.recordRefService.createTableIfNotExists()
        noAssocsSchemaCtx.authorityService.createTableIfNotExists()
        noAssocsSchemaCtx.attributesService.createTableIfNotExists()
        noAssocsSchemaCtx.workspaceService.createTableIfNotExists()
        noAssocsSchemaCtx.columnMetaService.createTableIfNotExists()
        val noAssocsSourceId = "reverse-target-no-assocs"
        val noAssocsTypeId = "reverse-target-no-assocs-type"
        val noAssocsTypeRef = ModelUtils.getTypeRef(noAssocsTypeId)

        registerType(
            TypeInfo.create {
                withId(noAssocsTypeId)
                withSourceId(noAssocsSourceId)
                withModel(
                    TypeModelDef.create {
                        withAttributes(
                            listOf(
                                AttributeDef.create {
                                    withId("targetText")
                                    withType(AttributeType.TEXT)
                                }
                            )
                        )
                    }
                )
            }
        )

        val noAssocsDataService = DbDataServiceImpl(
            DbEntity::class.java,
            DbDataServiceConfig.create {
                withTable(noAssocsSourceId)
            },
            noAssocsSchemaCtx
        )
        val noAssocsDao = DbRecordsDao(
            DbRecordsDaoConfig.create {
                withId(noAssocsSourceId)
                withTypeRef(noAssocsTypeRef)
            },
            modelServiceFactory,
            noAssocsDataService,
            DefaultDbPermsComponent(records, modelServiceFactory.workspaceService),
            computedAttsComponent,
            null
        )
        records.register(noAssocsDao)
        try {
            val t1 = records.create(noAssocsSourceId, mapOf("_type" to noAssocsTypeRef, "targetText" to "t1"))
            val t2 = records.create(noAssocsSourceId, mapOf("_type" to noAssocsTypeRef, "targetText" to "t2"))
            val knownSourceRef = EntityRef.create(APP_NAME, SOURCE_TYPE_ID, "known-source-no-assocs")

            // Register both the attribute id and source ref id while keeping ed_associations absent,
            // so this test genuinely discriminates the !assocsTableExists guard from attId == -1L / unknown ref.
            noAssocsSchemaCtx.doInNewTxn {
                noAssocsSchemaCtx.recordRefService.getOrCreateIdByEntityRef(knownSourceRef)
                val attId = noAssocsSchemaCtx.assocsService.getIdForAtt(ATT_MULTI_ASSOC, true)
                assertThat(attId).isGreaterThan(0L)
            }

            assertThat(noAssocsSchemaCtx.assocsService.isAssocsTableExists()).isFalse()

            fun assertNoAssocsQuery(predicate: Predicate, vararg expected: EntityRef) {
                val res = records.query(
                    RecordsQuery.create {
                        withSourceId(noAssocsSourceId)
                        withQuery(predicate)
                    }
                )
                assertThat(res.getRecords())
                    .describedAs("Predicate (missing ed_associations): $predicate")
                    .containsExactlyInAnyOrder(*expected)
                assertThat(res.getTotalCount())
                    .describedAs("totalCount (missing ed_associations): $predicate")
                    .isEqualTo(expected.size.toLong())
            }

            val revAtt = reverseAtt(ATT_MULTI_ASSOC)
            assertNoAssocsQuery(Predicates.eq(revAtt, knownSourceRef))
            assertNoAssocsQuery(Predicates.inVals(revAtt, listOf(knownSourceRef)))
            assertNoAssocsQuery(Predicates.not(Predicates.eq(revAtt, knownSourceRef)), t1, t2)
            assertNoAssocsQuery(
                Predicates.and(
                    Predicates.eq("targetText", "t1"),
                    Predicates.eq(revAtt, knownSourceRef)
                )
            )

            // Querying must not create ed_associations
            assertThat(noAssocsSchemaCtx.assocsService.isAssocsTableExists()).isFalse()
        } finally {
            records.unregister(noAssocsSourceId)
        }
    }

    @Test
    fun edgeCasesTest() {
        val t1 = targetDao.createRecord("targetText" to "t1")
        val t2 = targetDao.createRecord("targetText" to "t2")
        val src1 = sourceDao.createRecord(ATT_MULTI_ASSOC to listOf(t1))

        val revAtt = reverseAtt(ATT_MULTI_ASSOC)
        val unknownRef1 = EntityRef.create(APP_NAME, SOURCE_TYPE_ID, "unknown-src-1")
        val unknownRef2 = EntityRef.create(APP_NAME, SOURCE_TYPE_ID, "unknown-src-2")

        // Unknown source EntityRef: single, all-unknown array, mixed known + unknown array
        assertTargetQuery(Predicates.eq(revAtt, unknownRef1))
        assertTargetQuery(Predicates.not(Predicates.eq(revAtt, unknownRef1)), t1, t2)

        assertTargetQuery(Predicates.inVals(revAtt, listOf(unknownRef1, unknownRef2)))
        assertTargetQuery(Predicates.not(Predicates.inVals(revAtt, listOf(unknownRef1, unknownRef2))), t1, t2)

        assertTargetQuery(Predicates.inVals(revAtt, listOf(src1, unknownRef1)), t1)
        assertTargetQuery(Predicates.not(Predicates.inVals(revAtt, listOf(src1, unknownRef1))), t2)

        // Unregistered association attribute name (attId == -1L)
        val unregisteredRevAtt = reverseAtt("nonExistentAssocAtt")
        assertTargetQuery(Predicates.eq(unregisteredRevAtt, src1))
        assertTargetQuery(Predicates.not(Predicates.eq(unregisteredRevAtt, src1)), t1, t2)

        // Empty suffix (assoc_src_)
        assertTargetQuery(Predicates.eq(DbRecord.ASSOC_SRC_ATT_PREFIX, src1))
        assertTargetQuery(Predicates.not(Predicates.eq(DbRecord.ASSOC_SRC_ATT_PREFIX, src1)), t1, t2)

        // Null / empty string / empty array / array of blanks+nulls / non-array IN
        val invalidValuePredicates = listOf(
            Predicates.eq(revAtt, null),
            Predicates.eq(revAtt, ""),
            Predicates.eq(revAtt, "   "),
            Predicates.inVals(revAtt, emptyList<Any>()),
            Predicates.inVals(revAtt, listOf(null, "", "   ")),
            ValuePredicate(revAtt, ValuePredicate.Type.IN, src1.toString())
        )
        for (pred in invalidValuePredicates) {
            assertTargetQuery(pred)
            assertTargetQuery(Predicates.not(pred), t1, t2)
        }

        // Unsupported operators (gt, ge, lt, le, like): standalone, inside AND, and inside NOT
        val unsupportedPredicates = listOf(
            ValuePredicate(revAtt, ValuePredicate.Type.GT, src1),
            ValuePredicate(revAtt, ValuePredicate.Type.GE, src1),
            ValuePredicate(revAtt, ValuePredicate.Type.LT, src1),
            ValuePredicate(revAtt, ValuePredicate.Type.LE, src1),
            Predicates.like(revAtt, "%$src1%")
        )
        for (pred in unsupportedPredicates) {
            assertTargetQuery(pred)
            assertTargetQuery(
                Predicates.and(
                    Predicates.eq("targetText", "t1"),
                    pred
                )
            )
            assertTargetQuery(Predicates.not(pred), t1, t2)
        }
    }
}
