package ru.citeck.ecos.data.sql.records

/**
 * Special control attributes that can be passed during record mutation
 * to trigger specific behaviors instead of (or in addition to) a regular save.
 * These attributes are consumed by [ru.citeck.ecos.data.sql.records.dao.mutate.DbRecordsMutateDao]
 * and are never persisted as record data.
 */
object DbRecordsControlAtts {

    /**
     * Disable audit field updates (created/creator/modified/modifier) for this mutation.
     * System context only.
     */
    const val DISABLE_AUDIT = "__disableAudit"

    /**
     * Creation date of each content this mutation writes to the record's content attributes:
     * a new upload or a copy of a temporary file or of another record's content. The content's
     * `created` and the current version of a versionable record show this date instead of the
     * time of the mutation.
     *
     * Content can't be changed after it is written, so the date is passed with the mutation
     * that writes the content. In a mutation without content it does nothing. A value that
     * is not a date is an error.
     *
     * Only together with [DISABLE_AUDIT].
     */
    const val CONTENT_CREATED = "__contentCreated"

    /**
     * Creator of each content this mutation writes, as [CONTENT_CREATED] for the date:
     * a person ref or a user name. A user name with `@` is read as a ref, so such a user
     * is passed as a ref only: `emodel/person@user@example.com`. Without it the creator
     * is the current user.
     *
     * Only together with [DISABLE_AUDIT].
     */
    const val CONTENT_CREATOR = "__contentCreator"

    /**
     * Disable record lifecycle event emission (created, changed, deleted, statusChanged) for this mutation.
     * System context only.
     */
    const val DISABLE_EVENTS = "__disableEvents"

    /**
     * Disable automatic counter increments ([ru.citeck.ecos.model.lib.attributes.dto.computed.ComputedAttType.COUNTER],
     * including `_docNum` from `typeInfo.numTemplateRef`) when creating a new record, for example
     * during data import or migration when preserving original numbers or leaving them `null`.
     *
     * For each `COUNTER` attribute of the type, if the mutation payload contains a non-null value,
     * that value is coerced to the attribute's column type, stored, and exposed to dependent
     * computed attributes (`TEMPLATE`, `SCRIPT`), `dispNameTemplate`, and `localIdTemplate` in the
     * same mutation. If the key is omitted or `null`, the attribute stays `null` without calling
     * `ecosNumService`.
     *
     * Applies only to the mutated record itself (including a copy created by mutating an existing
     * record with a new unused `id`) and is not propagated to parent/child mutations in
     * [ru.citeck.ecos.data.sql.records.dao.mutate.RecMutAssocHandler] (back-reference updates only
     * mutate existing records where counters do not run, and inline child creation from content
     * objects does not propagate mutation control flags).
     *
     * Has no effect when updating an existing record: omitted counter attributes keep their stored
     * values without calling `ecosNumService`, explicitly supplied counter values (or [FULL_ATTS])
     * follow normal update rules, and explicit ID regeneration via [UPDATE_ID] retains its normal
     * update behavior.
     *
     * System context only. Cannot be used together with [UPDATE_COUNTER_ATT] in the same mutation.
     */
    const val DISABLE_COUNTERS = "__disableCounters"

    /**
     * Trigger a permissions recalculation for the record instead of a regular save.
     * Admin/system context only.
     */
    const val UPDATE_PERMISSIONS = "__updatePermissions"

    /**
     * Move the record (and its child records) to the specified workspace.
     * Admin/system context only.
     */
    const val UPDATE_WORKSPACE = "__updateWorkspace"

    /**
     * Change the record's external ID (extId) to the specified value.
     * Admin/system context only. Must be explicitly enabled in DAO config via [allowRecordIdUpdate].
     */
    const val UPDATE_ID = "__updateId"

    /**
     * Recalculate computed/calculated attributes for the record.
     * Admin/system context only.
     */
    const val UPDATE_CALCULATED_ATTS = "__updateCalculatedAtts"

    /**
     * Change the type of an existing record to the specified one.
     * Allowed only when the new type has the same sourceId as the current one,
     * so the record stays in the same records DAO.
     * Requires write permissions for the record.
     *
     * This is a standalone operation: all other attributes of the mutation are ignored
     * except [ru.citeck.ecos.model.lib.status.constants.StatusConstants.ATT_STATUS],
     * [DISABLE_AUDIT] and [DISABLE_EVENTS].
     *
     * The status attribute passed with a blank value resets the record status. This is
     * required to change type to the type without statuses in its model.
     *
     * When [DISABLE_AUDIT] is set, audit attributes (_created, _creator, _modified,
     * _modifier, _statusModified) passed by the same mutation are applied to the record:
     * they are processed before the type updating and their values are saved by it.
     */
    const val UPDATE_TYPE = "__updateType"

    /**
     * Atomically increment the specified counter attribute(s).
     * Accepts a single attribute name or a list of attribute names.
     */
    const val UPDATE_COUNTER_ATT = "__updateCounterAtt"

    /**
     * Supply the full set of record attributes as a JSON object.
     * When set to `true`, all existing attributes not present in the mutation payload
     * are treated as explicitly removed (set to null).
     * When set to a JSON object, its contents are used as the complete attribute map.
     */
    const val FULL_ATTS = "__fullAtts"

    /**
     * Take back the `_parent`/`_parentAtt` back-reference of a child **without deleting it**.
     *
     * Only meaningful together with [ru.citeck.ecos.data.sql.records.dao.mutate
     * .RecMutAssocHandler.MUTATION_FROM_PARENT_FLAG] and `_parent = null`, which
     * [ru.citeck.ecos.data.sql.records.DbRecordsDao.mutate] otherwise reads as "the parent has let
     * this child go" and answers by deleting the record - recursively, taking the links of every
     * unrelated record that pointed at it. That is the right answer for a parent dropping a child
     * and the wrong one for a parent that merely stops holding the link: a background transfer
     * undoing what it wrote, or an attribute that stopped being a child association.
     *
     * The mutation still clears both columns and still leaves the parent's own links alone.
     * Reserved for system context or internal parent-initiated detachment (`allowChildDetach`).
     */
    const val RELEASE_CHILD = "__releaseChild"
}
