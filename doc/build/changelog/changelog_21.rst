=============
2.1 Changelog
=============

.. changelog_imports::

    .. include:: changelog_20.rst
        :start-line: 5


.. changelog::
    :version: 2.1.11
    :include_notes_from: unreleased_21

.. changelog::
    :version: 2.1.10
    :released: December 4, 2026

    .. change::
        :tags: usecase, asyncio
        :tickets: 12803

        Added two-phase transaction support to the asyncio extension.  The
        :meth:`_asyncio.AsyncConnection.begin_twophase` method returns an
        :class:`_asyncio.AsyncTransaction` that provides the
        :meth:`_asyncio.AsyncTransaction.prepare` method along with the
        :attr:`_asyncio.AsyncTransaction.is_two_phase` and
        :attr:`_asyncio.AsyncTransaction.xid` attributes, and the
        :meth:`_asyncio.AsyncConnection.recover_twophase`,
        :meth:`_asyncio.AsyncConnection.commit_prepared` and
        :meth:`_asyncio.AsyncConnection.rollback_prepared` methods are added
        as proxies for the corresponding :class:`_engine.Connection` methods.
        Pull request courtesy Vinayak.

    .. change::
        :tags: bug, orm
        :tickets: 13799

        Fixed issue where criteria added to a relationship using
        :meth:`.PropComparator.and_` within :func:`_orm.lazyload`,
        :func:`_orm.selectinload` or :func:`_orm.subqueryload` would also be
        applied to further relationship loads of the same entity beneath that
        relationship, such as the next level of a self-referential relationship,
        filtering the collections at those levels as well.  The criteria now
        applies only to the relationship that the loader option refers to, as was
        already the case for :func:`_orm.joinedload`, so that additional rows may
        be loaded at deeper levels.  To apply the criteria to subsequent levels,
        :meth:`.PropComparator.and_` may be added to the loader option for each
        level, or in the case of :func:`_orm.selectinload`,
        :paramref:`_orm.selectinload.recursion_depth` may be used, where the
        criteria continues to apply to each level loaded by that recursion.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13817

        Fixed regression caused by :ticket:`8601` where
        :meth:`_sql.Select.filter_by` would raise
        :class:`_exc.AmbiguousColumnError` when selecting a mapped entity or
        attribute along with a SQL function, :class:`.hybrid_property` or other
        expression derived from that same entity, as the expression would be
        counted as a separate FROM clause entity.  Original pull request
        courtesy Frazer McLean.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13818

        Fixed regression caused by :ticket:`12168` where a collection-based
        :func:`_orm.relationship` using the
        :ref:`orm_declarative_native_dataclasses` feature with a
        :paramref:`_orm.relationship.collection_class` that is a function rather
        than a class, such as the one returned by :func:`.ordering_list`, would
        raise an error if :paramref:`_orm.relationship.default_factory` were set
        to the plain ``list``, ``set`` or ``dict`` type that the collection is
        based on.  The fix for :ticket:`13718` which accepts the plain collection
        type now applies to function-based collection factories as well.

    .. change::
        :tags: bug, oracle
        :tickets: 13829

        Fixed critical issue in the Oracle dialect's new JSON support where the
        key or path given to an index operation on a :class:`_types.JSON` column,
        such as ``table.c.data["key"]`` or ``table.c.data[("key", 1)]``, would be
        stored in the SQL compilation cache as part of the SQL string itself.
        Subsequent statements of the same structure that used a different JSON
        key would then use the cached SQL with the original key, returning or
        filtering on the wrong JSON element.  The parameters are now correctly
        rendered outside of the caching step.

.. changelog::
    :version: 2.1.9
    :released: November 16, 2026

    .. change::
        :tags: performance, engine
        :tickets: 13769

        Improved the performance of :meth:`_engine.Result.mappings` and
        :meth:`_asyncio.AsyncResult.mappings` when the Cython extensions are in
        use.  The conversion of each :class:`_engine.Row` into a
        :class:`_engine.RowMapping` is now performed within the compiled
        extension, rather than through a Python-level access of the
        :attr:`_engine.Row._mapping` attribute, substantially reducing per-row
        overhead when fetching rows as mappings.

    .. change::
        :tags: sql, bug
        :tickets: 13781

        Split the :attr:`.OperatorClass.COMPARISON` into equality and ordering
        operators (:attr:`.OperatorClass.EQUALITY` and
        :attr:`.OperatorClass.ORDERING`).
        The types :class:`_postgresql.HSTORE` and the type used
        by :meth:`.FunctionElement.table_valued` now have the
        :attr:`.OperatorClass.EQUALITY` operator class.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13783

        Fixed regression caused by :ticket:`11226` where a relationship to an
        aliased class against a correlated LATERAL subquery, when loaded with
        :func:`_orm.joinedload` in a query that includes DISTINCT or GROUP BY,
        would render the LATERAL without its correlation, returning incorrect
        rows. The correlated elements within the LATERAL are now adapted along
        with the rest of the eager join when the query is wrapped in a subquery.

    .. change::
        :tags: bug, orm
        :tickets: 13786

        Fixed issue where a relationship to an aliased class against a correlated
        LATERAL subquery would render the LATERAL without its correlation,
        returning incorrect rows, when loaded with :func:`_orm.selectinload`,
        :func:`_orm.subqueryload`, :func:`_orm.lazyload` or
        :func:`_orm.immediateload`, or when joined or joined eager loaded from an
        :func:`_orm.aliased` parent. The correlated elements within the LATERAL
        are now adapted to the parent in each of these cases.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13788

        Fixed regression caused by :ticket:`13748` where an ORM mapped dataclass
        that included a column using :func:`_orm.orm_insert_sentinel`, or a
        :func:`_orm.mapped_column` given a :class:`.ColumnDefault` or
        :class:`.Sequence` object for :paramref:`_orm.mapped_column.default`,
        would fail to flush, as the default object itself would be delivered to
        the INSERT statement as a parameter value.  These objects now apply to
        the :class:`.Column` only, and are no longer used as the Python-side
        default value of the attribute, which now remains ``None`` until the
        object is flushed.

    .. change::
        :tags: bug, mssql, reflection
        :tickets: 13789

        Fixed issue where reflection of a table's primary key constraint on SQL
        Server could block, or deadlock, against another session that was
        creating a table with a primary key within a transaction, for both
        regular and temporary tables.  The catalog query used for primary key
        reflection now skips rows that are locked by other sessions.

.. changelog::
    :version: 2.1.8
    :released: November 3, 2026

.. changelog::
    :version: 2.1.7
    :released: November 3, 2026

    .. change::
        :tags: bug, typing
        :tickets: 13654

        Fixed typing issue where constructs that infer their Python type from a
        SQL type argument could not be assigned to a wider declared type, such as
        ``x: Column[int | None] = Column(Integer)`` or ``x: ColumnElement[int |
        None] = cast(expr, Integer)``, which raised an incompatible argument error
        under mypy and an incompatible assignment error under pyright.  The
        construct still infers its type from the given SQL type, where
        ``Column(Integer)`` is typed as ``Column[int]``; this type may now be
        widened by the declared type, which is also where nullability is
        indicated.  This applies to :class:`_schema.Column`, :func:`.cast`,
        :func:`_sql.try_cast`, :func:`.type_coerce`, :func:`.bindparam`,
        :func:`_sql.literal`, :func:`_sql.column`, :func:`_sql.literal_column`,
        :func:`_sql.label`, :meth:`_expression.ColumnElement.cast`,
        :class:`.Function`, :class:`_types.ARRAY` and
        :class:`_postgresql.ARRAY`, including when these are passed to ORM
        constructs such as :func:`_orm.column_property`, :func:`_orm.deferred`
        and :func:`_orm.query_expression` that are assigned to a wider
        ``Mapped[]`` annotation.

        This includes assignment of a :class:`_schema.Column` to a wider
        :class:`_schema.Named` annotation within a :class:`_schema.TypedColumns`
        class, e.g. ``x: Named[int | None] = Column(SmallInteger)``, for which
        :class:`_schema.Named` is now covariant.

    .. change::
        :tags: feature, orm
        :tickets: 13685

        Added :attr:`_orm.SessionTransaction.connections` and
        :meth:`_orm.SessionTransaction.bound_connection`, which return the
        connections a :class:`_orm.SessionTransaction` has already acquired,
        without acquiring a new one.  This allows, for example, checking whether
        any connection in the transaction has been invalidated before emitting
        further SQL.  A SAVEPOINT transaction returned by
        :meth:`_orm.Session.begin_nested` reports only the connections used
        within that SAVEPOINT; the root transaction returned by
        :meth:`_orm.Session.get_transaction` reports all connections.  The same
        accessors are available on :class:`_asyncio.AsyncSessionTransaction`,
        returning :class:`_asyncio.AsyncConnection` objects.  Pull request
        courtesy Artur Shiriev.

        .. seealso::

            :attr:`_orm.SessionTransaction.connections`

            :meth:`_orm.SessionTransaction.bound_connection`

    .. change::
        :tags: bug, orm, regression
        :tickets: 13714

        Fixed regression caused by :ticket:`13070` where using two or more
        :func:`.orm.with_loader_criteria` options for different entities, where
        the criteria of each referred to the other entity, such as by using
        :meth:`.RelationshipProperty.Comparator.any` and
        :meth:`.RelationshipProperty.Comparator.has`, would fail with a
        ``RecursionError`` when compiling.  A loader criteria option is now
        no longer applied to a SELECT that's nested at any level within its own
        criteria; previously this was only checked for the immediate SELECT
        within the criteria.  This also repairs the same ``RecursionError`` for
        criteria which refer to each other using explicit subqueries, an issue
        also present in the 2.0 series.  No backport is planned at the moment as
        this is an unusual use case.

    .. change::
        :tags: bug, orm
        :tickets: 13715

        Fixed issue where :meth:`_orm.Session.merge_all` did not disable autoflush
        while merging, as :meth:`_orm.Session.merge` does, so that a lazy load
        emitted during the merge cascade could autoflush a partially merged
        object, leading to integrity errors or other failures.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13718

        Fixed regression caused by :ticket:`12168` where a collection-based
        :func:`_orm.relationship` using the
        :ref:`orm_declarative_native_dataclasses` feature with a custom
        :paramref:`_orm.relationship.collection_class` such as
        :func:`_orm.attribute_keyed_dict` would raise an error if
        :paramref:`_orm.relationship.default_factory` were set to the plain
        ``dict``, ``list`` or ``set`` type that the collection class is based on,
        such as ``default_factory=dict`` for :func:`_orm.attribute_keyed_dict`.
        The plain collection type is now accepted as the
        :paramref:`_orm.relationship.default_factory` in addition to the exact
        collection class.

    .. change::
        :tags: bug, sql, regression
        :tickets: 13719

        Fixed regression caused by :ticket:`12736` where the
        :meth:`_sql.ColumnOperators.is_` and :meth:`_sql.ColumnOperators.is_not`
        operators were assigned to the :attr:`.OperatorClass.COMPARISON` operator
        class, which is not present on all datatypes.  As these operators are valid
        for every SQL datatype, they are now part of :attr:`.OperatorClass.BASE`,
        so that expressions such as ``hstore_column.is_not(None)`` no longer emit a
        deprecation warning.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13726

        Fixed regression caused by :ticket:`5987` where the :func:`.selectinload`
        loader strategy, when loading a many-to-many relationship against an
        aliased target, such as when using :meth:`.PropComparator.of_type` with a
        single-inheritance subclass or an :func:`.aliased` construct, would render
        the join between the association table and the aliased target using the
        unaliased table name, producing invalid SQL.

    .. change::
        :tags: bug, engine, regression
        :tickets: 13738

        Fixed regression where a checked-out pool connection that was garbage
        collected as part of a reference cycle would not be returned to the pool
        on Python 3.15, permanently consuming a slot in the pool.  This occurred
        because Python 3.15 changed the garbage collector to clear weak references
        that have no callback only after weak reference callbacks have run, which
        interfered with the pool's ``weakref.finalize()`` based cleanup introduced
        in 2.1.0rc2.  An ORM :class:`_orm.Session` or :class:`_engine.Connection`
        that was dropped without being closed while in a transaction was affected.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13744, 13745

        Fixed issue where a SAVEPOINT started by :meth:`_orm.Session.begin_nested`
        would apply execution options to the connection a second time, causing
        options such as ``isolation_level`` to raise.  Additionally, execution
        options passed to :meth:`_orm.Session.connection` within a SAVEPOINT are
        now ignored with a warning if the connection is already present, as
        documented, where previously they were applied.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13748

        Fixed regression caused by :ticket:`12168` where a
        :func:`_orm.mapped_column` using
        :paramref:`_orm.mapped_column.use_existing_column` along with
        :paramref:`_orm.mapped_column.default` in an
        :ref:`orm_declarative_native_dataclasses` mapping would not persist the
        given default value.  As the existing :class:`_schema.Column` from the
        superclass table is mapped in this case, the default value would not take
        effect for INSERT, and the default from the superclass column, if any,
        would be used instead.  The unit of work now delivers the dataclass
        default of an attribute that was never set to the INSERT statement in
        those cases where the mapped :class:`_schema.Column` does not supply that
        same default, while the attribute continues to remain un-set until the
        object is flushed, so that the behaviors established by :ticket:`12168`
        are maintained.

        This includes a behavioral change for an attribute that is set to ``None``
        explicitly, which the ORM treats as the default case for a column that has
        a default, as described at :ref:`session_forcing_null`.  Such an attribute
        now receives the dataclass default of the subclass, consistent with an
        attribute that was never set, where previously the default of the
        superclass column would take effect.

.. changelog::
    :version: 2.1.6
    :released: October 21, 2026

    .. change::
        :tags: usecase, engine
        :tickets: 13697

        Added :paramref:`.make_url.keep_blank_values` and
        :paramref:`.URL.update_query_string.keep_blank_values` parameters, which
        when set to True retain query string parameters with blank values such as
        ``key=`` in the :attr:`.URL.query` dictionary as empty strings. This allows
        a :class:`.URL` with empty-string query values to round trip through
        :meth:`.URL.render_as_string` and :func:`.make_url`. The default behavior
        of omitting blank values is unchanged, as dialects may not accept an empty
        string for query parameters that are coerced to other types.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13701

        Fixed regression caused by :ticket:`13070` where using more than one
        :func:`.orm.with_loader_criteria` option for the same entity, where the
        criteria made use of correlated subqueries referring to that entity, would
        fail with a ``RecursionError`` when compiling.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13709

        Fixed regression caused by the new implementation of ``.params()`` for
        statements introduced in :ticket:`7066`, where parameter values passed to
        the ``.params()`` method of an ORM statement created using
        :meth:`.Select.from_statement` would not be applied when the statement
        was compiled without the compiled statement cache, such as when the cache
        was disabled or when the statement was stringified directly, leading to
        an error that a value is required for the bound parameter.

.. changelog::
    :version: 2.1.5
    :released: October 16, 2026

    .. change::
        :tags: feature, orm
        :tickets: 13650

        Added the :class:`_orm.Unmapped` annotation and the
        :func:`_orm.unmapped_column` construct, providing a declarative-compatible
        approach to having "excluded" columns in a Declarative model, that is,
        columns that are part of the :class:`_schema.Table` but are not mapped,
        replacing the use of :paramref:`_orm.Mapper.exclude_properties` for this
        purpose when using a Declarative mapping.

        .. seealso::

            :ref:`orm_declarative_unmapped_column`

    .. change::
        :tags: deprecated, orm
        :tickets: 13650

        Using the :paramref:`_orm.Mapper.exclude_properties` or
        :paramref:`_orm.Mapper.include_properties` parameters on a Declarative
        mapping to exclude attributes that are declared on the class, such as with
        :func:`_orm.mapped_column`, is deprecated and now emits a deprecation
        warning.  This use was never supported, and depending on the arguments
        passed to :func:`_orm.mapped_column`, the attribute could remain mapped
        regardless; in particular, as of 2.1 this includes ORM mapped dataclasses
        where :paramref:`_orm.mapped_column.default` is present.  The new
        :func:`_orm.unmapped_column` construct should be used instead.  Excluding
        columns that are present only in the :class:`_schema.Table`, such as those
        from ``__table__``, ``__table_args__`` or table reflection, is not
        affected.

.. changelog::
    :version: 2.1.4
    :released: October 7, 2026

    .. change::
        :tags: bug, engine, regression
        :tickets: 13639

        Fixed regression where iterating a :class:`.Result` directly would create
        reference cycles that prevented the :class:`.Result` along with the DBAPI
        cursor from being freed immediately, instead relying upon cyclic GC to free
        it; also fixed a similar issue when using scalar-returning methods such as
        :meth:`.Result.scalars`.  The issues were introduced as part of a 2.1
        refactoring of :class:`.Result` into Cython code.


    .. change::
        :tags: bug, sql, regression
        :tickets: 13642

        Fixed regression where stringifying a statement that includes the
        :class:`_functions.aggregate_strings` function, such as via ``str()``,
        would raise ``TypeError``.  Additionally, compiling the function with the
        default dialect or with a third party dialect that doesn't provide its own
        rendering for this function now raises :class:`.CompileError` rather than
        ``TypeError``.

    .. change::
        :tags: bug, postgresql, regression
        :tickets: 13657

        Fixed regression in the asyncpg dialect where a failure to start a
        transaction, such as when an asyncpg connection is used from a different
        event loop than the one it was created on, would leave the failed asyncpg
        transaction in place, so that the subsequent rollback raised an
        ``InterfaceError`` that masked the original error.

    .. change::
        :tags: bug, engine
        :tickets: 13657

        Fixed issue where an exception raised by the rollback performed within
        :meth:`_engine.Connection.close`, which was not otherwise classified as a
        disconnect, would leave the :class:`_engine.Connection` open and its
        pooled DBAPI connection checked out, emitting a warning when later
        garbage collected; for an asyncio driver, the connection could not be
        closed at that point and was leaked.  The DBAPI connection is now
        returned to the pool, which resets it as usual, invalidating it if that
        reset fails as well, and the original exception is raised.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13659

        Fixed regression caused by :ticket:`13333` where assigning a
        :class:`.MetaData` object to the ``metadata`` attribute of a mapped
        Declarative class, in order to place that class's :class:`.Table` in a
        :class:`.MetaData` collection other than that of the
        :class:`_orm.registry`, would emit a warning that the attribute name
        ``metadata`` should be left reserved.  The warning is now emitted only
        when the ``metadata`` attribute is assigned to an object other than a
        :class:`.MetaData`.

.. changelog::
    :version: 2.1.3
    :released: October 2, 2026

    .. change::
        :tags: bug, orm, regression
        :tickets: 13634

        Fixed regression where columns delivered to a mapped class from an
        unmapped :class:`_orm.MappedAsDataclass` mixin, or from a class decorated
        with :func:`_orm.unmapped_dataclass`, would not be placed in the
        :class:`_schema.Table` in the order in which they were declared on the
        mixin; columns that had no dataclass default, such as a primary key column
        with no :paramref:`_orm.mapped_column.default`, or which made use of
        :paramref:`_orm.mapped_column.default_factory`, would be moved after the
        remaining columns of the mixin.

    .. change::
        :tags: bug, sql, regression
        :tickets: 13635

        Fixed regression caused by the new implementation of
        :meth:`.ExecutableStatement.params` where parameter values established
        using this method would not be rendered when compiling the statement with
        the ``literal_binds`` compiler option, instead rendering NULL with a
        warning.

.. changelog::
    :version: 2.1.2
    :released: October 2, 2026

    .. change::
        :tags: bug, sql
        :tickets: 13616

        The plain string portions of a :func:`_sql.tstring` construct are no
        longer scanned for bound parameter names in the ``:name`` format, and no
        longer interpret the ``\:`` escape sequence; the text is now rendered
        exactly as given.  Previously, each string portion was parsed in the same
        way as :func:`_sql.text`, so that a colon within a quoted SQL string, such
        as ``'time is :now'``, would be rendered as a bound parameter, failing at
        execution time.

        This change is a breaking change in the behavior of the newly introduced
        :func:`_sql.tstring` feature, as the former use of ``text()``
        inadvertently provided a behavior that wasn't intended.  In order to embed
        an explicit parameter in the SQL generated by :func:`_sql.tstring`,
        :func:`_sql.bindparam` may be used directly, e.g.
        ``tstring(t"SELECT {bindparam('p')}")``.

    .. change::
        :tags: bug, engine, regression
        :tickets: 13619

        Fixed regression where result rows delivered by the DBAPI as a subclass of
        ``tuple`` would fail to be processed when the Cython extensions were in
        use, raising ``TypeError: Expected tuple``.  Such rows are now converted to
        a plain ``tuple``, as was the case in 2.0.  Rows delivered as a plain
        ``tuple``, or as a sequence that is not a ``tuple`` at all such as
        asyncpg's ``Record``, were not affected.  Drivers such as the Databricks
        SQL connector return rows that are ``tuple`` subclasses.

    .. change::
        :tags: bug, schema, regression
        :tickets: 13625

        Fixed issue where the internal copies of :class:`.Enum`,
        :class:`_postgresql.DOMAIN` and other :class:`.SchemaType` types produced
        when the type is adapted to a dialect-specific implementation would
        register themselves with the :class:`.MetaData` collection that is queried
        by :meth:`.MetaData.get_schema_objects`, in addition to the original type.
        As a new dialect-level copy is produced for each new :class:`.Dialect`
        instance, such as each time ``str()`` is called on a statement referring
        to a column using :class:`.Enum`, the collection would grow without bound
        and lead to excessive memory use.  Only the type constructed by the user
        is now registered.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13626

        Fixed regression caused by :ticket:`5987` where the :func:`.selectinload`
        loader strategy would ignore additional criteria present in the
        :paramref:`_orm.relationship.primaryjoin` of a many-to-many relationship,
        such as a comparison against a column on the association table or on the
        parent table, loading related rows that should have been excluded.  The
        ``omit_join`` optimization for many-to-many relationships is now only used
        when the primaryjoin consists solely of comparisons between the parent's
        primary key columns and the association table.

.. changelog::
    :version: 2.1.1
    :released: September 25, 2026

    .. change::
        :tags: bug, platform
        :tickets: 13604

        Removed the legacy underscore-separated extra names such as
        ``mssql_pymssql`` and ``postgresql_psycopg`` from ``pyproject.toml``.
        They normalize to the same names as the existing dash-separated extras,
        which is disallowed by :pep:`685`, and caused the 2.1.0 source
        distribution to fail to build with installers that enforce this rule,
        such as uv. The underscore spellings continue to work when installing,
        as installers normalize extra names before matching them.

.. changelog::
    :version: 2.1.0
    :released: September 24, 2026

    .. change::
        :tags: feature, orm
        :tickets: 12575

        Added :paramref:`_orm.composite.column_template` parameter to
        :func:`_orm.composite`.  When the composite class is a dataclass, this
        parameter accepts a string template such as ``"person_%s"``, containing
        exactly one ``%s`` placeholder, that's used to generate column names for
        dataclass fields that don't otherwise have an explicit name, rather than
        using the bare field name.  This removes the need to hand-write a
        :func:`_orm.mapped_column` for each field when the same composite dataclass
        is mapped multiple times on the same class with different column-name
        prefixes.  Pull request courtesy Leonardo Rosa.

        .. seealso::

            :ref:`composite_column_template`

    .. change::
        :tags: usecase, postgresql
        :tickets: 13577

        PostgreSQL index reflection now reports so-called "invalid" indexes with
        ``postgresql_invalid=True`` in the Inspector's ``dialect_options``.
        Reflected :class:`.Index` objects expose this state in the new
        read-only :attr:`.Index.reflect_only_elements` mapping, separate from
        DDL options.  Added new marker :attr:`.DialectKWArgConst.REFLECTED_ONLY`
        which may be used by third party dialects for similar features within
        the :attr:`.DefaultDialect.construct_arguments` registry.  Pull request
        courtesy Max Azatian.

        .. seealso::

            :ref:`postgresql_invalid_index_reflection`

    .. change::
        :tags: bug, mssql
        :tickets: 13585

        Adjusted the ``mssql+mssqlpython`` dialect for mssql-python version 1.15,
        which now binds all Python ``Decimal`` values as ``SQL_NUMERIC``.  The
        conversion of very large and very small ``Decimal`` values to strings,
        carried over from the pyodbc dialect, is no longer applied for this
        version of the driver, as the string values would otherwise be converted
        by SQL Server to the narrower numeric type of other ``Decimal`` values in
        the same statement, such as within a multiple-row INSERT, raising an
        arithmetic overflow error.

    .. change::
        :tags: bug, mssql
        :tickets: 13585

        Fixed issue where :attr:`.Dialect.dbapi_version` would raise
        ``AttributeError`` for the ``mssql+mssqlpython`` dialect, as the version
        was looked up using a ``version`` attribute that is not present on the
        ``mssql_python`` module, rather than ``__version__``.

.. changelog::
    :version: 2.1.0rc2
    :released: September 24, 2026
    :released: September 8, 2026

    .. change::
        :tags: usecase, orm
        :tickets: 13563

        The collection of per-mapper / per-table binds established by the
        :paramref:`_orm.Session.binds` parameter, as well as by the
        :meth:`_orm.Session.bind_mapper` and :meth:`_orm.Session.bind_table`
        methods, is now available publicly as :attr:`_orm.Session.binds`; the
        collection was previously stored under a private, name-mangled attribute.
        It is an immutable dictionary, and is replaced rather than mutated when a
        new bind is added, so a reference to it will not observe subsequent
        changes.  The collection is also proxied by
        :class:`_orm.scoping.scoped_session`.

        .. seealso::

            :ref:`change_13563`

    .. change::
        :tags: usecase, asyncio
        :tickets: 13563

        :attr:`_asyncio.AsyncSession.bind` and
        :attr:`_asyncio.AsyncSession.binds` are now always present and are
        derived from the underlying :attr:`_asyncio.AsyncSession.sync_session`,
        translated back into their asyncio equivalents.  Added
        :meth:`_asyncio.AsyncSession.get_async_bind`,
        :meth:`_asyncio.AsyncSession.bind_mapper` and
        :meth:`_asyncio.AsyncSession.bind_table` as the asyncio-facing
        counterparts to the :class:`_orm.Session` methods of the same name.
        Both attributes, along with
        :meth:`_asyncio.AsyncSession.get_async_bind`, are proxied by
        :class:`_asyncio.async_scoped_session`.

        .. seealso::

            :ref:`change_13563`

    .. change::
        :tags: bug, orm declarative
        :tickets: 9147

        Fixed memory issue where a declarative class making use of the
        ``__declare_first__()`` or ``__declare_last__()`` hooks could never be
        garbage collected, as each such class established its own permanent
        :class:`_orm.Mapper`-wide event listener referring to it.  These hooks
        are now invoked by :class:`_orm.registry`-local :class:`.RegistryEvents`
        listeners which refer to the classes weakly, and which are invoked only
        for the :class:`_orm.registry` being configured.  As the hooks are now
        located as the class is added to the :class:`_orm.registry`, they also
        take effect for classes mapped using
        :meth:`_orm.registry.map_imperatively`.

        .. seealso::

            :ref:`change_9147`

    .. change::
        :tags: changed, engine

        Improved the implementation of :class:`_pool.Pool` to use
        ``weakref.finalize()`` instead of a ``weakref.ref()`` finalizer to handle
        GC cleanup of non-detached, pooled connections that were not explicitly
        closed.

.. changelog::
    :version: 2.1.0rc1
    :released: September 24, 2026
    :released: August 31, 2026

    .. change::
        :tags: bug, misc
        :tickets: 10748

        Allowed the inspection registry to replace an existing registration with a
        reloaded callable from the same module and name. This avoids an assertion
        failure for tooling that unloads and reloads SQLAlchemy modules while still
        rejecting conflicting registrations. Pull request courtersy w-Jessamine.

    .. change::
        :tags: usecase, postgresql
        :tickets: 11122, 13432

        Added ``postgresql_with`` support to :class:`.CreateView` for specifying
        PostgreSQL view options such as ``security_invoker``, ``security_barrier``,
        and ``check_option``, rendered as a ``WITH (...)`` clause between the view
        name and the ``AS`` keyword. Additionally, the ``postgresql_with`` parameter
        accepted by :class:`_schema.Table` and :class:`_schema.Index` now correctly
        renders Python boolean values as ``true``/``false`` (lowercase), and
        ``None`` values as the parameter name alone without an ``= value`` portion.
        Pull request courtesy alphavector.

    .. change::
        :tags: usecase, orm
        :tickets: 11297

        Improved the error message raised when a :class:`.Session` is used
        inside a context manager after the transaction has been rolled back due
        to an exception. The ``InvalidRequestError`` now includes the original
        exception that triggered the rollback, making it clearer why the
        transaction is no longer active. Pull request courtesy Ilan Keshet.

    .. change::
        :tags: usecase, orm
        :tickets: 12398

        Improved error messages raised when ORM loader strategy options cannot be
        applied to a query.  Messages now render the offending option in a
        user-friendly form such as ``joinedload(User.orders)`` rather than exposing
        internal class and path representations, and the "does not apply to root
        entities" message now includes the option that triggered the error.  The
        same user-friendly rendering is also applied to the "conflicting loader
        strategy" message and to the ``of_type()`` representation in "does not
        link" messages.  Originating pull request courtesy Jan Vollmer.

    .. change::
        :tags: usecase, sqlite
        :tickets: 13113

        Added support for multiple ``ON CONFLICT`` clauses within a single
        statement for the SQLite :func:`_sqlite.insert` construct; the
        :meth:`_sqlite.Insert.on_conflict_do_update` and
        :meth:`_sqlite.Insert.on_conflict_do_nothing` methods may now each be
        invoked more than once against the same construct, where the clauses
        render in the order in which they were established and are evaluated by
        SQLite in that order.  As SQLite allows only the last ``ON CONFLICT``
        clause to omit its conflict target, a
        :meth:`_sqlite.Insert.on_conflict_do_nothing` call that omits
        :paramref:`_sqlite.Insert.on_conflict_do_nothing.index_elements` must be
        the last clause established.  Documentation is added at
        :ref:`sqlite_on_conflict_multiple`.  Pull request courtesy Diemid
        Berozkin.

    .. change::
        :tags: bug, orm, regression
        :tickets: 13227

        Fixed regression caused by the dataclasses change in :ticket:`12168` where
        passing :paramref:`_orm.relationship.default_factory` as ``list`` to a
        relationship that used the :class:`_orm.WriteOnlyMapped` or
        :class:`_orm.DynamicMapped` annotation would raise an error at mapper
        configuration time, as these relationships have no ``collection_class``.
        ``list`` is now accepted for these relationships, which behave the same
        as ordinary collections in this regard; the factory itself is never
        invoked, and a newly constructed object begins with an empty
        collection. Documentation is added at :ref:`write_only_dataclasses`
        illustrating the use of write only and dynamic relationships with ORM
        mapped dataclasses.

    .. change::
        :tags: schema, performance
        :tickets: 13311

        Created new reflection method :meth:`_reflection.Inspector.has_multi_table`
        to check the existence of multiple tables at once, allowing for
        better performance when checking many tables. Like the other "multi"
        reflection methods, the default dialect offers a default implementation
        that just call the single method in a loop. Backends that wish to take
        advantage of this new method can implement it in their dialects.
        The PostgreSQL, Oracle and SQL Server dialects have been updated to use
        this new method.
        The implementation of :meth:`_schema.MetaData.create_all` has been updated
        to make use of this new method to check the existence of the tables,
        reducing the number of round trips to the database when creating many tables.

    .. change::
        :tags: bug, oracle
        :tickets: 13420

        Updated the oracledb async dialect where the async cursor adapter invoked
        ``__enter__()`` rather than ``__aenter__()`` on the underlying cursor.
        While these are equivalent in oracledb itself, the correct async form is
        now used for correctness. As ``AsyncCursor.__aenter__()`` was added in
        oracledb 2.0.1, the minimum supported oracledb version is now 2.0.1,
        declared via the ``oracle-oracledb`` extra.  Pull request courtesy AVRC26.

    .. change::
        :tags: deprecated, sqlite
        :tickets: 13433

        Deprecated the selection of a single-connection pool class, i.e.
        :class:`.SingletonThreadPool` for pysqlite or :class:`.StaticPool` for
        aiosqlite, based on the presence of the ``mode=memory`` query string
        argument in a SQLite URL.  Pool selection for SQLite is intended to be
        based on the database name alone, where only ``:memory:`` or an empty
        database name indicate a memory database; interpreting the query string
        additionally requires that assumptions be made regarding whether or not
        the resulting database can be shared among multiple connections.  In a
        future release, such URLs will make use of :class:`.QueuePool` or
        :class:`.AsyncAdaptedQueuePool` as would any other URL.  This notably
        includes the shared cache form
        ``sqlite:///file:mydb?mode=memory&cache=shared&uri=true``, for which a
        queue pool is in fact the appropriate class, as a shared cache database
        supports multiple concurrent connections, whereas a single-connection
        pool causes such connections to share one transaction state.
        Applications that rely upon the present behavior should indicate the
        intended pool using the :paramref:`_sa.create_engine.poolclass`
        parameter.  Pull request courtesy Itachi-0xAI.

    .. change::
        :tags: bug, sqlite
        :tickets: 13433

        Added a warning for query string arguments that are passed to a SQLite
        URL without the ``uri=true`` argument also being present, and which are
        not accepted by the ``sqlite3`` driver itself.  SQLite URI arguments
        such as ``mode`` or ``cache`` take effect only when URI mode is in use;
        without it they were previously discarded silently, so that a URL such
        as ``sqlite:///file:mydb?mode=memory`` would connect to a file on disk
        named ``file:mydb``.  Arguments intended for the driver itself may be
        passed using the :paramref:`_sa.create_engine.connect_args` parameter.

    .. change::
        :tags: bug, documentation, sqlite
        :tickets: 13433

        Corrected the SQLite documentation regarding shared cache memory
        databases, which incorrectly indicated that the named form
        ``sqlite:///file:mydb?mode=memory&cache=shared&uri=true`` makes use of
        :class:`.QueuePool`; a single-connection pool is used for this form.
        Documentation has also been added noting that a shared cache database
        exists only for as long as at least one connection to it remains open,
        so that ordinary pool operations such as
        :meth:`_engine.Engine.dispose` or use of
        :paramref:`_sa.create_engine.pool_recycle` will discard its contents.

    .. change::
        :tags: bug, mssql
        :tickets: 13441

        Improved disconnect detection for the ``mssql+mssqlpython`` dialect.
        Connection-level failures such as a dropped or reset network connection
        are now recognized by consulting the ``driver_error`` attribute of the
        exception, in addition to the message-based checks that were already in
        place, so that the affected connection is invalidated and the pool
        "pre ping" feature is able to recycle it.  Pull request courtesy Sam
        Debruyn.

    .. change::
        :tags: bug, oracle
        :tickets: 13479

        Fixed issue in the Oracle dialects where a :class:`_types.JSON` value would
        be returned as an undecoded string for any JSON expression that is not a
        JSON column, such as a bound parameter, as well as for textual constructs
        with positional columns, such as :func:`_expression.text` combined with
        :meth:`_expression.TextClause.columns`.

    .. change::
        :tags: usecase, orm
        :tickets: 13505

        Python source generated at runtime is now compiled against a descriptive
        filename which is registered with the :mod:`linecache` module, so that
        generated functions appearing on a stack trace render with their source
        rather than as an opaque ``File "<string>"`` frame.  This allows tools
        like ``pdb`` and :func:`inspect.getsource` to work with these generated
        source blocks as well.  The new feature is applied to the instrumentation
        applied to an ORM object's ``__init__`` method, as well as throughout
        SQLAlchemy functions that are internally instrumented.

    .. change::
        :tags: performance, sql
        :tickets: 13506

        Improved the performance of SQL cache key generation by moving the
        traversal into the Cython extension modules.  The set of attributes that
        participate in the cache key for a particular construct, along with the
        handler that applies to each one, is now resolved once at class setup
        time into a structure that the compiled traversal consumes directly, so
        that the chain of identity comparisons that formerly rediscovered this
        per attribute, per cache key is no longer run at all.  Benchmarks against
        a range of Core and ORM statements show cache key generation running
        approximately 1.5 to 2.2 times faster in a build with the Cython
        extensions compiled, and approximately 1.05 to 1.2 times faster in a
        pure Python build, with the generated cache keys themselves unchanged.

    .. change::
        :tags: bug, orm
        :tickets: 13507

        Fixed long-standing issue where an object that was loaded at more than one
        path within a single query, such as when a chain of :func:`_orm.joinedload`
        options leads back to an entity that was also loaded at the top level of
        the query, would retain the loader options of whichever path the query
        happened to see last, which varied with the loader strategy in use.  The
        options an object retains are applied to all forms of :term:`lazy loading`
        for that object, so an otherwise identical set of options could behave
        differently depending on the loader strategy.  The shallowest path is now
        favored, which is deterministic.

        .. seealso::

            :ref:`change_13507`

    .. change::
        :tags: usecase, schema
        :tickets: 13526

        :class:`.ForeignKeyConstraint` now accepts a constraint which names the
        same local column more than once, such as ``FOREIGN KEY (a, a) REFERENCES
        r (b, c)``.  This form is valid SQL and constrains the referenced row so
        that two of its columns are equal; it previously raised
        :class:`.ArgumentError`.  Such a constraint now emits and reflects like any
        other composite foreign key; the workaround added in 2.0 for
        :ticket:`13525`, which skipped such a constraint during reflection, is
        removed as it is no longer needed.  As part of this change, the check that
        the number of constrained columns matches the number of referenced columns
        no longer counts distinct column names, so that a genuine mismatch such as
        ``ForeignKeyConstraint(["x", "x"], ["r.b"])``, which was formerly accepted
        and silently dropped a column, is now rejected.

        .. seealso::

            :ref:`change_13526`

    .. change::
        :tags: bug, sql
        :tickets: 13534

        Fixed issue where two bound parameters whose names differ only in the
        characters listed in
        :attr:`.SQLCompiler.bindname_escape_characters`, such as those generated
        for columns named ``"a.b"`` and ``"a_b"``, would be rendered using the
        same name in the compiled statement, as those characters are escaped only
        as the parameter is rendered.  The value for one of the two parameters was
        then silently used for both, affecting SELECT criteria as well as the
        VALUES and SET clauses of INSERT and UPDATE statements, where a value
        could be written to the wrong column.  Escaped parameter names are now
        disambiguated against the names already in use.  The ``.key`` of each
        :class:`.BindParameter` is unaffected, so parameter dictionaries passed
        by the caller continue to be keyed as before.

    .. change::
        :tags: bug, sql
        :tickets: 13535

        Fixed issue where an empty string passed to
        :meth:`.IdentifierPreparer.quote`, such as the name of a
        :class:`.Table` constructed with a blank name, would raise
        ``IndexError`` rather than being rendered.  An empty identifier is now
        always quoted.  While a blank name is not a legal identifier on most
        backends, SQLite accepts one, so such a table may be delivered by
        reflection; a table with a blank name can now be used in SELECT, INSERT,
        UPDATE, DELETE and DDL statements.

    .. change::
        :tags: bug, schema
        :tickets: 13538

        Fixed issue where a :class:`_schema.ForeignKey` which refers to a table or
        column whose name contains a dot would be interpreted incorrectly, as the
        dotted string form of the target could not be told apart from the
        separator between a schema, table and column name.  Foreign key targets
        are now tracked as their individual schema, table and column names
        throughout, and are no longer derived by splitting a dotted string.

    .. change::
        :tags: usecase, schema
        :tickets: 13538

        Added new :class:`_schema.ForeignKey` accessors
        :attr:`_schema.ForeignKey.target_tokens`,
        :attr:`_schema.ForeignKey.target_column` and
        :attr:`_schema.ForeignKey.target_table_key`, as well as new
        ForeignKey-related datastructure :class:`_schema.ForeignKeyTarget`.
        :class:`_schema.ForeignKeyTarget` is now accepted as a constructor
        argument as well.  See :class:`_schema.ForeignKey` for new datamembers and
        usage patterns.

    .. change::
        :tags: deprecated, schema
        :tickets: 13538

        :attr:`_schema.ForeignKey.target_fullname` is now a legacy accessor, and
        raises :class:`.InvalidRequestError` when the target has no unambiguous
        dotted string form, which is the case when the target table or column name
        contains a dot, or when a schema name is present with no column name.  No
        SQLAlchemy internals make use of the attribute any longer; new code should
        use :attr:`_schema.ForeignKey.target_tokens`.

    .. change::
        :tags: usecase, orm
        :tickets: 2943

        When a subclass overrides a :func:`_orm.validates` method using the
        same method name as the parent class, only the subclass validator is
        now invoked for instances of the subclass.  The subclass validator
        may call ``super()`` to also invoke the parent class validator.
        Previously, the parent validator was always used regardless of
        whether the subclass provided an override.  Pull request courtesy
        Indivar Mishra.

        .. seealso::

            :ref:`validators_subclass_override`

    .. change::
        :tags: usecase, postgresql
        :tickets: 6511

        The PostgreSQL dialect now reflects the schema of a schema-qualified
        column or :class:`_postgresql.DOMAIN` collation, populating the new
        :paramref:`.String.collation_schema` /
        :paramref:`_postgresql.DOMAIN.collation_schema` parameters so that
        reflected DDL round-trips exactly.  The schema is omitted from the
        reflected value when the collation is visible on the current
        ``search_path`` without qualification.

        .. seealso::

            :ref:`postgresql_collation`

    .. change::
        :tags: usecase, sql
        :tickets: 8311

        Added new methods :meth:`_sql.Exists.with_hint` and
        :meth:`_sql.Exists.with_statement_hint`, which apply a table hint or a
        statement hint to the SELECT statement that's enclosed by the EXISTS
        expression, in the same way as :meth:`_sql.Select.with_hint` and
        :meth:`_sql.Select.with_statement_hint`.  As ORM constructs such as
        :meth:`_orm.PropComparator.any` and :meth:`_orm.PropComparator.has`
        produce an :class:`_sql.Exists` object, hints may now be applied to the
        subqueries which these constructs generate.  Pull request courtesy
        Abhinav Gorrepati.

    .. change::
        :tags: usecase, postgresql
        :tickets: 9693

        Added a new parameter :paramref:`.String.collation_schema`, as well as
        :paramref:`_postgresql.DOMAIN.collation_schema` and
        :paramref:`.ColumnOperators.collate.collation_schema`, allowing a
        PostgreSQL schema-qualified collation name to be specified explicitly,
        rather than embedding the schema name within the ``collation`` string
        itself, which previously rendered incorrectly.  As part of this change,
        collation name rendering across DDL and the :func:`_sql.collate`
        construct now consistently uses the dialect's identifier preparer for
        quoting, rather than several separate, inconsistent hand-quoting code
        paths; as a side effect, simple lowercase collation names such as
        ``"utf8"`` are no longer unconditionally quoted in generated DDL.

        .. seealso::

            :ref:`postgresql_collation`

    .. change::
        :tags: usecase, schema

        Added :attr:`.Dialect.dbapi_version`, a standardized accessor for the
        version of the DBAPI module in use by a dialect, in contrast to
        :attr:`.Dialect.server_version_info` which refers to the database server.
        The implementation on :class:`.DefaultDialect` makes use of a new
        per-dialect method :meth:`.Dialect.retrieve_dbapi_version` in order to
        retrieve the version from the DBAPI module and return it as a
        :class:`.VersionInfo` object, which is a tuple subclass with additional
        properties; third-party dialects should also implement the
        :meth:`.Dialect.retrieve_dbapi_version` method.

    .. change::
        :tags: bug, postgresql

        Fixed issue in the asyncpg dialect where the version of the ``asyncpg``
        DBAPI would always be reported as ``(99, 99, 99)``, as the version was
        looked up on the dialect's DBAPI wrapper module rather than on the
        ``asyncpg`` module itself.

    .. change::
        :tags: bug, mysql

        Fixed issue where the version of the DBAPI reported by the mysqldb and
        pymysql dialects was incorrect.  Current mysqlclient releases publish
        ``MySQLdb.version_info`` and no version string at all, so no version was
        reported; pymysql publishes ``__version__`` and ``version_info`` as
        mysqlclient compatibility values, so the version reported for pymysql
        was that of the mysqlclient release it emulates, e.g. ``(2, 2, 8)``
        rather than ``(1, 2, 0)``.

    .. change::
        :tags: usecase, tests

        The version specifications used by testing exclusions such as
        ``testing.fails_if("+asyncmy<0.2.13")`` now support a driver name, in
        which case the comparison is against the version of the DBAPI rather
        than that of the database server.  Previously this form raised
        ``AssertionError: DBAPI version specs not supported yet``.

    .. change::
        :tags: platform, change

        Python 3.11 or above is now required; support for Python 3.10 is dropped,
        in addition to the drop of versions Python 3.9, 3.8 and 3.7 introduced
        in 2.1.0b1.   Python 3.10 reaches EOL in October of 2026, so dropping
        support now gives the SQLAlchemy 2.1 series an extra year of space to
        remain on current Python versions.

        .. seealso::

            :ref:`change_python_versions`

.. changelog::
    :version: 2.1.0b3
    :released: September 24, 2026
    :released: June 27, 2026

    .. change::
      :tags: usecase, orm
      :tickets: 10610

      The ``populate_existing`` execution option is now honored when passed in the
      :paramref:`.Session.get.execution_options` dict by the method
      :meth:`.Session.get` and analogous in other session kinds. The current
      :paramref:`.Session.get.populate_existing` parameter will takes precedence if
      specified, overriding the value of the execution options.

    .. change::
      :tags: feature, orm
      :tickets: 11450

      Added :paramref:`.selectinload.chunksize` parameter to :func:`.selectinload`
      allowing users to configure the number of primary keys sent per IN clause
      when loading relationships. Pull request courtesy bekapono.

    .. change::
      :tags: feature, sqlite
      :tickets: 13260

      Added :class:`_sqlite.JSONB` type for SQLite's binary JSON storage
      format, available as of SQLite version 3.45.0. Values are stored via
      the ``jsonb()`` SQL function and retrieved via ``json()``, while the
      Python-side behavior remains identical to :class:`_sqlite.JSON`.
      Pull request courtesy Shamil Abdulaev.

      .. seealso::

        :class:`_sqlite.JSONB`

    .. change::
      :tags: postgresql, usecase
      :tickets: 13268

      Changed the default backslash escape value in the PostgreSQL dialect to
      ``False`` to align it with the default value of
      ``standard_conforming_strings=on``. This change should not affect most users
      since the value is set at driver initialization on first connect.

    .. change::
        :tags: bug, orm
        :tickets: 13291

        Fixed issue where the declarative class registry would not consider
        class-level :class:`.MetaData` objects set on abstract mixin classes when
        resolving string-based table references in :func:`.relationship`
        configurations. The registry now uses the same metadata resolution logic
        as table creation, first checking for a class-specific ``metadata``
        attribute before falling back to :attr:`.registry.metadata`.

    .. change::
        :tags: bug, orm
        :tickets: 13293

        Fixed issue where the :meth:`_engine.Result.unique` filter was not properly
        validated against the :meth:`_engine.Result.yield_per` method when both
        were called as methods on the result object, such as
        ``result.unique().yield_per(N)`` or ``result.yield_per(N).unique()``. The
        uniquing filter was previously only checked when ``yield_per`` was set via
        :paramref:`_engine.Connection.execution_options.yield_per`. Since these two
        features are fundamentally incompatible for ORM results, an
        :class:`.InvalidRequestError` is now raised in all cases.

    .. change::
        :tags: orm, usecase
        :tickets: 13309

        Updated the attribute :attr:`_orm.ORMExecuteState.user_defined_options` to
        include options that were added to the statement before calling
        :meth:`.Select.with_only_columns` or :meth:`_orm.Query.with_entities`.

    .. change::
        :tags: bug, orm
        :tickets: 13333

        A warning is now emitted when a Declarative attribute name is named
        ``metadata`` or ``registry``.  Previously, no warning was emitted for
        ``registry``, and using the name ``metadata`` would raise an
        InvalidRequestError.   Since these names can be used for attributes
        that are mapped as backrefs or using imperative mappings, usage
        under Declarative has been relaxed for ``metadata`` but also warns
        for both names as they may have unintended interactions with the
        Declarative reserved names.

    .. change::
        :tags: usecase, orm, performance
        :tickets: 13339

        Optimized :func:`_orm.selectinload` to skip the ``.unique()`` call on inner
        result sets when no nested :func:`_orm.joinedload` on a collection is
        present.  The uniquing pass is only required when a joined eager load
        inflates rows due to a one-to-many or many-to-many JOIN; in the common case
        of a leaf selectin load, rows are already unique by construction and the
        per-row hashing overhead can be avoided. As a side effect, ``yield_per``
        set in a ``do_orm_execute`` event for a :func:`_orm.selectinload`
        relationship load no longer raises ``InvalidRequestError`` when no nested
        collection joinedload is in effect, since ``.unique()`` is no longer called
        in that path. Pull request courtesy Oliver Parker.

    .. change::
        :tags: bug, sql
        :tickets: 13343

        Fixed issue where negation of comparison expressions involving
        ``func.any()``, ``func.all()``, and ``func.some()`` SQL functions would
        incorrectly flip the comparison operator (e.g. ``=`` to ``!=``) rather
        than wrapping the expression with ``NOT``. These functions are now
        registered as collection aggregate functions that prevent operator
        flipping on negation, consistent with the behavior of the standalone
        :func:`_expression.any_` and :func:`_expression.all_` constructs.

    .. change::
        :tags: usecase, orm
        :tickets: 13346

        Session level :paramref:`_orm.Session.execution_options` now take
        effect for Core level SQL emitted by unit of work operations, in
        addition to their existing use within ORM statement executions.
        This is to provide for Core options such as
        :paramref:`_engine.Connection.execution_options.schema_translate_map`
        to be applicable to a :class:`.Session` overall.

        .. seealso::

            :ref:`change_13346`

    .. change::
        :tags: engine, reflection
        :tickets: 13350

        Removed the legacy ``include_columns`` key from the dictionary returned
        by the index reflection methods of some dialects.
        This information is now part of the ``dialect_options`` dictionary under the key
        ``{dialect_name}_include``, such as ``postgresql_include`` or ``mssql_include``.

    .. change::
        :tags: performance, orm
        :tickets: 13363

        ORM result row fetching now processes rows as plain tuples rather than
        constructing :class:`.Row` objects, as ORM loaders use position-based
        access and do not require the :class:`.Row` interface. :class:`.Row`
        construction is still used when engine-level debug logging is enabled so
        that individual rows can be logged. Benchmarks show a 3-16% improvement in
        ORM entity load times depending on query shape.  Pull request courtesy
        Oliver Parker.

    .. change::
        :tags: performance, orm
        :tickets: 13363

        Improved performance of :func:`_orm.selectinload` and
        :func:`_orm.subqueryload` result handling:

        * in selectinloader, the primary key columns used to correlate related
          rows are now selected directly rather than being wrapped in a
          :class:`.Bundle`, and are read from positional slices of each result
          row.  This removes the per-row :class:`.Row` construction that the
          :class:`.Bundle` introduced, including for the common single-column
          primary key case.

        * removed use of ``groupby()`` + ``lambda`` against :class:`.Row` objects
          in subqueryloader; rows are converted to plain tuples and the result
          lists are built via ``append()``.

        * many-to-one selectinload reads foreign key values directly from the
          parent instance dictionary when present, falling back to attribute-level
          access only for expired or deferred attributes.

        Pull request courtesy Oliver Parker.

    .. change::
        :tags: bug, engine
        :tickets: 13381

        Expanded try/except error handling to encompass the
        :meth:`_events.ConnectionEvents.before_cursor_execute` and
        :meth:`_events.ConnectionEvents.after_cursor_execute` event hooks, so that
        exceptions raised within these hooks, including ``BaseException``
        subclasses such as ``asyncio.CancelledError``, are properly handled via the
        error handling path used for DBAPI errors. This ensures proper connection
        invalidation and pool notification when exit-type exceptions are raised in
        event hooks. As part of this change, DBAPI errors raised from within these
        event hooks will now be wrapped as SQLAlchemy exceptions.

        .. seealso::

            :ref:`change_13381`

    .. change::
        :tags: bug, mysql
        :tickets: 13393

        Improved the regular expression used to parse index ``COMMENT`` clauses
        in MySQL ``SHOW CREATE TABLE`` reflection to use an unambiguous
        single-quoted-string pattern; the previous pattern was theoretically
        subject to backtracking on malformed input, though such input is not
        producible by MySQL itself.  Fix courtesy of Javid Khan.

    .. change::
      :tags: orm, performance
      :tickets: 5987

      The :func:`.selectinload` loader strategy now selects the ``omit_join``
      optimization for many-to-many non-self-referential relationships, reducing
      the number of joins in the secondary SELECT by selecting from the secondary
      table directly rather than joining back to the parent entity. ``omit_join``
      is enabled automatically when the join condition determines that the
      secondary table's foreign keys fully cover the parent's primary key. As
      always, ``omit_join`` can be disabled by setting
      :paramref:`.relationship.omit_join` to ``False``. Pull request courtesy
      bekapono.

    .. change::
        :tags: bug, orm
        :tickets: 8068

        Fixed issue where the declarative class resolver would not consider
        the :paramref:`.MetaData.schema` default schema when resolving a
        string table name for the :paramref:`.relationship.secondary` parameter
        as well as within string-based
        :paramref:`.relationship.primaryjoin` and
        :paramref:`.relationship.secondaryjoin` expressions. The resolution now
        matches the behavior of :class:`.ForeignKey`, where an unqualified
        table name is implicitly resolved under the default schema. A
        deprecation warning is emitted when an unqualified name resolves to a
        :data:`.BLANK_SCHEMA` table in a :class:`.MetaData` that has a default
        schema set, as this implicit resolution will change in a future version.

    .. change::
        :tags: usecase, sql
        :tickets: 8130

        Added :meth:`_sql.Delete.using`, allowing explicit FROM expressions such as
        joins to be rendered in backend-specific multiple-table DELETE forms
        including MySQL/MariaDB ``DELETE .. USING``.  Pull request courtesy
        cjc0013.

        .. seealso::

            :ref:`change_8130`

    .. change::
        :tags: performance, mssql, reflection
        :tickets: 8430

        Implemented native multi-table reflection methods for the SQL Server
        dialect, providing :meth:`.MSDialect.get_multi_columns`,
        :meth:`.MSDialect.get_multi_pk_constraint`,
        :meth:`.MSDialect.get_multi_foreign_keys`,
        :meth:`.MSDialect.get_multi_indexes` and
        :meth:`.MSDialect.get_multi_table_comment`.  Previously the SQL Server
        dialect relied on the default dialect default implementation
        which calls the per-table methods in a loop; the new implementations
        issue a single bulk query per object type against the ``sys.*``
        catalog views, avoiding the per-table round trips.  The single-table
        reflection methods are now thin wrappers over the multi-table ones,
        matching the pattern used by the PostgreSQL and Oracle dialects.
        Pull request courtesy Gaurav Sharma.

.. changelog::
    :version: 2.1.0b2
    :released: September 24, 2026
    :released: April 16, 2026

    .. change::
        :tags: feature, oracle
        :tickets: 10375

        Added support for the :class:`_sqltypes.JSON` datatype when using the
        Oracle database with the oracledb dialect.  JSON values are serialized and
        deserialized using configurable strategies that accommodate Oracle's native
        JSON type available as of Oracle 21c.  Pull request courtesy Abdallah
        Alhadad.

        .. seealso::

            :class:`_oracle.JSON` - Oracle-specific JSON class that includes
            implementation and platform notes.

            :ref:`oracledb_json`

    .. change::
        :tags: bug, schema
        :tickets: 10604

        Amended the ``repr()`` output for :class:`.Enum` so that the
        :class:`.MetaData` is not shown in the output, as this interferes with
        Alembic-autogenerated forms of this type which should be inheriting the
        :class:`.MetaData` of the parent table in the migration script.


    .. change::
        :tags: bug, sql
        :tickets: 11526

        A warning is emitted when using the standalone :func:`_sql.distinct`
        function in a :func:`_sql.select` columns list outside of an aggregate
        function; this function is not intended as a replacement for the use of
        :meth:`.Select.distinct`. Pull request courtesy bekapono.

    .. change::
        :tags: usecase, sql
        :tickets: 11671

        Added new parameter :paramref:`_sql.over.exclude` to :func:`_sql.over` and
        related methods, enabling SQL standard frame exclusion clauses ``EXCLUDE
        CURRENT ROW``, ``EXCLUDE GROUP``, ``EXCLUDE TIES``, ``EXCLUDE NO OTHERS``
        in window functions. Pull request courtesy of Varun Chawla.

    .. change::
        :tags: feature, mssql
        :tickets: 12869

        Added support for the ``mssql-python`` driver, Microsoft's official Python
        driver for SQL Server.

        .. seealso::

            :ref:`mssql_python` - Documentation for the mssql-python dialect


    .. change::
        :tags: schema, usecase
        :tickets: 13085

        Most :class:`_sql.FromClause` subclasses are now generic on
        :class:`_schema.TypedColumns` subclasses, that can be used to type their
        :attr:`_sql.FromClause.c` collection.
        This applied to :class:`_schema.Table`, :class:`_sql.Join`,
        :class:`_sql.Subquery`, :class:`_sql.CTE` and more.

        .. seealso::

            :ref:`change_13085`

    .. change::
        :tags: bug, typing
        :tickets: 13091

        Fixed issue in new :pep:`646` support for result sets where an issue in the
        mypy type checker prevented "scalar" methods including
        :meth:`.Connection.scalar`, :meth:`.Result.scalar`,
        :meth:`_orm.Session.scalar`, as well as async versions of these methods
        from applying the correct type to the scalar result value, when the columns
        in the originating :func:`_sql.select` were typed as ``Any``.  Pull request
        courtesy Yurii Karabas.


    .. change::
        :tags: bug, typing
        :tickets: 13131

        Improved typing of :class:`_sqltypes.JSON` as well as dialect specific
        variants like :class:`_postgresql.JSON` to include generic capabilities, so
        that the types may be parameterized to indicate any specific type of
        contents expected, e.g. ``JSONB[list[str]]()``.


    .. change::
        :tags: bug, sql
        :tickets: 13140

        Improved the ability for :class:`.TypeDecorator` to produce a correct
        ``repr()`` for "schema" types such as :class:`.Enum` and :class:`.Boolean`.
        This is mostly to support the Alembic autogenerate use case so that custom
        types render with relevant arguments present.  Improved the architecture
        used by :class:`.TypeEngine` to produce ``repr()`` strings to be more
        modular for compound types like :class:`.TypeDecorator`.

    .. change::
        :tags: usecase, orm
        :tickets: 13198

        The ``metadata``, ``type_annotation_map``, or ``registry`` can now be
        set up in a declarative base also via a mixin class, not only by
        directly setting them on the subclass like before.
        The declarative class setup now uses ``getattr()`` to look for these
        attributes, instead of relying only on the class ``__dict__``.

    .. change::
        :tags: usecase, sql

        The :class:`.ColumnCollection` class hierarchy has been refactored to allow
        column names such as ``add``, ``remove``, ``update``, ``extend``, and
        ``clear`` to be used without conflicts. :class:`.ColumnCollection` is now
        an abstract base class, with mutation operations moved to
        :class:`.WriteableColumnCollection` and :class:`.DedupeColumnCollection`
        subclasses. The :class:`.ReadOnlyColumnCollection` exposed as attributes
        such as :attr:`.Table.c` no longer includes mutation methods that raised
        :class:`.NotImplementedError`, allowing these common column names to be
        accessed naturally, e.g. ``table.c.add``, ``table.c.remove``,
        ``table.c.update``, etc.

.. changelog::
    :version: 2.1.0b1
    :released: September 24, 2026
    :released: January 21, 2026

    .. change::
        :tags: feature, orm
        :tickets: 10050

        The :paramref:`_orm.relationship.back_populates` argument to
        :func:`_orm.relationship` may now be passed as a Python callable, which
        resolves to either the direct linked ORM attribute, or a string value as
        before.  ORM attributes are also accepted directly by
        :paramref:`_orm.relationship.back_populates`.   This change allows type
        checkers and IDEs to confirm the argument for
        :paramref:`_orm.relationship.back_populates` is valid. Thanks to Priyanshu
        Parikh for the help on suggesting and helping to implement this feature.

        .. seealso::

            :ref:`change_10050`


    .. change::
        :tags: change, platform
        :tickets: 10197

        The ``greenlet`` dependency used for asyncio support no longer installs
        by default.  This dependency does not publish wheel files for every architecture
        and is not needed for applications that aren't using asyncio features.
        Use the ``sqlalchemy[asyncio]`` install target to include this dependency.

        .. seealso::

            :ref:`change_10197`



    .. change::
        :tags: change, sql
        :tickets: 10236

        The ``.c`` and ``.columns`` attributes on the :class:`.Select` and
        :class:`.TextualSelect` constructs, which are not instances of
        :class:`.FromClause`, have been removed completely, in addition to the
        ``.select()`` method as well as other codepaths which would implicitly
        generate a subquery from a :class:`.Select` without the need to explicitly
        call the :meth:`.Select.subquery` method.

        In the case of ``.c`` and ``.columns``, these attributes were never useful
        in practice and have caused a great deal of confusion, hence were
        deprecated back in version 1.4, and have emitted warnings since that
        version.   Accessing the columns that are specific to a :class:`.Select`
        construct is done via the :attr:`.Select.selected_columns` attribute, which
        was added in version 1.4 to suit the use case that users often expected
        ``.c`` to accomplish.  In the larger sense, implicit production of
        subqueries works against SQLAlchemy's modern practice of making SQL
        structure as explicit as possible.

        Note that this is **not related** to the usual :attr:`.FromClause.c` and
        :attr:`.FromClause.columns` attributes, common to objects such as
        :class:`.Table` and :class:`.Subquery`,  which are unaffected by this
        change.

        .. seealso::

            :ref:`change_4617` - original notes from SQLAlchemy 1.4


    .. change::
        :tags: schema
        :tickets: 10247

        Deprecate Oracle only parameters :paramref:`_schema.Sequence.order`,
        :paramref:`_schema.Identity.order` and :paramref:`_schema.Identity.on_null`.
        They should be configured using the dialect kwargs ``oracle_order`` and
        ``oracle_on_null``.

    .. change::
        :tags: change, asyncio
        :tickets: 10296

        Added an initialize step to the import of
        ``sqlalchemy.ext.asyncio`` so that ``greenlet`` will
        be imported only when the asyncio extension is first imported.
        Alternatively, the ``greenlet`` library is still imported lazily on
        first use to support use case that don't make direct use of the
        SQLAlchemy asyncio extension.

    .. change::
        :tags: bug, sql
        :tickets: 10300

        The :class:`.Double` type is now used when a Python float value is detected
        as a literal value to be sent as a bound parameter, rather than the
        :class:`.Float` type.  :class:`.Double` has the same implementation as
        :class:`.Float`, but when rendered in a CAST, produces ``DOUBLE`` or
        ``DOUBLE PRECISION`` rather than ``FLOAT``.   The former better matches
        Python's ``float`` datatype which uses 8-byte double-precision storage.
        Third party dialects which don't support the :class:`.Double` type directly
        may need adjustment so that they render an appropriate keyword (e.g.
        ``FLOAT``) when the :class:`.Double` datatype is encountered.

        .. seealso::

            :ref:`change_10300`

    .. change::
        :tags: usecase, mariadb
        :tickets: 10339

        Modified the MariaDB dialect so that when using the :class:`_sqltypes.Uuid`
        datatype with  MariaDB >= 10.7, leaving the
        :paramref:`_sqltypes.Uuid.native_uuid` parameter at its default of True,
        the native ``UUID`` datatype will be rendered in DDL and used for database
        communication, rather than ``CHAR(32)`` (the non-native UUID type) as was
        the case previously.   This is a behavioral change since 2.0, where the
        generic :class:`_sqltypes.Uuid` datatype delivered ``CHAR(32)`` for all
        MySQL and MariaDB variants.   Support for all major DBAPIs is implemented
        including support for less common "insertmanyvalues" scenarios where UUID
        values are generated in different ways for primary keys.   Thanks much to
        Volodymyr Kochetkov for delivering the PR.


    .. change::
        :tags: change, asyncio
        :tickets: 10415

        Adapted all asyncio dialects, including aiosqlite, aiomysql, asyncmy,
        psycopg, asyncpg to use the generic asyncio connection adapter first added
        in :ticket:`6521` for the aioodbc DBAPI, allowing these dialects to take
        advantage of a common framework.

    .. change::
        :tags: change, orm
        :tickets: 10497

        A sweep through class and function names in the ORM renames many classes
        and functions that have no intent of public visibility to be underscored.
        This is to reduce ambiguity as to which APIs are intended to be targeted by
        third party applications and extensions.  Third parties are encouraged to
        propose new public APIs in Discussions to the extent they are needed to
        replace those that have been clarified as private.

    .. change::
        :tags: change, orm
        :tickets: 10500

        The ``first_init`` ORM event has been removed.  This event was
        non-functional throughout the 1.4 and 2.0 series and could not be invoked
        without raising an internal error, so it is not expected that there is any
        real-world use of this event hook.

    .. change::
        :tags: feature, postgresql
        :tickets: 10556

        Adds a new ``str`` subclass :class:`_postgresql.BitString` representing
        PostgreSQL bitstrings in python, that includes
        functionality for converting to and from ``int`` and ``bytes``, in
        addition to implementing utility methods and operators for dealing with bits.

        This new class is returned automatically by the :class:`postgresql.BIT` type.

        .. seealso::

            :ref:`change_10556`

    .. change::
        :tags: bug, orm
        :tickets: 10564

        The :paramref:`_orm.relationship.secondary` parameter no longer uses Python
        ``eval()`` to evaluate the given string.   This parameter when passed a
        string should resolve to a table name that's present in the local
        :class:`.MetaData` collection only, and never needs to be any kind of
        Python expression otherwise.  To use a real deferred callable based on a
        name that may not be locally present yet, use a lambda instead.

    .. change::
        :tags: usecase, postgresql
        :tickets: 10604

        Added new parameter :paramref:`.Enum.create_type` to the Core
        :class:`.Enum` class. This parameter is automatically passed to the
        corresponding :class:`_postgresql.ENUM` native type during DDL operations,
        allowing control over whether the PostgreSQL ENUM type is implicitly
        created or dropped within DDL operations that are otherwise targeting
        tables only. This provides control over the
        :paramref:`_postgresql.ENUM.create_type` behavior without requiring
        explicit creation of a :class:`_postgresql.ENUM` object.

    .. change::
        :tags: typing, feature
        :tickets: 10635

        The :class:`.Row` object now no longer makes use of an intermediary
        ``Tuple`` in order to represent its individual element types; instead,
        the individual element types are present directly, via new :pep:`646`
        integration, now available in more recent versions of Mypy.  Mypy
        1.7 or greater is now required for statements, results and rows
        to be correctly typed.   Pull request courtesy Yurii Karabas.

        .. seealso::

            :ref:`change_10635`

    .. change::
        :tags: typing
        :tickets: 10646

        The default implementation of :attr:`_types.TypeEngine.python_type` now
        returns ``object`` instead of ``NotImplementedError``, since that's the
        base for all types in Python3.
        The ``python_type`` of :class:`_types.JSON` no longer returns ``dict``,
        but instead fallbacks to the generic implementation.

    .. change::
        :tags: change, orm
        :tickets: 10721

        Removed legacy signatures dating back to 0.9 release from the
        :meth:`_orm.SessionEvents.after_bulk_update` and
        :meth:`_orm.SessionEvents.after_bulk_delete`.

    .. change::
        :tags: bug, sql
        :tickets: 10788

        Fixed issue in name normalization (e.g. "uppercase" backends like Oracle)
        where using a :class:`.TextualSelect` would not properly maintain as
        uppercase column names that were quoted as uppercase, even though
        the :class:`.TextualSelect` includes a :class:`.Column` that explicitly
        holds this uppercase name.

    .. change::
        :tags: usecase, engine
        :tickets: 10789

        Added new execution option
        :paramref:`_engine.Connection.execution_options.driver_column_names`. This
        option disables the "name normalize" step that takes place against the
        DBAPI ``cursor.description`` for uppercase-default backends like Oracle,
        and will cause the keys of a result set (e.g. named tuple names, dictionary
        keys in :attr:`.Row._mapping`, etc.) to be exactly what was delivered in
        cursor.description.   This is mostly useful for plain textual statements
        using :func:`_sql.text` or :meth:`_engine.Connection.exec_driver_sql`.

    .. change::
        :tags: bug, engine
        :tickets: 10802

        Fixed issue in "insertmanyvalues" feature where an INSERT..RETURNING
        that also made use of a sentinel column to track results would fail to
        filter out the additional column when :meth:`.Result.unique` were used
        to uniquify the result set.

    .. change::
        :tags: usecase, orm
        :tickets: 10816

        The :paramref:`_orm.Session.flush.objects` parameter is now
        deprecated.

    .. change::
        :tags: change, postgresql
        :tickets: 10821

        The :meth:`_types.ARRAY.Comparator.any` and
        :meth:`_types.ARRAY.Comparator.all` methods for the :class:`_types.ARRAY`
        type are now deprecated for removal; these two methods along with
        :func:`_postgresql.Any` and :func:`_postgresql.All` have been legacy for
        some time as they are superseded by the :func:`_sql.any_` and
        :func:`_sql.all_` functions, which feature more intuitive use.


    .. change::
        :tags: postgresql, feature
        :tickets: 10909

        Support for storage parameters in ``CREATE TABLE`` using the ``WITH``
        clause has been added. The ``postgresql_with`` dialect option of
        :class:`_schema.Table` accepts a mapping of key/value options.

        .. seealso::

            :ref:`postgresql_table_options_with` - in the PostgreSQL dialect
            documentation

    .. change::
        :tags: postgresql, usecase
        :tickets: 10909

        The PostgreSQL dialect now support reflection of table options, including
        the storage parameters, table access method and table spaces. These options
        are automatically reflected when autoloading a table, and are also
        available via the :meth:`_engine.Inspector.get_table_options` and
        :meth:`_engine.Inspector.get_multi_table_optionsmethod` methods.

    .. change::
        :tags: orm
        :tickets: 11045

        The :func:`_orm.noload` relationship loader option and related
        ``lazy='noload'`` setting is deprecated and will be removed in a future
        release.   This option was originally intended for custom loader patterns
        that are no longer applicable in modern SQLAlchemy.

    .. change::
        :tags: bug, sqlite
        :tickets: 11074

        Improved the behavior of JSON accessors :meth:`.JSON.Comparator.as_string`,
        :meth:`.JSON.Comparator.as_boolean`, :meth:`.JSON.Comparator.as_float`,
        :meth:`.JSON.Comparator.as_integer` to use CAST in a similar way that
        the PostgreSQL, MySQL and SQL Server dialects do to help enforce the
        expected Python type is returned.



    .. change::
        :tags: bug, mssql
        :tickets: 11074

        The :meth:`.JSON.Comparator.as_boolean` method when used on a JSON value on
        SQL Server will now force a cast to occur for values that are not simple
        `true`/`false` JSON literals, forcing SQL Server to attempt to interpret
        the given value as a 1/0 BIT, or raise an error if not possible. Previously
        the expression would return NULL.



    .. change::
        :tags: orm
        :tickets: 11163

        Ignore :paramref:`_orm.Session.join_transaction_mode` in all cases when
        the bind provided to the :class:`_orm.Session` is an
        :class:`_engine.Engine`.
        Previously if an event that executed before the session logic,
        like :meth:`_engine.ConnectionEvents.engine_connect`,
        left the connection with an active transaction, the
        :paramref:`_orm.Session.join_transaction_mode` behavior took
        place, leading to a surprising behavior.

    .. change::
        :tags: bug, orm
        :tickets: 11226

        Fixed issue where joined eager loading would fail to use the "nested" form
        of the query when GROUP BY or DISTINCT were present if the eager joins
        being added were many-to-ones, leading to additional columns in the columns
        clause which would then cause errors.  The check for "nested" is tuned to
        be enabled for these queries even for many-to-one joined eager loaders, and
        the "only do nested if it's one to many" aspect is now localized to when
        the query only has LIMIT or OFFSET added.

    .. change::
        :tags: bug, engine
        :tickets: 11234

        Adjusted URL parsing and stringification to apply url quoting to the
        "database" portion of the URL.  This allows a URL where the "database"
        portion includes special characters such as question marks to be
        accommodated.

        .. seealso::

            :ref:`change_11234`

    .. change::
        :tags: bug, mssql
        :tickets: 11250

        Fix mssql+pyodbc issue where valid plus signs in an already-unquoted
        ``odbc_connect=`` (raw DBAPI) connection string are replaced with spaces.

        The pyodbc connector would unconditionally pass the odbc_connect value
        to unquote_plus(), even if it was not required. So, if the (unquoted)
        odbc_connect value contained ``PWD=pass+word`` that would get changed to
        ``PWD=pass word``, and the login would fail. One workaround was to quote
        just the plus sign — ``PWD=pass%2Bword`` — which would then get unquoted
        to ``PWD=pass+word``.

    .. change::
        :tags: bug, orm
        :tickets: 11349

        Revised the set "binary" operators for the association proxy ``set()``
        interface to correctly raise ``TypeError`` for invalid use of the ``|``,
        ``&``, ``^``, and ``-`` operators, as well as the in-place mutation
        versions of these methods, to match the behavior of standard Python
        ``set()`` as well as SQLAlchemy ORM's "instrumented" set implementation.



    .. change::
        :tags: bug, sql
        :tickets: 11515

        Enhanced the caching structure of the :paramref:`_expression.over.rows`
        and :paramref:`_expression.over.range` so that different numerical
        values for the rows /
        range fields are cached on the same cache key, to the extent that the
        underlying SQL does not actually change (i.e. "unbounded", "current row",
        negative/positive status will still change the cache key).  This prevents
        the use of many different numerical range/rows value for a query that is
        otherwise identical from filling up the SQL cache.

        Note that the semi-private compiler method ``_format_frame_clause()``
        is removed by this fix, replaced with a new method
        ``visit_frame_clause()``.  Third party dialects which may have referred
        to this method will need to change the name and revise the approach to
        rendering the correct SQL for that dialect.


    .. change::
        :tags: feature, oracle
        :tickets: 11633

        Added support for native BOOLEAN support in Oracle Database 23c and above.
        The Oracle dialect now renders ``BOOLEAN`` automatically when
        :class:`.Boolean` is used in DDL, and also now supports direct use of the
        :class:`.BOOLEAN` datatype, when 23c and above is in use.  For Oracle
        versions prior to 23c, boolean values continue to be emulated using
        SMALLINT as before.   Special case handling is also present to ensure a
        SMALLINT that's interpreted with the :class:`.Boolean` datatype on Oracle
        Database 23c and above continues to return bool values. Pull request
        courtesy Yeongbae Jeon.

        .. seealso::

            :ref:`oracle_boolean_support`

    .. change::
        :tags: orm, usecase
        :tickets: 11776

        Added the utility method :meth:`_orm.Session.merge_all` and
        :meth:`_orm.Session.delete_all` that operate on a collection
        of instances.

    .. change::
        :tags: bug, schema
        :tickets: 11811

        The :class:`.Float` and :class:`.Numeric` types are no longer automatically
        considered as auto-incrementing columns when the
        :paramref:`_schema.Column.autoincrement` parameter is left at its default
        of ``"auto"`` on a :class:`_schema.Column` that is part of the primary key.
        When the parameter is set to ``True``, a :class:`.Numeric` type will be
        accepted as an auto-incrementing datatype for primary key columns, but only
        if its scale is explicitly given as zero; otherwise, an error is raised.
        This is a change from 2.0 where all numeric types including floats were
        automatically considered as "autoincrement" for primary key columns.

    .. change::
        :tags: bug, asyncio
        :tickets: 11956

        Refactored all asyncio dialects so that exceptions which occur on failed
        connection attempts are appropriately wrapped with SQLAlchemy exception
        objects, allowing for consistent error handling.

    .. change::
        :tags: bug, orm
        :tickets: 12168

        A significant behavioral change has been made to the behavior of the
        :paramref:`_orm.mapped_column.default` and
        :paramref:`_orm.relationship.default` parameters, as well as the
        :paramref:`_orm.relationship.default_factory` parameter with
        collection-based relationships, when used with SQLAlchemy's
        :ref:`orm_declarative_native_dataclasses` feature introduced in 2.0, where
        the given value (assumed to be an immutable scalar value for
        :paramref:`_orm.mapped_column.default` and a simple collection class for
        :paramref:`_orm.relationship.default_factory`) is no longer passed to the
        ``@dataclass`` API as a real default, instead a token that leaves the value
        un-set in the object's ``__dict__`` is used, in conjunction with a
        descriptor-level default.  This prevents an un-set default value from
        overriding a default that was actually set elsewhere, such as in
        relationship / foreign key assignment patterns as well as in
        :meth:`_orm.Session.merge` scenarios.   See the full writeup in the
        :ref:`migration_21_toplevel` document which includes guidance on how to
        re-enable the 2.0 version of the behavior if needed.

        .. seealso::

            :ref:`change_12168`

    .. change::
        :tags: feature, sql
        :tickets: 12195

        Added the ability to create custom SQL constructs that can define new
        clauses within SELECT, INSERT, UPDATE, and DELETE statements without
        needing to modify the construction or compilation code of of
        :class:`.Select`, :class:`_sql.Insert`, :class:`.Update`, or :class:`.Delete`
        directly.  Support for testing these constructs, including caching support,
        is present along with an example test suite.  The use case for these
        constructs is expected to be third party dialects for analytical SQL
        (so-called NewSQL) or other novel styles of database that introduce new
        clauses to these statements.   A new example suite is included which
        illustrates the ``QUALIFY`` SQL construct used by several NewSQL databases
        which includes a cacheable implementation as well as a test suite.

        .. seealso::

            :ref:`examples_syntax_extensions`

            :ref:`change_new_syntax_ext`


    .. change::
        :tags: sql
        :tickets: 12218

        Removed the automatic coercion of executable objects, such as
        :class:`_orm.Query`, when passed into :meth:`_orm.Session.execute`.
        This usage raised a deprecation warning since the 1.4 series.

    .. change::
        :tags: reflection, mysql, mariadb
        :tickets: 12240

        Updated the reflection logic for indexes in the MariaDB and MySQL
        dialect to avoid setting the undocumented ``type`` key in the
        :class:`_engine.ReflectedIndex` dicts returned by
        :class:`_engine.Inspector.get_indexes` method.

    .. change::
        :tags: typing, orm
        :tickets: 12293

        Removed the deprecated mypy plugin.
        The plugin was non-functional with newer version of mypy and it's no
        longer needed with modern SQLAlchemy declarative style.

    .. change::
        :tags: feature, postgresql
        :tickets: 12342

        Added syntax extension :func:`_postgresql.distinct_on` to build ``DISTINCT
        ON`` clauses. The old api, that passed columns to
        :meth:`_sql.Select.distinct`, is now deprecated.

    .. change::
        :tags: typing, orm
        :tickets: 12346

        Deprecated the ``declarative_mixin`` decorator since it was used only
        by the now removed mypy plugin.

    .. change::
        :tags: bug, orm
        :tickets: 12395

        The behavior of :func:`_orm.with_polymorphic` when used with a single
        inheritance mapping has been changed such that its behavior should match as
        closely as possible to that of an equivalent joined inheritance mapping.
        Specifically this means that the base class specified in the
        :func:`_orm.with_polymorphic` construct will be the basemost class that is
        loaded, as well as all descendant classes of that basemost class.
        The change includes that the descendant classes named will no longer be
        exclusively indicated in "WHERE polymorphic_col IN" criteria; instead, the
        whole hierarchy starting with the given basemost class will be loaded.  If
        the query indicates that rows should only be instances of a specific
        subclass within the polymorphic hierarchy, an error is raised if an
        incompatible superclass is loaded in the result since it cannot be made to
        match the requested class; this behavior is the same as what joined
        inheritance has done for many years. The change also allows a single result
        set to include column-level results from multiple sibling classes at once
        which was not previously possible with single table inheritance.

    .. change::
        :tags: orm, changed
        :tickets: 12437

        The "non primary" mapper feature, long deprecated in SQLAlchemy since
        version 1.3, has been removed.   The sole use case for "non primary"
        mappers was that of using :func:`_orm.relationship` to link to a mapped
        class against an alternative selectable; this use case is now suited by the
        :ref:`relationship_aliased_class` feature.



    .. change::
        :tags: misc, changed
        :tickets: 12441

        Removed multiple api that were deprecated in the 1.3 series and earlier.
        The list of removed features includes:

        * The ``force`` parameter of ``IdentifierPreparer.quote`` and
          ``IdentifierPreparer.quote_schema``;
        * The ``threaded`` parameter of the cx-Oracle dialect;
        * The ``_json_serializer`` and ``_json_deserializer`` parameters of the
          SQLite dialect;
        * The ``collection.converter`` decorator;
        * The ``Mapper.mapped_table`` property;
        * The ``Session.close_all`` method;
        * Support for multiple arguments in :func:`_orm.defer` and
          :func:`_orm.undefer`.

    .. change::
        :tags: core, feature, sql
        :tickets: 12479

          The Core operator system now includes the ``matmul`` operator, i.e. the
          ``@`` operator in Python as an optional operator.
          In addition to the ``__matmul__`` and ``__rmatmul__`` operator support
          this change also adds the missing ``__rrshift__`` and ``__rlshift__``.
          Pull request courtesy Aramís Segovia.

    .. change::
        :tags: feature, sql
        :tickets: 12496

        Added new Core feature :func:`_sql.from_dml_column` that may be used in
        expressions inside of :meth:`.UpdateBase.values` for INSERT or UPDATE; this
        construct will copy whatever SQL expression is used for the given target
        column in the statement to be used with additional columns. The construct
        is mostly intended to be a helper with ORM :class:`.hybrid_property` within
        DML hooks.

    .. change::
        :tags: feature, orm
        :tickets: 12496

        Added new hybrid method :meth:`.hybrid_property.bulk_dml` which
        works in a similar way as :meth:`.hybrid_property.update_expression` for
        bulk ORM operations.  A user-defined class method can now populate a bulk
        insert mapping dictionary using the desired hybrid mechanics.   New
        documentation is added showing how both of these methods can be used
        including in combination with the new :func:`_sql.from_dml_column`
        construct.

        .. seealso::

            :ref:`change_12496`

    .. change::
        :tags: feature, sql
        :tickets: 12548

        Added support for Python 3.14+ template strings (t-strings) via the new
        :func:`_sql.tstring` construct. This feature makes use of Python 3.14
        template strings as defined in :pep:`750`, allowing for ergonomic SQL
        statement construction by automatically interpolating Python values and
        SQLAlchemy expressions within template strings.

        .. seealso::

            :ref:`change_12548` - in :ref:`migration_21_toplevel`

    .. change::
        :tags: feature, orm
        :tickets: 12570

        Added new parameter :paramref:`_orm.composite.return_none_on` to
        :func:`_orm.composite`, which allows control over if and when this
        composite attribute should resolve to ``None`` when queried or retrieved
        from the object directly.  By default, a composite object is always present
        on the attribute, including for a pending object which is a behavioral
        change since 2.0.   When :paramref:`_orm.composite.return_none_on` is
        specified, a callable is passed that returns True or False to indicate if
        the given arguments indicate the composite should be returned as None. This
        parameter may also be set automatically when ORM Annotated Declarative is
        used; if the annotation is given as ``Mapped[SomeClass|None]``, a
        :paramref:`_orm.composite.return_none_on` rule is applied that will return
        ``None`` if all contained columns are themselves ``None``.

        .. seealso::

            :ref:`change_12570`

    .. change::
        :tags: bug, sql
        :tickets: 12596

        Updated the :func:`_sql.over` clause to allow non integer values in
        :paramref:`_sql.over.range_` clause. Previously, only integer values
        were allowed and any other values would lead to a failure.
        To specify a non-integer value, use the new :class:`_sql.FrameClause`
        construct along with the new :class:`_sql.FrameClauseType` enum to specify
        the frame boundaries. For example::

            from sqlalchemy import FrameClause, FrameClauseType

            select(
                func.sum(table.c.value).over(
                    range_=FrameClause(
                        3.14,
                        2.71,
                        FrameClauseType.PRECEDING,
                        FrameClauseType.FOLLOWING,
                    )
                )
            )

        .. seealso::

            :ref:`change_12596` - in the :ref:`migration guide
            <migration_21_toplevel>`

    .. change::
        :tags: usecase, orm
        :tickets: 12631

        Added support for using :func:`_orm.with_expression` to populate a
        :func:`_orm.query_expression` attribute that is also configured as the
        ``polymorphic_on`` discriminator column. The ORM now detects when a query
        expression column is serving as the polymorphic discriminator and updates
        it to use the column provided via :func:`_orm.with_expression`, enabling
        polymorphic loading to work correctly in this scenario. This allows for
        patterns such as where the discriminator value is computed from a related
        table.

    .. change::
        :tags: feature, orm
        :tickets: 12659

        Added support for per-session execution options that are merged into all
        queries executed within that session. The :class:`_orm.Session`,
        :class:`_orm.sessionmaker`, :class:`_orm.scoped_session`,
        :class:`_asyncio.AsyncSession`, and
        :class:`_asyncio.async_sessionmaker` constructors now accept an
        :paramref:`_orm.Session.execution_options` parameter that will be applied
        to all explicit query executions (e.g. using :meth:`_orm.Session.execute`,
        :meth:`_orm.Session.get`, :meth:`_orm.Session.scalars`) for that session
        instance.

        .. seealso::

            :ref:`change_12659`

    .. change::
        :tags: change, postgresql
        :tickets: 10594, 12690

        Named types such as :class:`_postgresql.ENUM` and
        :class:`_postgresql.DOMAIN` (as well as the dialect-agnostic
        :class:`_types.Enum` version) are now more strongly associated with the
        :class:`_schema.MetaData` at the top of the table hierarchy and are
        de-associated with any particular :class:`_schema.Table` they may be a part
        of. This better represents how PostgreSQL named types exist independently
        of any particular table, and that they may be used across many tables
        simultaneously.  The change impacts the behavior of the "default schema"
        for a named type, as well as the CREATE/DROP behavior in relationship to
        the :class:`.MetaData` and :class:`.Table` construct.  The change also
        includes a new :class:`.CheckFirst` enumeration which allows fine grained
        control over "check" queries during DDL operations, as well as that the
        :paramref:`_types.SchemaType.inherit_schema` parameter is deprecated and
        will emit a deprecation warning when used.  See the migration notes for
        full details.

        .. seealso::

            :ref:`change_10594_postgresql` - Complete details on PostgreSQL named type changes

    .. change::
        :tags: bug, sql
        :tickets: 12736

        Added a new concept of "operator classes" to the SQL operators supported by
        SQLAlchemy, represented within the enum :class:`.OperatorClass`.  The
        purpose of this structure is to provide an extra layer of validation when a
        particular kind of SQL operation is used with a particular datatype, to
        catch early the use of an operator that does not have any relevance to the
        datatype in use; a simple example is an integer or numeric column used with
        a "string match" operator.

        .. seealso::

            :ref:`change_12736`



    .. change::
        :tags: bug, postgresql
        :tickets: 12761

        A :class:`.CompileError` is raised if attempting to create a PostgreSQL
        :class:`_postgresql.ENUM` or :class:`_postgresql.DOMAIN` datatype using a
        name that matches a known pg_catalog datatype name, and a default schema is
        not specified.   These types must be explicit within a schema in order to
        be differentiated from the built-in pg_catalog type.  The "public" or
        otherwise default schema is not chosen by default here since the type can
        only be reflected back using the explicit schema name as well (it is
        otherwise not visible due to the pg_catalog name).  Pull request courtesy
        Kapil Dagur.



    .. change::
        :tags: bug, orm
        :tickets: 12769

        Improved the behavior of standalone "operators" like :func:`_sql.desc`,
        :func:`_sql.asc`, :func:`_sql.all_`, etc. so that they consult the given
        expression object for an overriding method for that operator, even if the
        object is not itself a ``ClauseElement``, such as if it's an ORM attribute.
        This allows custom comparators for things like :func:`_orm.composite` to
        provide custom implementations of methods like ``desc()``, ``asc()``, etc.


    .. change::
        :tags: usecase, orm
        :tickets: 12769

        Added default implementations of :meth:`.ColumnOperators.desc`,
        :meth:`.ColumnOperators.asc`, :meth:`.ColumnOperators.nulls_first`,
        :meth:`.ColumnOperators.nulls_last` to :func:`_orm.composite` attributes,
        by default applying the modifier to all contained columns.  Can be
        overridden using a custom comparator.

    .. change::
        :tags: usecase, orm
        :tickets: 12838

        The :func:`_orm.aliased` object now emits warnings when an attribute is
        accessed on an aliased class that cannot be located in the target
        selectable, for those cases where the :func:`_orm.aliased` is against a
        different FROM clause than the regular mapped table (such as a subquery).
        This helps users identify cases where column names don't match between the
        aliased class and the underlying selectable. When
        :paramref:`_orm.aliased.adapt_on_names` is ``True``, the warning suggests
        checking the column name; when ``False``, it suggests using the
        ``adapt_on_names`` parameter for name-based matching.

    .. change::
        :tags: bug, orm
        :tickets: 12843

        ORM entities can now be involved within the SQL expressions used within
        :paramref:`_orm.relationship.primaryjoin` and
        :paramref:`_orm.relationship.secondaryjoin` parameters without the ORM
        entity information being implicitly sanitized, allowing ORM-specific
        features such as single-inheritance criteria in subqueries to continue
        working even when used in this context.   This is made possible by overall
        ORM simplifications that occurred as of the 2.0 series.  The changes here
        also provide a performance boost (up to 20%) for certain query compilation
        scenarios.

    .. change::
        :tags: usecase, sql
        :tickets: 12853

        Added new generalized aggregate function ordering to functions via the
        :func:`_functions.FunctionElement.aggregate_order_by` method, which
        receives an expression and generates the appropriate embedded "ORDER BY" or
        "WITHIN GROUP (ORDER BY)" phrase depending on backend database.  This new
        function supersedes the use of the PostgreSQL
        :func:`_postgresql.aggregate_order_by` function, which remains present for
        backward compatibility.   To complement the new parameter, the
        :paramref:`_functions.aggregate_strings.order_by` which adds ORDER BY
        capability to the :class:`_functions.aggregate_strings` dialect-agnostic
        function which works for all included backends. Thanks much to Reuven
        Starodubski with help on this patch.



    .. change::
        :tags: usecase, orm
        :tickets: 12854

        Improvements to the use case of using :ref:`Declarative Dataclass Mapping
        <orm_declarative_native_dataclasses>` with intermediary classes that are
        unmapped.   As was the existing behavior, classes can subclass
        :class:`_orm.MappedAsDataclass` alone without a declarative base to act as
        mixins, or along with a declarative base as well as ``__abstract__ = True``
        to define an abstract base.  However, the improved behavior scans ORM
        attributes like :func:`_orm.mapped_column` in this case to create correct
        ``dataclasses.field()`` constructs based on their arguments, allowing for
        more natural ordering of fields without dataclass errors being thrown.
        Additionally, added a new :func:`_orm.unmapped_dataclass` decorator
        function, which may be used to create unmapped mixins in a mapped hierarchy
        that is using the :func:`_orm.mapped_dataclass` decorator to create mapped
        dataclasses.

        .. seealso::

            :ref:`orm_declarative_dc_mixins`

    .. change::
        :tags: feature, postgresql
        :tickets: 12866

        Support for ``VIRTUAL`` computed columns on PostgreSQL 18 and later has
        been added. The default behavior when :paramref:`.Computed.persisted` is
        not specified has been changed to align with PostgreSQL 18's default of
        ``VIRTUAL``. When :paramref:`.Computed.persisted` is not specified, no
        keyword is rendered on PostgreSQL 18 and later; on older versions a
        warning is emitted and ``STORED`` is used as the default. To explicitly
        request ``STORED`` behavior on all PostgreSQL versions, specify
        ``persisted=True``.

    .. change::
        :tags: feature, platform
        :tickets: 12881

        Free-threaded Python versions are now supported in wheels released on Pypi.
        This integrates with overall free-threaded support added as part of
        :ticket:`12881` for the 2.0 and 2.1 series, which includes new test suites
        as well as a few improvements to race conditions observed under
        freethreading.


    .. change::
        :tags: bug, orm
        :tickets: 12921

        The :meth:`_events.SessionEvents.do_orm_execute` event now allows direct
        mutation or replacement of the :attr:`.ORMExecuteState.parameters`
        dictionary or list, which will take effect when the statement is executed.
        Previously, changes to this collection were not accommodated by the event
        hook.  Pull request courtesy Shamil.


    .. change::
        :tags: bug, sql
        :tickets: 12931

        Fixed an issue in :meth:`_sql.Select.join_from` where the join condition
        between the left and right tables specified in the method call could be
        incorrectly determined based on an intermediate table already present in
        the FROM clause, rather than matching the foreign keys between the
        immediate left and right arguments. The join condition is now determined by
        matching primary keys between the two tables explicitly passed to
        :meth:`_sql.Select.join_from`, ensuring consistent and predictable join
        behavior regardless of the order of join operations or other tables present
        in the query.  The fix is applied to both the Core and ORM implementations
        of :meth:`_sql.Select.join_from`.

    .. change::
        :tags: usecase, sql
        :tickets: 12932

        Changed the query style for ORM queries emitted by :meth:`.Session.get` as
        well as many-to-one lazy load queries to use the default labeling style,
        :attr:`_sql.SelectLabelStyle.LABEL_STYLE_DISAMBIGUATE_ONLY`, which normally
        does not apply labels to columns in a SELECT statement. Previously, the
        older style :attr:`_sql.SelectLabelStyle.LABEL_STYLE_TABLENAME_PLUS_COL`
        that labels columns as `<tablename>_<columname>` was used for
        :meth:`.Session.get` to maintain compatibility with :class:`_orm.Query`.
        The change allows the string representation of ORM queries to be less
        verbose in all cases outside of legacy :class:`_orm.Query` use. Pull
        request courtesy Inada Naoki.

    .. change::
        :tags: usecase, postgresql
        :tickets: 12948

        Added support for PostgreSQL 14+ HSTORE subscripting syntax. When connected
        to PostgreSQL 14 or later, HSTORE columns now automatically use the native
        subscript notation ``hstore_col['key']`` instead of the arrow operator
        ``hstore_col -> 'key'`` for both read and write operations. This provides
        better compatibility with PostgreSQL's native HSTORE subscripting feature
        while maintaining backward compatibility with older PostgreSQL versions.

        .. warning:: Indexes in existing PostgreSQL databases which were indexed
           on an HSTORE subscript expression would need to be updated in order to
           match the new SQL syntax.

        .. seealso::

            :ref:`change_12948` - in the :ref:`migration guide
            <migration_21_toplevel>`



    .. change::
        :tags: orm, usecase
        :tickets: 12960

        Added :class:`_orm.DictBundle` as a subclass of :class:`_orm.Bundle`
        that returns ``dict`` objects.

    .. change::
        :tags: bug, sql
        :tickets: 12990

        Fixed issue where anonymous label generation for :class:`.CTE` constructs
        could produce name collisions when Python's garbage collector reused memory
        addresses during complex query compilation. The anonymous name generation
        for :class:`.CTE` and other aliased constructs like :class:`.Alias`,
        :class:`.Subquery` and others now use :func:`os.urandom` to generate unique
        identifiers instead of relying on object ``id()``, ensuring uniqueness even
        in cases of aggressive garbage collection and memory reuse.

    .. change::
        :tags: schema, usecase
        :tickets: 13006

        The the parameter :paramref:`_schema.DropConstraint.isolate_from_table`
        was deprecated since it has no effect on the drop table behavior.
        Its default values was also changed to ``False``.

    .. change::
        :tags: usecase, oracle
        :tickets: 13010

        The default DBAPI driver for the Oracle Database dialect has been changed
        to ``oracledb`` instead of ``cx_oracle``. The ``cx_oracle`` driver remains
        fully supported and can be explicitly specified in the connection URL
        using ``oracle+cx_oracle://``.

        The ``oracledb`` driver is a modernized version of ``cx_oracle`` with
        better performance characteristics and ongoing active development from
        Oracle.

        .. seealso::

            :ref:`change_13010_oracle`


    .. change::
        :tags: usecase, postgresql
        :tickets: 13010

        The default DBAPI driver for the PostgreSQL dialect has been changed to
        ``psycopg`` (psycopg version 3) instead of ``psycopg2``. The ``psycopg2``
        driver remains fully supported and can be explicitly specified in the
        connection URL using ``postgresql+psycopg2://``.

        The ``psycopg`` (version 3) driver includes improvements over ``psycopg2``
        including better performance when using C extensions and native support
        for async operations.

        .. seealso::

            :ref:`change_13010_postgresql`

    .. change::
        :tags: feature, postgresql, sql
        :tickets: 13014

        Added support for monotonic server-side functions such as PostgreSQL 18's
        ``uuidv7()`` to work with the :ref:`engine_insertmanyvalues` feature.
        By passing ``monotonic=True`` to any :class:`.Function`, the function can
        be used as a sentinel for tracking row order in batched INSERT operations
        with RETURNING, allowing the ORM and Core to efficiently batch INSERT
        statements while maintaining deterministic row ordering.

        .. seealso::

            :ref:`change_13014_postgresql`

            :ref:`engine_insertmanyvalues_monotonic_functions`

            :ref:`postgresql_monotonic_functions`

    .. change::
        :tags: bug, engine
        :tickets: 13018

        Fixed issue in the :meth:`.ConnectionEvents.after_cursor_execute` method
        where the SQL statement and parameter list for an "insertmanyvalues"
        operation sent to the event would not be the actual SQL / parameters just
        emitted on the cursor, instead being the non-batched form of the statement
        that's used as a template to generate the batched statements.

    .. change::
        :tags: bug, orm
        :tickets: 13021

        A change in the mechanics of how Python dataclasses are applied to classes
        that use :class:`.MappedAsDataclass` or
        :meth:`.registry.mapped_as_dataclass` to apply ``__annotations__`` that are
        as identical as is possible to the original ``__annotations__`` given,
        while also adding attributes that SQLAlchemy considers to be part of
        dataclass ``__annotations__``, then restoring the previous annotations in
        exactly the same format as they were, using patterns that work with
        :pep:`649` as closely as possible.

    .. change::
        :tags: bug, orm
        :tickets: 13060

        Removed the ``ORDER BY`` clause from queries generated by
        :func:`_orm.selectin_polymorphic` and the
        :paramref:`_orm.Mapper.polymorphic_load` parameter set to ``"selectin"``.
        The ``ORDER BY`` clause appears to have been an unnecessary implementation
        artifact.

    .. change::
        :tags: bug, orm
        :tickets: 13070

        A significant change to the ORM mechanics involved with both
        :func:`.orm.with_loader_criteria` as well as single table inheritance, to
        more aggressively locate WHERE criteria which should be augmented by either
        the custom criteria or single-table inheritance criteria; SELECT statements
        that do not include the entity within the columns clause or as an explicit
        FROM, but still reference the entity within the WHERE clause, are now
        covered, in particular this will allow subqueries using ``EXISTS (SELECT
        1)`` such as those rendered by :meth:`.RelationshipProperty.Comparator.any`
        and :meth:`.RelationshipProperty.Comparator.has`.

    .. change::
        :tags: bug, mariadb
        :tickets: 13076

        Fixes to the MySQL/MariaDB dialect so that mariadb-specific features such
        as the :class:`.mariadb.INET4` and :class:`.mariadb.INET6` datatype may be
        used with an :class:`.Engine` that uses a ``mysql://`` URL, if the backend
        database is actually a mariadb database.   Previously, support for MariaDB
        features when ``mysql://`` URLs were used instead of ``mariadb://`` URLs
        was ad-hoc; with this issue resolution, the full set of schema / compiler /
        type features are now available regardless of how the URL was presented.

    .. change::
        :tags: feature, schema
        :tickets: 181

        Added support for the SQL ``CREATE VIEW`` statement via the new
        :class:`.CreateView` DDL class. The new class allows creating database
        views from SELECT statements, with support for options such as
        ``TEMPORARY``, ``IF NOT EXISTS``, and ``MATERIALIZED`` where supported by
        the target database. Views defined with :class:`.CreateView` integrate with
        :class:`.MetaData` for automated DDL generation and provide a
        :class:`.Table` object for querying.

        .. seealso::

            :ref:`change_4950`



    .. change::
        :tags: feature, schema
        :tickets: 4950

        Added support for the SQL ``CREATE TABLE ... AS SELECT`` construct via the
        new :class:`_schema.CreateTableAs` DDL construct and the
        :meth:`_sql.Select.into` method. The new construct allows creating a
        table directly from the results of a SELECT statement, with support for
        options such as ``TEMPORARY`` and ``IF NOT EXISTS`` where supported by the
        target database. Tables defined with :class:`_schema.CreateTableAs`
        integrate with :class:`.MetaData` for automated DDL generation and provide
        a :class:`.Table` object for querying. Pull request courtesy Greg Jarzab.

        .. seealso::

            :ref:`change_4950`



    .. change::
        :tags: change, sql
        :tickets: 5252

        the :class:`.Numeric` and :class:`.Float` SQL types have been separated out
        so that :class:`.Float` no longer inherits from :class:`.Numeric`; instead,
        they both extend from a common mixin :class:`.NumericCommon`.  This
        corrects for some architectural shortcomings where numeric and float types
        are typically separate, and establishes more consistency with
        :class:`.Integer` also being a distinct type.   The change should not have
        any end-user implications except for code that may be using
        ``isinstance()`` to test for the :class:`.Numeric` datatype; third party
        dialects which rely upon specific implementation types for numeric and/or
        float may also require adjustment to maintain compatibility.

    .. change::
        :tags: change, sql
        :tickets: 7066, 12915

        Added new implementation for the :meth:`.Select.params` method and that of
        similar statements, via a new statement-only
        :meth:`.ExecutableStatement.params` method which works more efficiently and
        correctly than the previous implementations available from
        :class:`.ClauseElement`, by associating the given parameter dictionary with
        the statement overall rather than cloning the statement and rewriting its
        bound parameters.  The :meth:`_sql.ClauseElement.params` and
        :meth:`_sql.ClauseElement.unique_params` methods, when called on an object
        that does not implement :class:`.ExecutableStatement`, will continue to
        work the old way of cloning the object, and will emit a deprecation
        warning.    This issue both resolves the architectural / performance
        concerns of :ticket:`7066` and also provides correct ORM compatibility for
        functions like :func:`_orm.aliased`, reported by :ticket:`12915`.

        .. seealso::

            :ref:`change_7066`

    .. change::
        :tags: usecase, sql
        :tickets: 7910

        Added method :meth:`.TableClause.insert_column` to complement
        :meth:`.TableClause.append_column`, which inserts the given column at a
        specific index.   This can be helpful for prepending primary key columns to
        tables, etc.


    .. change::
        :tags: feature, asyncio
        :tickets: 8047

        The "emulated" exception hierarchies for the asyncio
        drivers such as asyncpg, aiomysql, aioodbc, etc. have been standardized
        on a common base :class:`.EmulatedDBAPIException`, which is now what's
        available from the :attr:`.StatementException.orig` attribute on a
        SQLAlchemy :class:`.DBAPIError` object.   Within :class:`.EmulatedDBAPIException`
        and the subclasses in its hierarchy, the original driver-level exception is
        also now available via the :attr:`.EmulatedDBAPIException.orig` attribute,
        and is also available from :class:`.DBAPIError` directly using the
        :attr:`.DBAPIError.driver_exception` attribute.



    .. change::
        :tags: feature, postgresql
        :tickets: 8047

        Added additional emulated error classes for the subclasses of
        ``asyncpg.exception.IntegrityError`` including ``RestrictViolationError``,
        ``NotNullViolationError``, ``ForeignKeyViolationError``,
        ``UniqueViolationError`` ``CheckViolationError``,
        ``ExclusionViolationError``.  These exceptions are not directly thrown by
        SQLAlchemy's asyncio emulation, however are available from the
        newly added :attr:`.DBAPIError.driver_exception` attribute when a
        :class:`.IntegrityError` is caught.

    .. change::
        :tags: usecase, sql
        :tickets: 8579

        Added support for the pow operator (``**``), with a default SQL
        implementation of the ``POW()`` function.   On Oracle Database, PostgreSQL
        and MSSQL it renders as ``POWER()``.   As part of this change, the operator
        routes through a new first class ``func`` member :class:`_functions.pow`,
        which renders on Oracle Database, PostgreSQL and MSSQL as ``POWER()``.

    .. change::
        :tags: usecase, sql, orm
        :tickets: 8601

        The :meth:`_sql.Select.filter_by`, :meth:`.Update.filter_by` and
        :meth:`.Delete.filter_by` methods now search across all entities
        present in the statement, rather than limiting their search to only the
        last joined entity or the first FROM entity. This allows these methods
        to locate attributes unambiguously across multiple joined tables,
        resolving issues where changing the order of operations such as
        :meth:`_sql.Select.with_only_columns` would cause the method to fail.

        If an attribute name exists in more than one FROM clause entity, an
        :class:`_exc.AmbiguousColumnError` is now raised, indicating that
        :meth:`_sql.Select.filter` (or :meth:`_sql.Select.where`) should be used
        instead with explicit table-qualified column references.

        .. seealso::

            :ref:`change_8601` - Migration notes

    .. change::
        :tags: change, engine
        :tickets: 9647

        An empty sequence passed to any ``execute()`` method now
        raised a deprecation warning, since such an executemany
        is invalid.
        Pull request courtesy of Carlos Sousa.

    .. change::
        :tags: feature, orm
        :tickets: 9809

        Session autoflush behavior has been simplified to unconditionally flush the
        session each time an execution takes place, regardless of whether an ORM
        statement or Core statement is being executed. This change eliminates the
        previous conditional logic that only flushed when ORM-related statements
        were detected, which had become difficult to define clearly with the unified
        v2 syntax that allows both Core and ORM execution patterns. The change
        provides more consistent and predictable session behavior across all types
        of SQL execution.

        .. seealso::

            :ref:`change_9809`

    .. change::
        :tags: feature, orm
        :tickets: 9832

        Added :class:`_orm.RegistryEvents` event class that allows event listeners
        to be established on a :class:`_orm.registry` object. The new class
        provides three events: :meth:`_orm.RegistryEvents.resolve_type_annotation`
        which allows customization of type annotation resolution that can
        supplement or replace the use of the
        :paramref:`.registry.type_annotation_map` dictionary, including that it can
        be helpful with custom resolution for complex types such as those of
        :pep:`695`, as well as :meth:`_orm.RegistryEvents.before_configured` and
        :meth:`_orm.RegistryEvents.after_configured`, which are registry-local
        forms of the mapper-wide version of these hooks.

        .. seealso::

            :ref:`change_9832`

    .. change::
        :tags: change, asyncio

        Removed the compatibility ``async_fallback`` mode for async dialects,
        since it's no longer used by SQLAlchemy tests.
        Also removed the internal function ``await_fallback()`` and renamed
        the internal function ``await_only()`` to ``await_()``.
        No change is expected to user code.

    .. change::
        :tags: feature, mysql

        Added new construct :func:`_mysql.limit` which can be applied to any
        :func:`_sql.update` or :func:`_sql.delete` to provide the LIMIT keyword to
        UPDATE and DELETE.  This new construct supersedes the use of the
        "mysql_limit" dialect keyword argument.


    .. change::
        :tags: change, tests

        The top-level test runner has been changed to use ``nox``, adding a
        ``noxfile.py`` as well as some included modules.   The ``tox.ini`` file
        remains in place so that ``tox`` runs will continue to function in the near
        term, however it will be eventually removed and improvements and
        maintenance going forward will be only towards ``noxfile.py``.



    .. change::
        :tags: change, platform

        Updated the setup manifest definition to use PEP 621-compliant
        pyproject.toml. Also updated the extra install dependency to comply with
        PEP-685. Thanks for the help of Matt Oberle and KOLANICH on this change.

    .. change::
        :tags: change, platform
        :tickets: 10357, 12029, 12819

        Python 3.10 or above is now required; support for Python 3.9, 3.8 and 3.7
        is dropped as these versions are EOL.

        .. note:: as of 2.0.0rc1 3.10 is also dropped

        ..seealso::

            :ref:`change_python_versions`

    .. change::
        :tags: engine, change

        The private method ``Connection._execute_compiled`` is removed.  This method may
        have been used for some special purposes however the :class:`.SQLCompiler`
        object has lots of special state that should be set up for an execute call,
        which we don't support.
