.. change::
    :tags: bug, sql
    :versions: 2.1.11

    Fixed issue where the cache key generated for the :class:`.Enum` datatype
    would include only the length of the longest enumerated value, omitting
    the enumerated values themselves, the PEP-435 enum class, as well as the
    :paramref:`.Enum.name`, :paramref:`.Enum.schema`,
    :paramref:`.Enum.native_enum` and :paramref:`.Enum.validate_strings`
    parameters.  Statements that differed only in their :class:`.Enum` type,
    such as two :func:`_sql.cast` or :func:`_sql.type_coerce` constructs
    against different enum classes, would share the same compiled form in the
    statement cache, so that the second statement would return members of the
    wrong enum class, or on PostgreSQL would render the name of the wrong
    native ENUM type.  The same issue applied to the
    :class:`_postgresql.ENUM` and :class:`_mysql.ENUM` datatypes.
