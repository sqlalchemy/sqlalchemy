import random

from sqlalchemy import Boolean
from sqlalchemy import Column
from sqlalchemy import exc
from sqlalchemy import func
from sqlalchemy import Integer
from sqlalchemy import literal
from sqlalchemy import select
from sqlalchemy import String
from sqlalchemy import Table
from sqlalchemy import testing
from sqlalchemy.dialects.mysql import insert
from sqlalchemy.testing import fixtures
from sqlalchemy.testing.assertions import assert_raises
from sqlalchemy.testing.assertions import eq_
from sqlalchemy.testing.assertions import expect_raises_message


class OnDuplicateTest(fixtures.TablesTest):
    __only_on__ = ("mysql", "mariadb")
    __backend__ = True
    run_define_tables = "each"

    @classmethod
    def define_tables(cls, metadata):
        Table(
            "foos",
            metadata,
            Column("id", Integer, primary_key=True, autoincrement=True),
            Column("bar", String(10)),
            Column("baz", String(10)),
            Column("updated_once", Boolean, default=False),
        )
        Table(
            "upsert_pk",
            metadata,
            Column(
                "id",
                Integer,
                primary_key=True,
                autoincrement=False,
                default=lambda ctx: ord(ctx.get_current_parameters()["data"]),
            ),
            Column("data", String(20), nullable=False, unique=True),
            Column("x", Integer),
        )
        Table(
            "server_pk",
            metadata,
            Column(
                "id",
                Integer,
                primary_key=True,
                autoincrement=False,
                server_default="5",
            ),
            Column(
                "tenant_id", Integer, primary_key=True, autoincrement=False
            ),
            Column("data", String(20), nullable=False, unique=True),
        )

    def test_bad_args(self):
        assert_raises(
            ValueError,
            insert(self.tables.foos).values({}).on_duplicate_key_update,
        )
        assert_raises(
            exc.ArgumentError,
            insert(self.tables.foos).values({}).on_duplicate_key_update,
            {"id": 1, "bar": "b"},
            id=1,
            bar="b",
        )
        assert_raises(
            exc.ArgumentError,
            insert(self.tables.foos).values({}).on_duplicate_key_update,
            {"id": 1, "bar": "b"},
            {"id": 2, "bar": "baz"},
        )

    @testing.requires.insert_returning
    @testing.variation("executemany", [True, False])
    @testing.variation("pk", ["explicit", "client_default"])
    def test_return_defaults_pk(self, connection, executemany, pk):
        """test #13840"""

        upsert_pk = self.tables.upsert_pk
        connection.execute(
            upsert_pk.insert(),
            [{"id": 7, "data": "a", "x": 1}, {"id": 8, "data": "b", "x": 1}],
        )

        stmt = insert(upsert_pk)
        stmt = stmt.on_duplicate_key_update(
            x=stmt.inserted.x
        ).return_defaults()

        if pk.explicit:
            params = [
                {"id": 90, "data": "b", "x": 5},
                {"id": 91, "data": "c", "x": 5},
                {"id": 92, "data": "a", "x": 5},
                {"id": 93, "data": "d", "x": 5},
            ]
            new_c, new_d = 91, 93
        elif pk.client_default:
            # the column default generates "id" from "data"; the inserted
            # rows "c" and "d" get 99 and 100
            params = [
                {"data": "b", "x": 5},
                {"data": "c", "x": 5},
                {"data": "a", "x": 5},
                {"data": "d", "x": 5},
            ]
            new_c, new_d = 99, 100
        else:
            pk.fail()
        expected = [(8,), (new_c,), (7,), (new_d,)]
        if executemany:
            result = connection.execute(stmt, params)
            eq_(result.inserted_primary_key_rows, expected)
        else:
            eq_(
                [
                    connection.execute(stmt, p).inserted_primary_key
                    for p in params
                ],
                expected,
            )

    @testing.requires.insert_returning
    @testing.variation("executemany", [True, False])
    def test_return_defaults_pk_implicit_returning_disabled(
        self, metadata, connection, executemany
    ):
        """test #13840; supplemental columns use RETURNING even when
        implicit_returning is False"""

        t = Table(
            "upsert_no_implicit",
            metadata,
            Column("id", Integer, primary_key=True),
            Column("data", String(20), nullable=False, unique=True),
            Column("x", Integer),
            implicit_returning=False,
        )
        t.create(connection)
        connection.execute(
            t.insert(),
            [{"id": 7, "data": "a", "x": 1}, {"id": 8, "data": "b", "x": 1}],
        )

        stmt = insert(t)
        stmt = stmt.on_duplicate_key_update(x=stmt.inserted.x).return_defaults(
            supplemental_cols=[t.c.data]
        )

        params = [{"data": "b", "x": 5}, {"data": "a", "x": 5}]
        if executemany:
            result = connection.execute(stmt, params)
            eq_(result.inserted_primary_key_rows, [(8,), (7,)])
        else:
            eq_(
                [
                    connection.execute(stmt, p).inserted_primary_key
                    for p in params
                ],
                [(8,), (7,)],
            )

    @testing.requires.insert_returning
    @testing.variation("sort_by_parameter_order", [True, False])
    def test_return_defaults_executemany_no_lastrowid(
        self, metadata, connection, sort_by_parameter_order
    ):
        """test #13846; cursor.lastrowid isn't used for an executemany that
        uses RETURNING when implicit_returning is False"""

        t = Table(
            "no_implicit",
            metadata,
            Column("id", Integer, primary_key=True),
            Column("data", String(20)),
            implicit_returning=False,
        )
        t.create(connection)

        result = connection.execute(
            t.insert().return_defaults(
                supplemental_cols=[t.c.data],
                sort_by_parameter_order=bool(sort_by_parameter_order),
            ),
            [{"id": 5, "data": "a"}, {"id": 6, "data": "b"}],
        )
        eq_(result.inserted_primary_key_rows, [(5,), (6,)])

    @testing.requires.insert_returning
    @testing.variation("executemany", [True, False])
    def test_return_defaults_prefix_skips_rows(self, connection, executemany):
        """test #13840, #13846; an INSERT that skips rows using a prefix,
        rather than an upsert construct, reports primary keys for the rows
        that were inserted"""

        upsert_pk = self.tables.upsert_pk
        connection.execute(upsert_pk.insert(), {"id": 7, "data": "a", "x": 1})

        stmt = (
            upsert_pk.insert()
            .prefix_with("IGNORE")
            .return_defaults(supplemental_cols=[upsert_pk.c.data])
        )

        if executemany:
            result = connection.execute(
                stmt,
                [
                    {"id": 90, "data": "a", "x": 5},
                    {"id": 91, "data": "b", "x": 5},
                ],
            )

            eq_(result.returned_defaults_rows, [("b", 91)])
            eq_(result.inserted_primary_key_rows, [(91,)])
        else:
            # a single skipped row returns nothing, which accurately
            # reports that nothing was inserted
            result = connection.execute(stmt, {"id": 90, "data": "a", "x": 5})
            eq_(result.inserted_primary_key, None)

    @testing.requires.insert_returning
    def test_return_defaults_sorted_prefix_skips_rows(self, connection):
        """test #13840; with sort_by_parameter_order, primary key values
        given as parameters aren't in RETURNING, so when rows are skipped
        they can't be matched to the rows"""

        server_pk = self.tables.server_pk
        connection.execute(server_pk.insert(), {"tenant_id": 7, "data": "a"})

        result = connection.execute(
            server_pk.insert()
            .prefix_with("IGNORE")
            .return_defaults(
                supplemental_cols=[server_pk.c.data],
                sort_by_parameter_order=True,
            ),
            [{"tenant_id": 90, "data": "a"}, {"tenant_id": 91, "data": "b"}],
        )

        # the statement itself succeeds and returns its rows
        eq_(result.returned_defaults_rows, [(5, "b")])

        with expect_raises_message(
            exc.InvalidRequestError,
            r"Can't determine inserted primary key values; the "
            r"statement returned 1 row\(s\) from RETURNING for 2 "
            r"parameter set\(s\)",
        ):
            result.inserted_primary_key_rows

    def test_on_duplicate_key_update_multirow(self, connection):
        foos = self.tables.foos
        conn = connection
        conn.execute(insert(foos).values(dict(id=1, bar="b", baz="bz")))
        stmt = insert(foos).values([dict(id=1, bar="ab"), dict(id=2, bar="b")])
        stmt = stmt.on_duplicate_key_update(bar=stmt.inserted.bar)

        result = conn.execute(stmt)

        # multirow, so its ambiguous.  this is a behavioral change
        # in 1.4
        eq_(result.inserted_primary_key, (None,))
        eq_(
            conn.execute(foos.select().where(foos.c.id == 1)).fetchall(),
            [(1, "ab", "bz", False)],
        )

    def test_on_duplicate_key_from_select(self, connection):
        foos = self.tables.foos
        conn = connection
        conn.execute(insert(foos).values(dict(id=1, bar="b", baz="bz")))
        stmt = insert(foos).from_select(
            ["id", "bar", "baz"],
            select(foos.c.id, literal("bar2"), literal("baz2")),
        )
        stmt = stmt.on_duplicate_key_update(bar=stmt.inserted.bar)

        conn.execute(stmt)
        eq_(
            conn.execute(foos.select().where(foos.c.id == 1)).fetchall(),
            [(1, "bar2", "bz", False)],
        )

    def test_on_duplicate_key_update_singlerow(self, connection):
        foos = self.tables.foos
        conn = connection
        conn.execute(insert(foos).values(dict(id=1, bar="b", baz="bz")))
        stmt = insert(foos).values(dict(id=2, bar="b"))
        stmt = stmt.on_duplicate_key_update(bar=stmt.inserted.bar)

        result = conn.execute(stmt)

        # only one row in the INSERT so we do inserted_primary_key
        eq_(result.inserted_primary_key, (2,))
        eq_(
            conn.execute(foos.select().where(foos.c.id == 1)).fetchall(),
            [(1, "b", "bz", False)],
        )

    def test_on_duplicate_key_update_null_multirow(self, connection):
        foos = self.tables.foos
        conn = connection
        conn.execute(insert(foos).values(dict(id=1, bar="b", baz="bz")))
        stmt = insert(foos).values([dict(id=1, bar="ab"), dict(id=2, bar="b")])
        stmt = stmt.on_duplicate_key_update(updated_once=None)
        result = conn.execute(stmt)

        # ambiguous
        eq_(result.inserted_primary_key, (None,))
        eq_(
            conn.execute(foos.select().where(foos.c.id == 1)).fetchall(),
            [(1, "b", "bz", None)],
        )

    def test_on_duplicate_key_update_expression_multirow(self, connection):
        foos = self.tables.foos
        conn = connection
        conn.execute(insert(foos).values(dict(id=1, bar="b", baz="bz")))
        stmt = insert(foos).values([dict(id=1, bar="ab"), dict(id=2, bar="b")])
        stmt = stmt.on_duplicate_key_update(
            bar=func.concat(stmt.inserted.bar, "_foo"),
            baz=func.concat(stmt.inserted.bar, "_", foos.c.baz),
        )
        result = conn.execute(stmt)
        eq_(result.inserted_primary_key, (None,))
        eq_(
            conn.execute(foos.select()).fetchall(),
            [
                # first entry triggers ON DUPLICATE
                (1, "ab_foo", "ab_bz", False),
                # second entry must be an insert
                (2, "b", None, False),
            ],
        )

    def test_on_duplicate_key_update_preserve_order(self, connection):
        foos = self.tables.foos
        conn = connection
        conn.execute(
            insert(foos).values(
                [
                    dict(id=1, bar="b", baz="bz"),
                    dict(id=2, bar="b", baz="bz2"),
                ],
            )
        )

        stmt = insert(foos)
        update_condition = foos.c.updated_once == False

        # The following statements show importance of the columns update
        # ordering as old values being referenced in UPDATE clause are
        # getting replaced one by one from left to right with their new
        # values.
        stmt1 = stmt.on_duplicate_key_update(
            [
                (
                    "bar",
                    func.if_(
                        update_condition,
                        func.values(foos.c.bar),
                        foos.c.bar,
                    ),
                ),
                (
                    "updated_once",
                    func.if_(update_condition, True, foos.c.updated_once),
                ),
            ]
        )
        stmt2 = stmt.on_duplicate_key_update(
            [
                (
                    "updated_once",
                    func.if_(update_condition, True, foos.c.updated_once),
                ),
                (
                    "bar",
                    func.if_(
                        update_condition,
                        func.values(foos.c.bar),
                        foos.c.bar,
                    ),
                ),
            ]
        )
        # First statement should succeed updating column bar
        conn.execute(stmt1, dict(id=1, bar="ab"))
        eq_(
            conn.execute(foos.select().where(foos.c.id == 1)).fetchall(),
            [(1, "ab", "bz", True)],
        )
        # Second statement will do noop update of column bar
        conn.execute(stmt2, dict(id=2, bar="ab"))
        eq_(
            conn.execute(foos.select().where(foos.c.id == 2)).fetchall(),
            [(2, "b", "bz2", True)],
        )

    def test_last_inserted_id(self, connection):
        foos = self.tables.foos
        conn = connection
        stmt = insert(foos).values({"bar": "b", "baz": "bz"})
        result = conn.execute(
            stmt.on_duplicate_key_update(bar=stmt.inserted.bar, baz="newbz")
        )
        eq_(result.inserted_primary_key, (1,))

        stmt = insert(foos).values({"id": 1, "bar": "b", "baz": "bz"})
        result = conn.execute(
            stmt.on_duplicate_key_update(bar=stmt.inserted.bar, baz="newbz")
        )
        eq_(result.inserted_primary_key, (1,))

    def test_bound_caching(self, connection):
        foos = self.tables.foos
        connection.execute(insert(foos).values(dict(id=1, bar="b", baz="bz")))

        for scenario in [
            (random.choice(["c", "d", "e"]), random.choice(["f", "g", "h"]))
            for i in range(10)
        ]:
            stmt = insert(foos).values(dict(id=1, bar="q"))
            stmt = stmt.on_duplicate_key_update(
                bar=scenario[0], baz=scenario[1]
            )

            connection.execute(stmt)

            eq_(
                connection.execute(
                    foos.select().where(foos.c.id == 1)
                ).fetchall(),
                [(1, scenario[0], scenario[1], False)],
            )
