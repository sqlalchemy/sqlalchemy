"""Evaluating SQL expressions on ORM objects"""

from decimal import Decimal

from sqlalchemy import and_
from sqlalchemy import bindparam
from sqlalchemy import Boolean
from sqlalchemy import ForeignKey
from sqlalchemy import inspect
from sqlalchemy import Integer
from sqlalchemy import JSON
from sqlalchemy import not_
from sqlalchemy import Numeric
from sqlalchemy import or_
from sqlalchemy import select
from sqlalchemy import String
from sqlalchemy import testing
from sqlalchemy import tuple_
from sqlalchemy import update
from sqlalchemy.ext.hybrid import hybrid_property
from sqlalchemy.orm import evaluator
from sqlalchemy.orm import exc as orm_exc
from sqlalchemy.orm import relationship
from sqlalchemy.sql.operators import OperatorClass
from sqlalchemy.testing import assert_raises
from sqlalchemy.testing import assert_raises_message
from sqlalchemy.testing import eq_
from sqlalchemy.testing import fixtures
from sqlalchemy.testing import is_
from sqlalchemy.testing.assertions import expect_raises_message
from sqlalchemy.testing.fixtures import fixture_session
from sqlalchemy.testing.schema import Column
from sqlalchemy.testing.schema import Table

compiler = evaluator._EvaluatorCompiler()


def eval_eq(clause, testcases=None):
    evaluator = compiler.process(clause)

    def testeval(obj=None, expected_result=None):
        assert evaluator(obj) == expected_result, "%s != %r for %s with %r" % (
            evaluator(obj),
            expected_result,
            clause,
            obj,
        )

    if testcases:
        for an_obj, result in testcases:
            testeval(an_obj, result)
    return testeval


class EvaluateTest(fixtures.MappedTest):
    @classmethod
    def define_tables(cls, metadata):
        class LiberalJson(JSON):
            operator_classes = JSON.operator_classes | OperatorClass.MATH

        Table(
            "users",
            metadata,
            Column("id", Integer, primary_key=True),
            Column("name", String(64)),
            Column("othername", String(64)),
            Column("json", LiberalJson),
        )

    @classmethod
    def setup_classes(cls):
        class User(cls.Basic):
            pass

    @classmethod
    def setup_mappers(cls):
        users, User = cls.tables.users, cls.classes.User

        cls.mapper_registry.map_imperatively(User, users)

    def test_compare_to_value(self):
        User = self.classes.User

        eval_eq(
            User.name == "foo",
            testcases=[
                (User(name="foo"), True),
                (User(name="bar"), False),
                (User(name=None), None),
            ],
        )

        eval_eq(
            User.id < 5,
            testcases=[
                (User(id=3), True),
                (User(id=5), False),
                (User(id=None), None),
            ],
        )

    def test_compare_to_callable_bind(self):
        User = self.classes.User

        eval_eq(
            User.name == bindparam("x", callable_=lambda: "foo"),
            testcases=[
                (User(name="foo"), True),
                (User(name="bar"), False),
                (User(name=None), None),
            ],
        )

    def test_compare_to_none(self):
        User = self.classes.User

        eval_eq(
            User.name == None,  # noqa
            testcases=[
                (User(name="foo"), False),
                (User(name=None), True),
                (None, None),
            ],
        )

    def test_raise_on_unannotated_matched_column(self):
        """test originally for warning emitted in #4073,
        now updated for #8656."""

        User = self.classes.User

        compiler = evaluator._EvaluatorCompiler(User)

        with expect_raises_message(
            evaluator.UnevaluatableError,
            "Cannot evaluate column: othername",
        ):
            compiler.process(User.name == Column("othername", String))

    def test_raise_on_unannotated_unmatched_column(self):
        User = self.classes.User

        compiler = evaluator._EvaluatorCompiler(User)

        assert_raises_message(
            evaluator.UnevaluatableError,
            "Cannot evaluate column: foo",
            compiler.process,
            User.id == Column("foo", Integer),
        )

        # if we let the above method through as we did
        # prior to [ticket:3366], we would get
        # AttributeError: 'User' object has no attribute 'foo'
        # u1 = User(id=5)
        # meth(u1)

    def test_true_false(self):
        User = self.classes.User

        eval_eq(
            User.name == False,  # noqa
            testcases=[
                (User(name="foo"), False),
                (User(name=True), False),
                (User(name=False), True),
                (None, None),
            ],
        )

        eval_eq(
            User.name == True,  # noqa
            testcases=[
                (User(name="foo"), False),
                (User(name=True), True),
                (User(name=False), False),
                (None, None),
            ],
        )

    def test_boolean_ops(self):
        User = self.classes.User

        eval_eq(
            and_(User.name == "foo", User.id == 1),
            testcases=[
                (User(id=1, name="foo"), True),
                (User(id=2, name="foo"), False),
                (User(id=1, name="bar"), False),
                (User(id=2, name="bar"), False),
                (User(id=1, name=None), None),
                # NULL AND FALSE is FALSE, #13793
                (User(id=2, name=None), False),
                (None, None),
            ],
        )

        eval_eq(
            not_(and_(User.name == "foo", User.id == 1)),
            testcases=[
                (User(id=1, name="foo"), False),
                (User(id=2, name="foo"), True),
                (User(id=1, name=None), None),
                (User(id=2, name=None), True),
                (None, None),
            ],
        )

        eval_eq(
            or_(User.name == "foo", User.id == 1),
            testcases=[
                (User(id=1, name="foo"), True),
                (User(id=2, name="foo"), True),
                (User(id=1, name="bar"), True),
                (User(id=2, name="bar"), False),
                (User(id=1, name=None), True),
                (User(id=2, name=None), None),
                (None, None),
            ],
        )

        eval_eq(
            not_(User.id == 1),
            testcases=[
                (User(id=1), False),
                (User(id=2), True),
                (User(id=None), None),
            ],
        )

    @testing.combinations(
        lambda User: User.name + "_foo" == "named_foo",
        lambda User: User.name.startswith("nam"),
        lambda User: User.name.endswith("named"),
    )
    def test_string_ops(self, expr):
        User = self.classes.User

        test_expr = testing.resolve_lambda(expr, User=User)
        eval_eq(
            test_expr,
            testcases=[
                (User(name="named"), True),
                (User(name="othername"), False),
            ],
        )

    def test_in(self):
        User = self.classes.User

        eval_eq(
            User.name.in_(["foo", "bar"]),
            testcases=[
                (User(id=1, name="foo"), True),
                (User(id=2, name="bat"), False),
                (User(id=1, name="bar"), True),
                (User(id=1, name=None), None),
                (None, None),
            ],
        )

        eval_eq(
            User.name.not_in(["foo", "bar"]),
            testcases=[
                (User(id=1, name="foo"), False),
                (User(id=2, name="bat"), True),
                (User(id=1, name="bar"), False),
                (User(id=1, name=None), None),
                (None, None),
            ],
        )

    @testing.combinations(
        (lambda User: User.name.in_(["foo", None]), True, None, None),
        (lambda User: User.name.not_in(["foo", None]), False, None, None),
        (lambda User: User.name.in_([]), False, False, False),
        (lambda User: User.name.not_in([]), True, True, True),
        (lambda User: not_(User.name.in_([])), True, True, True),
        argnames="expr, foo_result, bar_result, null_result",
    )
    def test_in_three_valued(self, expr, foo_result, bar_result, null_result):
        """IN with NULL in the list, and empty IN, #13793"""

        User = self.classes.User

        eval_eq(
            testing.resolve_lambda(expr, User=User),
            testcases=[
                (User(name="foo"), foo_result),
                (User(name="bar"), bar_result),
                (User(name=None), null_result),
            ],
        )

    def test_multiple_expressions(self):
        User = self.classes.User

        evaluator = compiler.process(User.id > 5, User.name == "ed")

        is_(evaluator(User(id=7, name="ed")), True)
        is_(evaluator(User(id=7, name="noted")), False)
        is_(evaluator(User(id=4, name="ed")), False)

    def test_in_tuples(self):
        User = self.classes.User

        eval_eq(
            tuple_(User.id, User.name).in_([(1, "foo"), (2, "bar")]),
            testcases=[
                (User(id=1, name="foo"), True),
                (User(id=2, name="bat"), False),
                (User(id=1, name="bar"), False),
                (User(id=2, name="bar"), True),
                (User(id=1, name=None), None),
                (None, None),
            ],
        )

        eval_eq(
            tuple_(User.id, User.name).not_in([(1, "foo"), (2, "bar")]),
            testcases=[
                (User(id=1, name="foo"), False),
                (User(id=2, name="bat"), True),
                (User(id=1, name="bar"), True),
                (User(id=2, name="bar"), False),
                (User(id=1, name=None), None),
                # a NULL element doesn't make the tuple NULL, #13793
                (User(id=3, name=None), True),
                (None, None),
            ],
        )

        eval_eq(
            tuple_(User.id, User.name).in_([]),
            testcases=[
                (User(id=1, name="foo"), False),
                (User(id=1, name=None), False),
            ],
        )

    @testing.combinations(
        (lambda User: tuple_(User.id, User.name) == (1, "foo"),),
        (lambda User: tuple_(User.id, User.name) != (1, "foo"),),
        (lambda User: tuple_(User.id, User.name) < (2, "foo"),),
        (lambda User: tuple_(User.id, User.name) <= (2, "foo"),),
        (lambda User: tuple_(User.id, User.name) > (1, "foo"),),
        (lambda User: tuple_(User.id, User.name) >= (1, "foo"),),
        argnames="expr",
    )
    def test_tuple_comparison(self, expr):
        """row value comparisons with NULL elements, #13793"""

        User = self.classes.User

        expr = testing.resolve_lambda(expr, User=User)
        evaluate = compiler.process(expr)

        eq_(
            [
                evaluate(User(id=id_, name=name))
                for id_, name in [
                    (1, "foo"),
                    (2, "bar"),
                    (2, "foo"),
                    (1, None),
                    (2, None),
                    (3, None),
                    (None, "foo"),
                ]
            ],
            {
                "eq": [True, False, False, None, False, False, None],
                "ne": [False, True, True, None, True, True, None],
                "lt": [True, True, False, True, None, False, None],
                "le": [True, True, True, True, None, False, None],
                "gt": [False, True, True, None, True, True, None],
                "ge": [True, True, True, None, True, True, None],
            }[expr.operator.__name__],
        )

    @testing.combinations(
        (-3, 2, -1),
        (3, -2, 1),
        (-3, -2, -1),
        (3, 2, 1),
        (Decimal("-3.5"), 2, Decimal("-1.5")),
        (None, 2, None),
        argnames="x, y, expected",
    )
    def test_mod_sign_of_dividend(self, registry, x, y, expected):
        """modulus takes the sign of the dividend as in SQL, #13793"""

        @registry.mapped
        class SomeClass:
            __tablename__ = "sc"
            id = Column(Integer, primary_key=True)
            x = Column(Integer)
            y = Column(Integer)
            n = Column(Numeric(10, 2))

        if isinstance(x, Decimal):
            expr = SomeClass.n % SomeClass.y
            obj = SomeClass(n=x, y=y)
        else:
            expr = SomeClass.x % SomeClass.y
            obj = SomeClass(x=x, y=y)

        eq_(compiler.process(expr)(obj), expected)

    def test_null_propagation(self):
        User = self.classes.User

        eval_eq(
            (User.name == "foo") == (User.id == 1),
            testcases=[
                (User(id=1, name="foo"), True),
                (User(id=2, name="foo"), False),
                (User(id=1, name="bar"), False),
                (User(id=2, name="bar"), True),
                (User(id=None, name="foo"), None),
                (User(id=None, name=None), None),
                (None, None),
            ],
        )

    def test_hybrids(self, registry):
        @registry.mapped
        class SomeClass:
            __tablename__ = "sc"
            id = Column(Integer, primary_key=True)
            data = Column(String)

            @hybrid_property
            def foo_data(self):
                return self.data + "_foo"

        eval_eq(
            SomeClass.foo_data == "somedata_foo",
            testcases=[
                (SomeClass(data="somedata"), True),
                (SomeClass(data="otherdata"), False),
                (SomeClass(data=None), None),
            ],
        )

    def test_custom_op_no_impl(self):
        """test #3162"""

        User = self.classes.User
        with expect_raises_message(
            evaluator.UnevaluatableError,
            r"Custom operator '\^\^' can't be evaluated in "
            "Python unless it specifies",
        ):
            compiler.process(User.name.op("^^")("bar"))

    def test_custom_op(self):
        """test #3162"""

        User = self.classes.User

        eval_eq(
            User.name.op("^^", python_impl=lambda a, b: a + "_foo_" + b)("bar")
            == "name_foo_bar",
            testcases=[
                (User(name="name"), True),
                (User(name="notname"), False),
            ],
        )

    @testing.combinations(
        (lambda User: User.id + 5, "id", 10, 15, None),
        (
            # note this one uses concat_op, not operator.add
            lambda User: User.name + " name",
            "name",
            "some value",
            "some value name",
            None,
        ),
        (
            lambda User: User.id + "name",
            "id",
            10,
            evaluator.UnevaluatableError,
            r"Cannot evaluate math operator \"add\" for "
            r"datatypes INTEGER, VARCHAR",
        ),
        (
            lambda User: User.json + 12,
            "json",
            {"foo": "bar"},
            evaluator.UnevaluatableError,
            r"Cannot evaluate math operator \"add\" for "
            r"datatypes LiberalJson\(\), INTEGER",
        ),
        (
            lambda User: User.json + {"bar": "bat"},
            "json",
            {"foo": "bar"},
            evaluator.UnevaluatableError,
            r"Cannot evaluate concatenate operator \"concat_op\" for "
            r"datatypes LiberalJson\(\), LiberalJson\(\)",
        ),
        (
            lambda User: User.json - 12,
            "json",
            {"foo": "bar"},
            evaluator.UnevaluatableError,
            r"Cannot evaluate math operator \"sub\" for "
            r"datatypes LiberalJson\(\), INTEGER",
        ),
        (
            lambda User: User.json - "foo",
            "json",
            {"foo": "bar"},
            evaluator.UnevaluatableError,
            r"Cannot evaluate math operator \"sub\" for "
            r"datatypes LiberalJson\(\), VARCHAR",
        ),
    )
    def test_math_op_type_exclusions(
        self, expr, attrname, initial_value, expected, message
    ):
        """test #8507"""

        User = self.classes.User

        expr = testing.resolve_lambda(expr, User=User)

        if expected is evaluator.UnevaluatableError:
            with expect_raises_message(evaluator.UnevaluatableError, message):
                compiler.process(expr)
        else:
            obj = User(**{attrname: initial_value})

            new_value = compiler.process(expr)(obj)
            eq_(new_value, expected)


class M2OEvaluateTest(fixtures.DeclarativeMappedTest):
    @classmethod
    def setup_classes(cls):
        Base = cls.DeclarativeBasic

        class Parent(Base):
            __tablename__ = "parent"
            id = Column(Integer, primary_key=True)

        class Child(Base):
            __tablename__ = "child"
            _id_parent = Column(
                "id_parent", Integer, ForeignKey(Parent.id), primary_key=True
            )
            name = Column(String(50), primary_key=True)
            parent = relationship(Parent)

    def test_delete_not_expired(self):
        Parent, Child = self.classes("Parent", "Child")

        session = fixture_session(expire_on_commit=False)

        p = Parent(id=1)
        session.add(p)
        session.commit()

        c = Child(name="foo", parent=p)
        session.add(c)
        session.commit()

        session.query(Child).filter(Child.parent == p).delete("evaluate")

        is_(inspect(c).deleted, True)

    def test_delete_expired(self):
        Parent, Child = self.classes("Parent", "Child")

        session = fixture_session()

        p = Parent(id=1)
        session.add(p)
        session.commit()

        c = Child(name="foo", parent=p)
        session.add(c)
        session.commit()

        session.query(Child).filter(Child.parent == p).delete("evaluate")

        # because it's expired
        is_(inspect(c).deleted, False)

        # but it's gone
        assert_raises(orm_exc.ObjectDeletedError, lambda: c.name)


class EvaluateAgainstDatabaseTest(fixtures.MappedTest):
    """run WHERE and SET expressions through ORM UPDATE with
    synchronize_session='evaluate', then compare the objects in the Session
    with the rows in the database, which are the reference.  #13793

    """

    __backend__ = True

    @classmethod
    def define_tables(cls, metadata):
        Table(
            "a",
            metadata,
            Column("id", Integer, primary_key=True, autoincrement=False),
            Column("x", Integer),
            Column("y", Integer),
            Column("data", String(10)),
            Column("result", Integer),
            Column("bresult", Boolean),
            Column("sresult", String(20)),
        )

    @classmethod
    def setup_classes(cls):
        class A(cls.Basic):
            pass

    @classmethod
    def setup_mappers(cls):
        cls.mapper_registry.map_imperatively(cls.classes.A, cls.tables.a)

    @classmethod
    def insert_data(cls, connection):
        connection.execute(
            cls.tables.a.insert(),
            [
                {"id": 1, "x": 7, "y": None, "data": "a"},
                {"id": 2, "x": None, "y": None, "data": None},
                {"id": 3, "x": -3, "y": 2, "data": "b"},
                {"id": 4, "x": 5, "y": 1, "data": "c"},
                {"id": 5, "x": 4, "y": -2, "data": None},
                {"id": 6, "x": None, "y": 5, "data": "d"},
                {"id": 7, "x": 3, "y": -2, "data": "e"},
            ],
        )

    def _assert_session_matches_database(self, *stmts):
        A = self.classes.A

        sess = fixture_session()
        objects = sess.scalars(select(A).order_by(A.id)).all()

        for stmt in stmts:
            sess.execute(
                stmt, execution_options={"synchronize_session": "evaluate"}
            )

        cols = ("result", "bresult", "sresult")

        # read from __dict__ so that nothing is refreshed from the database
        in_session = [
            (obj.id,) + tuple(obj.__dict__[col] for col in cols)
            for obj in objects
        ]
        in_database = [
            tuple(row)
            for row in sess.execute(
                select(A.id, A.result, A.bresult, A.sresult).order_by(A.id)
            )
        ]
        eq_(in_session, in_database)

    @testing.combinations(
        ("eq", lambda A: A.x == 5),
        ("ne", lambda A: A.x != 5),
        ("lt_col", lambda A: A.x < A.y),
        ("ge", lambda A: A.x >= 4),
        ("is_null", lambda A: A.x == None),  # noqa: E711
        ("is_not_null", lambda A: A.x != None),  # noqa: E711
        ("and", lambda A: and_(A.y == 1, A.x == 5)),
        ("and_gt", lambda A: and_(A.x > 0, A.y > 0)),
        ("not_and", lambda A: not_(and_(A.y == 1, A.x == 5))),
        ("or", lambda A: or_(A.y == 1, A.x == 5)),
        ("or_gt", lambda A: or_(A.x > 4, A.y > 4)),
        ("not_or", lambda A: not_(or_(A.y == 1, A.x == 5))),
        ("in", lambda A: A.x.in_([5, 7])),
        ("not_in", lambda A: A.x.not_in([5, 7])),
        ("in_w_null", lambda A: A.x.in_([2, None])),
        ("not_in_w_null", lambda A: A.x.not_in([2, None])),
        ("in_w_null_match", lambda A: A.x.in_([5, None])),
        ("not_in_w_null_match", lambda A: A.x.not_in([5, None])),
        ("in_empty", lambda A: A.y.in_([])),
        ("not_in_empty", lambda A: A.y.not_in([])),
        ("not_and_in_empty", lambda A: not_(and_(A.x > 0, A.y.in_([])))),
        (
            "tuple_in",
            lambda A: tuple_(A.x, A.y).in_([(5, 1), (7, 3)]),
            testing.requires.tuple_in,
        ),
        (
            "tuple_not_in",
            lambda A: tuple_(A.x, A.y).not_in([(5, 1)]),
            testing.requires.tuple_in,
        ),
        (
            "tuple_not_in_two",
            lambda A: tuple_(A.x, A.y).not_in([(5, 1), (7, 3)]),
            testing.requires.tuple_in,
        ),
        (
            "tuple_in_empty",
            lambda A: tuple_(A.x, A.y).in_([]),
            testing.requires.tuple_in_w_empty,
        ),
        (
            "tuple_not_in_empty",
            lambda A: tuple_(A.x, A.y).not_in([]),
            testing.requires.tuple_in_w_empty,
        ),
        (
            "tuple_eq",
            lambda A: tuple_(A.x, A.y) == (5, 1),
            testing.requires.tuple_in,
            testing.skip_if("oracle"),
        ),
        (
            "tuple_ne",
            lambda A: tuple_(A.x, A.y) != (7, 3),
            testing.requires.tuple_in,
            testing.skip_if("oracle"),
        ),
        (
            "tuple_lt",
            lambda A: tuple_(A.x, A.y) < (5, 2),
            testing.requires.tuple_in,
            testing.skip_if("oracle"),
        ),
        (
            "tuple_ge",
            lambda A: tuple_(A.x, A.y) >= (4, -2),
            testing.requires.tuple_in,
            testing.skip_if("oracle"),
        ),
        ("mod", lambda A: A.x % 2 == 1),
        ("mod_neg_divisor", lambda A: A.x % -2 == 1),
        ("add", lambda A: A.x + A.y > 0),
        ("mul", lambda A: A.x * A.y == -6),
        ("sub", lambda A: A.x - A.y == 4),
        ("str_eq", lambda A: A.data == "b"),
        ("str_ne", lambda A: A.data != "b"),
        argnames="crit",
        id_="ia",
    )
    def test_where(self, crit):
        """objects that the evaluator sees as matching the WHERE criteria
        are those whose rows the database updated, for both the criteria
        and its negation

        """
        A = self.classes.A
        crit = testing.resolve_lambda(crit, A=A)

        self._assert_session_matches_database(
            update(A).values(result=0),
            update(A).where(crit).values(result=1),
            update(A).where(not_(crit)).values(result=2),
        )

    @testing.combinations(
        ("add", lambda A: A.x + A.y),
        ("sub", lambda A: A.x - A.y),
        ("mul", lambda A: A.x * 3),
        ("add_sub", lambda A: A.x + 10 - A.y),
        ("mod", lambda A: A.x % 2),
        ("mod_neg_divisor", lambda A: A.x % -2),
        (
            "mod_cols",
            lambda A: A.x % A.y,
            testing.requires.mod_operator_wo_bound_parameters,
        ),
        (
            "mod_cols_reverse",
            lambda A: A.y % A.x,
            testing.requires.mod_operator_wo_bound_parameters,
        ),
        argnames="expr",
        id_="ia",
    )
    def test_set_numeric(self, expr):
        A = self.classes.A
        expr = testing.resolve_lambda(expr, A=A)

        self._assert_session_matches_database(update(A).values(result=expr))

    @testing.combinations(
        ("and", lambda A: and_(A.y == 1, A.x == 5)),
        ("or", lambda A: or_(A.y == 1, A.x == 5)),
        ("not", lambda A: not_(A.x > 4)),
        ("in_w_null", lambda A: A.x.in_([1, None])),
        ("not_in_w_null", lambda A: A.x.not_in([1, None])),
        ("in_empty", lambda A: A.y.in_([])),
        ("not_in_empty", lambda A: A.y.not_in([])),
        (
            "tuple_in",
            lambda A: tuple_(A.x, A.y).in_([(5, 1)]),
            testing.requires.tuple_in,
        ),
        (
            "tuple_not_in",
            lambda A: tuple_(A.x, A.y).not_in([(5, 1)]),
            testing.requires.tuple_in,
        ),
        argnames="expr",
        id_="ia",
    )
    @testing.requires.boolean_col_expressions
    def test_set_boolean(self, expr):
        A = self.classes.A
        expr = testing.resolve_lambda(expr, A=A)

        self._assert_session_matches_database(update(A).values(bresult=expr))

    @testing.combinations(
        ("concat", lambda A: A.data + "_x"),
        ("concat_cols", lambda A: A.data + A.data),
        argnames="expr",
        id_="ia",
    )
    @testing.skip_if("oracle", "Oracle concatenation ignores NULL")
    def test_set_string(self, expr):
        A = self.classes.A
        expr = testing.resolve_lambda(expr, A=A)

        self._assert_session_matches_database(update(A).values(sresult=expr))
