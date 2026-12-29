import contextlib
import dataclasses
from dataclasses import InitVar
import inspect as pyinspect
from itertools import product
import sys
from typing import Annotated
from typing import Any
from typing import ClassVar
from typing import Dict
from typing import Generic
from typing import List
from typing import Optional
from typing import Set
from typing import Type
from typing import TypeVar
from unittest import mock

from sqlalchemy import BigInteger
from sqlalchemy import Column
from sqlalchemy import ColumnDefault
from sqlalchemy import event
from sqlalchemy import exc
from sqlalchemy import ForeignKey
from sqlalchemy import func
from sqlalchemy import inspect
from sqlalchemy import Integer
from sqlalchemy import JSON
from sqlalchemy import select
from sqlalchemy import Sequence
from sqlalchemy import String
from sqlalchemy import Table
from sqlalchemy import testing
from sqlalchemy import util
from sqlalchemy.ext.associationproxy import association_proxy
from sqlalchemy.ext.orderinglist import ordering_list
from sqlalchemy.ext.orderinglist import OrderingList
from sqlalchemy.orm import attribute_keyed_dict
from sqlalchemy.orm import column_keyed_dict
from sqlalchemy.orm import column_property
from sqlalchemy.orm import composite
from sqlalchemy.orm import DeclarativeBase
from sqlalchemy.orm import declared_attr
from sqlalchemy.orm import deferred
from sqlalchemy.orm import DynamicMapped
from sqlalchemy.orm import interfaces
from sqlalchemy.orm import Mapped
from sqlalchemy.orm import mapped_as_dataclass
from sqlalchemy.orm import mapped_column
from sqlalchemy.orm import MappedAsDataclass
from sqlalchemy.orm import MappedColumn
from sqlalchemy.orm import orm_insert_sentinel
from sqlalchemy.orm import query_expression
from sqlalchemy.orm import registry
from sqlalchemy.orm import registry as _RegistryType
from sqlalchemy.orm import relationship
from sqlalchemy.orm import Session
from sqlalchemy.orm import synonym
from sqlalchemy.orm import unmapped_dataclass
from sqlalchemy.orm import WriteOnlyMapped
from sqlalchemy.orm.attributes import LoaderCallableStatus
from sqlalchemy.orm.base import _DeclarativeMapped
from sqlalchemy.orm.base import _is_mapped_class
from sqlalchemy.sql.base import _NoArg
from sqlalchemy.testing import AssertsCompiledSQL
from sqlalchemy.testing import eq_
from sqlalchemy.testing import eq_regex
from sqlalchemy.testing import expect_deprecated
from sqlalchemy.testing import expect_raises
from sqlalchemy.testing import expect_raises_message
from sqlalchemy.testing import expect_warnings
from sqlalchemy.testing import fixtures
from sqlalchemy.testing import is_
from sqlalchemy.testing import is_false
from sqlalchemy.testing import is_true
from sqlalchemy.testing import ne_
from sqlalchemy.testing import Variation
from sqlalchemy.util.typing import de_stringify_annotation


class DCTransformsTest(AssertsCompiledSQL, fixtures.TestBase):
    @testing.fixture(params=["(MAD, DB)", "(DB, MAD)"])
    def dc_decl_base(self, request, metadata):
        _md = metadata

        if request.param == "(MAD, DB)":

            class Base(MappedAsDataclass, DeclarativeBase):
                _mad_before = True
                metadata = _md
                type_annotation_map = {
                    str: String().with_variant(
                        String(50), "mysql", "mariadb", "oracle"
                    )
                }

        else:
            # test #8665 by reversing the order of the classes
            class Base(DeclarativeBase, MappedAsDataclass):
                _mad_before = False
                metadata = _md
                type_annotation_map = {
                    str: String().with_variant(
                        String(50), "mysql", "mariadb", "oracle"
                    )
                }

        yield Base
        Base.registry.dispose()

    def test_basic_constructor_repr_base_cls(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            x: Mapped[Optional[int]] = mapped_column(default=None)

            bs: Mapped[List["B"]] = relationship(  # noqa: F821
                default_factory=list
            )

        class B(dc_decl_base):
            __tablename__ = "b"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]
            a_id: Mapped[Optional[int]] = mapped_column(
                ForeignKey("a.id"), init=False
            )
            x: Mapped[Optional[int]] = mapped_column(default=None)

        A.__qualname__ = "some_module.A"
        B.__qualname__ = "some_module.B"

        eq_(
            pyinspect.getfullargspec(A.__init__),
            pyinspect.FullArgSpec(
                args=["self", "data", "x", "bs"],
                varargs=None,
                varkw=None,
                defaults=(LoaderCallableStatus.DONT_SET, mock.ANY),
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )
        eq_(
            pyinspect.getfullargspec(B.__init__),
            pyinspect.FullArgSpec(
                args=["self", "data", "x"],
                varargs=None,
                varkw=None,
                defaults=(LoaderCallableStatus.DONT_SET,),
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )

        use_future_mode = False
        # anno only: use_future_mode = True

        # new docstrings change as of #12168 (adds DONT_SET as default value)
        # and #13021 (maintains Mapped[type] as the type when dataclass is
        # created)
        if use_future_mode:
            eq_regex(
                A.__doc__,
                r"A\(data: 'Mapped\[str\]', "
                r"x: 'Mapped"
                r"\[(?:Optional\[int\]|int \| None)\]' = "
                r"<LoaderCallableStatus.DONT_SET: 5>, "
                r"bs: \"Mapped"
                r"\[List\['B'\]\]\" = "
                r"<LoaderCallableStatus.DONT_SET: 5>\)",
            )
            eq_regex(
                B.__doc__,
                r"B\(data: 'Mapped\[str\]', "
                r"x: 'Mapped"
                r"\[(?:Optional\[int\]|int \| None)\]' = "
                r"<LoaderCallableStatus.DONT_SET: 5>\)",
            )
        else:
            eq_regex(
                A.__doc__,
                r"A\(data: sqlalchemy.orm.base.Mapped\[str\], "
                r"x: sqlalchemy.orm.base.Mapped"
                r"\[(?:typing.Optional\[int\]|int \| None)\] = "
                r"<LoaderCallableStatus.DONT_SET: 5>, "
                r"bs: sqlalchemy.orm.base.Mapped"
                r"\[typing.List\[ForwardRef\('B'\)\]\] = "
                r"<LoaderCallableStatus.DONT_SET: 5>\)",
            )
            eq_regex(
                B.__doc__,
                r"B\(data: sqlalchemy.orm.base.Mapped\[str\], "
                r"x: sqlalchemy.orm.base.Mapped"
                r"\[(?:typing.Optional\[int\]|int \| None)\] = "
                r"<LoaderCallableStatus.DONT_SET: 5>\)",
            )

        a2 = A("10", x=5, bs=[B("data1"), B("data2", x=12)])
        eq_(
            repr(a2),
            "some_module.A(id=None, data='10', x=5, "
            "bs=[some_module.B(id=None, data='data1', a_id=None, x=None), "
            "some_module.B(id=None, data='data2', a_id=None, x=12)])",
        )

        a3 = A("data")
        eq_(repr(a3), "some_module.A(id=None, data='data', x=None, bs=[])")

    # TODO: get this test to work with future anno mode as well
    # anno only: @testing.exclusions.closed("doesn't work for future annotations mode yet")  # noqa: E501
    def test_generic_class(self):
        """further test for #8665"""

        T_Value = TypeVar("T_Value")

        class SomeBaseClass(DeclarativeBase):
            pass

        class GenericSetting(
            MappedAsDataclass, SomeBaseClass, Generic[T_Value]
        ):
            __tablename__ = "xx"

            id: Mapped[int] = mapped_column(
                Integer, primary_key=True, init=False
            )

            key: Mapped[str] = mapped_column(String, init=True)

            value: Mapped[T_Value] = mapped_column(
                JSON, init=True, default_factory=lambda: {}
            )

        new_instance: GenericSetting[Dict[str, Any]] = (  # noqa: F841
            GenericSetting(key="x", value={"foo": "bar"})
        )

    def test_no_anno_doesnt_go_into_dc(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        class User(dc_decl_base):
            __tablename__: ClassVar[Optional[str]] = "user"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            username: Mapped[str]
            password: Mapped[str]
            addresses: Mapped[List["Address"]] = relationship(  # noqa: F821
                default_factory=list
            )

        class Address(dc_decl_base):
            __tablename__: ClassVar[Optional[str]] = "address"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)

            # should not be in the dataclass constructor
            user_id = mapped_column(ForeignKey(User.id))

            email_address: Mapped[str]

        a1 = Address("email@address")
        eq_(a1.email_address, "email@address")

    def test_warn_on_non_dc_mixin(self):
        class _BaseMixin:
            create_user: Mapped[int] = mapped_column()
            update_user: Mapped[Optional[int]] = mapped_column(
                default=None, init=False
            )

        class Base(DeclarativeBase, MappedAsDataclass, _BaseMixin):
            pass

        class SubMixin:
            foo: Mapped[str]
            bar: Mapped[str] = mapped_column()

        with testing.expect_raises_message(
            exc.InvalidRequestError,
            r"When transforming .* to a dataclass, attribute\(s\) "
            r"'foo', 'bar' originates from superclass .*SubMixin",
        ):

            class User(SubMixin, Base):
                __tablename__ = "sys_user"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                username: Mapped[str] = mapped_column(String)
                password: Mapped[str] = mapped_column(String)

    def test_basic_constructor_repr_cls_decorator(
        self, registry: _RegistryType
    ):
        @registry.mapped_as_dataclass()
        class A:
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            x: Mapped[Optional[int]] = mapped_column(default=None)

            bs: Mapped[List["B"]] = relationship(  # noqa: F821
                default_factory=list
            )

        @registry.mapped_as_dataclass()
        class B:
            __tablename__ = "b"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            a_id = mapped_column(ForeignKey("a.id"), init=False)
            data: Mapped[str]
            x: Mapped[Optional[int]] = mapped_column(default=None)

        A.__qualname__ = "some_module.A"
        B.__qualname__ = "some_module.B"

        eq_(
            pyinspect.getfullargspec(A.__init__),
            pyinspect.FullArgSpec(
                args=["self", "data", "x", "bs"],
                varargs=None,
                varkw=None,
                defaults=(LoaderCallableStatus.DONT_SET, mock.ANY),
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )
        eq_(
            pyinspect.getfullargspec(B.__init__),
            pyinspect.FullArgSpec(
                args=["self", "data", "x"],
                varargs=None,
                varkw=None,
                defaults=(LoaderCallableStatus.DONT_SET,),
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )

        a2 = A("10", x=5, bs=[B("data1"), B("data2", x=12)])

        # note a_id isn't included because it wasn't annotated
        eq_(
            repr(a2),
            "some_module.A(id=None, data='10', x=5, "
            "bs=[some_module.B(id=None, data='data1', x=None), "
            "some_module.B(id=None, data='data2', x=12)])",
        )

        a3 = A("data")
        eq_(repr(a3), "some_module.A(id=None, data='data', x=None, bs=[])")

    # TODO: get this test to work with future anno mode as well
    # anno only: @testing.exclusions.closed("doesn't work for future annotations mode yet")  # noqa: E501
    @testing.variation("dc_type", ["fn_decorator", "decorator", "superclass"])
    def test_dataclass_fn(self, dc_type: Variation):
        annotations = {}

        def dc_callable(kls, **kw) -> Type[Any]:
            annotations[kls] = kls.__annotations__
            return dataclasses.dataclass(kls, **kw)  # type: ignore

        if dc_type.fn_decorator:
            reg = registry()

            @mapped_as_dataclass(reg, dataclass_callable=dc_callable)
            class MappedClass:
                __tablename__ = "mapped_class"

                id: Mapped[int] = mapped_column(primary_key=True)
                name: Mapped[str]

            eq_(
                annotations,
                {MappedClass: {"id": Mapped[int], "name": Mapped[str]}},
            )

        elif dc_type.decorator:
            reg = registry()

            @reg.mapped_as_dataclass(dataclass_callable=dc_callable)
            class MappedClass:
                __tablename__ = "mapped_class"

                id: Mapped[int] = mapped_column(primary_key=True)
                name: Mapped[str]

            eq_(
                annotations,
                {MappedClass: {"id": Mapped[int], "name": Mapped[str]}},
            )

        elif dc_type.superclass:

            class Base(DeclarativeBase):
                pass

            class Mixin(MappedAsDataclass, dataclass_callable=dc_callable):
                id: Mapped[int] = mapped_column(primary_key=True)

            class MappedClass(Mixin, Base):
                __tablename__ = "mapped_class"
                name: Mapped[str]

            eq_(
                annotations,
                {
                    Mixin: {"id": Mapped[int]},
                    MappedClass: {"id": Mapped[int], "name": Mapped[str]},
                },
            )
        else:
            dc_type.fail()

    def test_default_fn(self, dc_decl_base: Type[MappedAsDataclass]):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column(default="d1")
            data2: Mapped[str] = mapped_column(default_factory=lambda: "d2")

        a1 = A()
        eq_(a1.data, "d1")
        eq_(a1.data2, "d2")

    def test_default_factory_vs_collection_class(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        # this is currently the error raised by dataclasses.  We can instead
        # do this validation ourselves, but overall I don't know that we
        # can hit every validation and rule that's in dataclasses
        with expect_raises_message(
            ValueError, "cannot specify both default and default_factory"
        ):

            class A(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                data: Mapped[str] = mapped_column(
                    default="d1", default_factory=lambda: "d2"
                )

    def test_combine_args_from_pep593(self, decl_base: Type[DeclarativeBase]):
        """test that we can set up column-level defaults separate from
        dataclass defaults with a pep593 setup; however the dataclass
        defaults need to override the insert_defaults so that they
        take place on INSERT

        """

        # anno only: global intpk, str30, s_str30, user_fk

        intpk = Annotated[int, mapped_column(primary_key=True)]
        str30 = Annotated[
            str, mapped_column(String(30), insert_default=func.foo())
        ]
        s_str30 = Annotated[
            str,
            mapped_column(String(30), server_default="some server default"),
        ]
        user_fk = Annotated[int, mapped_column(ForeignKey("user_account.id"))]

        class User(MappedAsDataclass, decl_base):
            __tablename__ = "user_account"

            # we need this case for dataclasses that can't derive things
            # from Annotated yet at the typing level
            id: Mapped[intpk] = mapped_column(init=False)
            name_plain: Mapped[str30] = mapped_column()
            name_no_init: Mapped[str30] = mapped_column(init=False)
            name_none: Mapped[Optional[str30]] = mapped_column(default=None)
            name_insert_none: Mapped[Optional[str30]] = mapped_column(
                insert_default=None, init=False
            )
            name: Mapped[str30] = mapped_column(default="hi")
            name_insert: Mapped[str30] = mapped_column(
                insert_default="hi", init=False
            )
            name2: Mapped[s_str30] = mapped_column(default="there")
            name2_insert: Mapped[s_str30] = mapped_column(
                insert_default="there", init=False
            )
            addresses: Mapped[List["Address"]] = relationship(  # noqa: F821
                back_populates="user", default_factory=list
            )

        class Address(MappedAsDataclass, decl_base):
            __tablename__ = "address"

            id: Mapped[intpk] = mapped_column(init=False)
            email_address: Mapped[str]
            user_id: Mapped[user_fk] = mapped_column(init=False)
            user: Mapped[Optional["User"]] = relationship(
                back_populates="addresses", default=None
            )

        is_true(User.__table__.c.id.primary_key)

        # the default from the Annotated overrides mapped_cols that have
        # nothing for default or insert default
        is_true(User.__table__.c.name_plain.default.arg.compare(func.foo()))
        is_true(User.__table__.c.name_no_init.default.arg.compare(func.foo()))

        # mapped cols that have None for default or insert default, that
        # default overrides
        is_true(User.__table__.c.name_none.default is None)
        is_true(User.__table__.c.name_insert_none.default is None)

        # mapped cols that have a value for default or insert default, that
        # default overrides
        is_true(User.__table__.c.name.default.arg == "hi")
        is_true(User.__table__.c.name2.default.arg == "there")
        is_true(User.__table__.c.name_insert.default.arg == "hi")
        is_true(User.__table__.c.name2_insert.default.arg == "there")

        eq_(User.__table__.c.name2.server_default.arg, "some server default")

        is_true(Address.__table__.c.user_id.references(User.__table__.c.id))
        u1 = User(name_plain="name")
        eq_(u1.name_none, None)
        eq_(u1.name_insert_none, None)
        eq_(u1.name, "hi")
        eq_(u1.name2, "there")
        eq_(u1.name_insert, None)
        eq_(u1.name2_insert, None)

    def test_inheritance(self, dc_decl_base: Type[MappedAsDataclass]):
        class Person(dc_decl_base):
            __tablename__ = "person"
            person_id: Mapped[int] = mapped_column(
                primary_key=True, init=False
            )
            name: Mapped[str]
            type: Mapped[str] = mapped_column(init=False)

            __mapper_args__ = {"polymorphic_on": type}

        class Engineer(Person):
            __tablename__ = "engineer"

            person_id: Mapped[int] = mapped_column(
                ForeignKey("person.person_id"), primary_key=True, init=False
            )

            status: Mapped[str] = mapped_column(String(30))
            engineer_name: Mapped[str]
            primary_language: Mapped[str]
            __mapper_args__ = {"polymorphic_identity": "engineer"}

        e1 = Engineer("nm", "st", "en", "pl")
        eq_(e1.name, "nm")
        eq_(e1.status, "st")
        eq_(e1.engineer_name, "en")
        eq_(e1.primary_language, "pl")

    def test_non_mapped_fields_wo_mapped_or_dc(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: str
            ctrl_one: str = dataclasses.field()
            some_field: int = dataclasses.field(default=5)

        a1 = A("data", "ctrl_one", 5)
        eq_(
            dataclasses.asdict(a1),
            {
                "ctrl_one": "ctrl_one",
                "data": "data",
                "id": None,
                "some_field": 5,
            },
        )

    def test_non_mapped_fields_wo_mapped_or_dc_w_inherits(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: str
            ctrl_one: str = dataclasses.field()
            some_field: int = dataclasses.field(default=5)

        class B(A):
            b_data: Mapped[str] = mapped_column(default="bd")

        # ensure we didn't break dataclasses contract of removing Field
        # issue #8880
        eq_(A.__dict__["some_field"], 5)
        assert "ctrl_one" not in A.__dict__

        b1 = B(data="data", ctrl_one="ctrl_one", some_field=5, b_data="x")
        eq_(
            dataclasses.asdict(b1),
            {
                "ctrl_one": "ctrl_one",
                "data": "data",
                "id": None,
                "some_field": 5,
                "b_data": "x",
            },
        )

    def test_init_var(self, dc_decl_base: Type[MappedAsDataclass]):
        class User(dc_decl_base):
            __tablename__ = "user_account"

            id: Mapped[int] = mapped_column(init=False, primary_key=True)
            name: Mapped[str]

            password: InitVar[str]
            repeat_password: InitVar[str]

            password_hash: Mapped[str] = mapped_column(
                init=False, nullable=False
            )

            def __post_init__(self, password: str, repeat_password: str):
                if password != repeat_password:
                    raise ValueError("passwords do not match")

                self.password_hash = f"some hash... {password}"

        u1 = User(name="u1", password="p1", repeat_password="p1")
        eq_(u1.password_hash, "some hash... p1")
        self.assert_compile(
            select(User),
            "SELECT user_account.id, user_account.name, "
            "user_account.password_hash FROM user_account",
        )

    def test_integrated_dc(self, dc_decl_base: Type[MappedAsDataclass]):
        """We will be telling users "this is a dataclass that is also
        mapped". Therefore, they will want *any* kind of attribute to do what
        it would normally do in a dataclass, including normal types without any
        field and explicit use of dataclasses.field(). additionally, we'd like
        ``Mapped`` to mean "persist this attribute". So the absence of
        ``Mapped`` should also mean something too.

        """

        class A(dc_decl_base):
            __tablename__ = "a"

            ctrl_one: str = dataclasses.field()

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]
            some_field: int = dataclasses.field(default=5)

            some_none_field: Optional[str] = dataclasses.field(default=None)

            some_other_int_field: int = 10

        # some field is part of the constructor
        a1 = A("ctrlone", "datafield")
        eq_(
            dataclasses.asdict(a1),
            {
                "ctrl_one": "ctrlone",
                "data": "datafield",
                "id": None,
                "some_field": 5,
                "some_none_field": None,
                "some_other_int_field": 10,
            },
        )

        a2 = A(
            "ctrlone",
            "datafield",
            some_field=7,
            some_other_int_field=12,
            some_none_field="x",
        )
        eq_(
            dataclasses.asdict(a2),
            {
                "ctrl_one": "ctrlone",
                "data": "datafield",
                "id": None,
                "some_field": 7,
                "some_none_field": "x",
                "some_other_int_field": 12,
            },
        )

        # only Mapped[] is mapped
        self.assert_compile(select(A), "SELECT a.id, a.data FROM a")
        eq_(
            pyinspect.getfullargspec(A.__init__),
            pyinspect.FullArgSpec(
                args=[
                    "self",
                    "ctrl_one",
                    "data",
                    "some_field",
                    "some_none_field",
                    "some_other_int_field",
                ],
                varargs=None,
                varkw=None,
                defaults=(5, None, 10),
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )

    def test_dc_on_top_of_non_dc(self, decl_base: Type[DeclarativeBase]):
        class Person(decl_base):
            __tablename__ = "person"
            person_id: Mapped[int] = mapped_column(primary_key=True)
            name: Mapped[str]
            type: Mapped[str] = mapped_column()

            __mapper_args__ = {"polymorphic_on": type}

        class Engineer(MappedAsDataclass, Person):
            __tablename__ = "engineer"

            person_id: Mapped[int] = mapped_column(
                ForeignKey("person.person_id"), primary_key=True, init=False
            )

            status: Mapped[str] = mapped_column(String(30))
            engineer_name: Mapped[str]
            primary_language: Mapped[str]
            __mapper_args__ = {"polymorphic_identity": "engineer"}

        e1 = Engineer("st", "en", "pl")
        eq_(e1.status, "st")
        eq_(e1.engineer_name, "en")
        eq_(e1.primary_language, "pl")

        eq_(
            pyinspect.getfullargspec(Person.__init__),
            # the boring **kw __init__
            pyinspect.FullArgSpec(
                args=["self"],
                varargs=None,
                varkw="kwargs",
                defaults=None,
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )

        eq_(
            pyinspect.getfullargspec(Engineer.__init__),
            # the exciting dataclasses __init__
            pyinspect.FullArgSpec(
                args=["self", "status", "engineer_name", "primary_language"],
                varargs=None,
                varkw=None,
                defaults=None,
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )

    def test_compare(self, dc_decl_base: Type[MappedAsDataclass]):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, compare=False)
            data: Mapped[str]

        a1 = A(id=0, data="foo")
        a2 = A(id=1, data="foo")
        eq_(a1, a2)

    def test_kw_only_attribute(self, dc_decl_base: Type[MappedAsDataclass]):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True)
            data: Mapped[str] = mapped_column(kw_only=True)

        fas = pyinspect.getfullargspec(A.__init__)
        eq_(fas.args, ["self", "id"])
        eq_(fas.kwonlyargs, ["data"])

    @testing.combinations(True, False, argnames="unsafe_hash")
    def test_hash_attribute(
        self, dc_decl_base: Type[MappedAsDataclass], unsafe_hash
    ):
        class A(dc_decl_base, unsafe_hash=unsafe_hash):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, hash=False)
            data: Mapped[str] = mapped_column(hash=True)

        a = A(id=1, data="x")
        if not unsafe_hash or not dc_decl_base._mad_before:
            with expect_raises(TypeError):
                a_hash1 = hash(a)
        else:
            a_hash1 = hash(a)
            a.id = 41
            eq_(hash(a), a_hash1)
            a.data = "y"
            ne_(hash(a), a_hash1)

    def test_kw_only_dataclass_constant(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        class Mixin(MappedAsDataclass):
            a: Mapped[int] = mapped_column(primary_key=True)
            b: Mapped[int] = mapped_column(default=1)

        class Child(Mixin, dc_decl_base):
            __tablename__ = "child"

            _: dataclasses.KW_ONLY
            c: Mapped[int]

        c1 = Child(1, c=5)
        eq_(c1, Child(a=1, b=1, c=5))

    def test_mapped_column_overrides(self, dc_decl_base):
        """test #8688"""

        class TriggeringMixin(MappedAsDataclass):
            mixin_value: Mapped[int] = mapped_column(BigInteger)

        class NonTriggeringMixin(MappedAsDataclass):
            mixin_value: Mapped[int]

        class Foo(dc_decl_base, TriggeringMixin):
            __tablename__ = "foo"
            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            foo_value: Mapped[float] = mapped_column(default=78)

        class Bar(dc_decl_base, NonTriggeringMixin):
            __tablename__ = "bar"
            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            bar_value: Mapped[float] = mapped_column(default=78)

        f1 = Foo(mixin_value=5)
        eq_(f1.foo_value, 78)

        b1 = Bar(mixin_value=5)
        eq_(b1.bar_value, 78)

    def test_mixing_MappedAsDataclass_with_decorator_raises(self, registry):
        """test #9211"""

        class Mixin(MappedAsDataclass):
            id: Mapped[int] = mapped_column(primary_key=True, init=False)

        with expect_raises_message(
            exc.InvalidRequestError,
            "Class .*Foo.* is already a dataclass; ensure that "
            "base classes / decorator styles of establishing dataclasses "
            "are not being mixed. ",
        ):

            @mapped_as_dataclass(registry)
            class Foo(Mixin):
                bar_value: Mapped[float] = mapped_column(default=78)

    def test_MappedAsDataclass_table_provided(self, registry):
        """test #11973"""

        with expect_raises_message(
            exc.InvalidRequestError,
            "Class .*Foo.* already defines a '__table__'. "
            "ORM Annotated Dataclasses do not support a pre-existing "
            "'__table__' element",
        ):

            @registry.mapped_as_dataclass
            class Foo:
                __table__ = Table("foo", registry.metadata)
                foo: Mapped[float]

    def test_dataclass_exception_wrapped(self, dc_decl_base):
        with expect_raises_message(
            exc.InvalidRequestError,
            r"Python dataclasses error encountered when creating dataclass "
            r"for \'Foo\': .*Please refer to Python dataclasses.*",
        ) as ec:

            class Foo(dc_decl_base):
                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                foo_value: Mapped[float] = mapped_column(default=78)
                foo_no_value: Mapped[float] = mapped_column()
                __tablename__ = "foo"

        is_true(isinstance(ec.error.__cause__, TypeError))

    def test_dataclass_default(self, dc_decl_base):
        """test for #9879"""

        def c10():
            return 10

        def c20():
            return 20

        class A(dc_decl_base):
            __tablename__ = "a"
            id: Mapped[int] = mapped_column(primary_key=True)
            def_init: Mapped[int] = mapped_column(default=42)
            call_init: Mapped[int] = mapped_column(default_factory=c10)
            def_no_init: Mapped[int] = mapped_column(default=13, init=False)
            call_no_init: Mapped[int] = mapped_column(
                default_factory=c20, init=False
            )

        a = A(id=100)
        eq_(a.def_init, 42)
        eq_(a.call_init, 10)
        eq_(a.def_no_init, 13)
        eq_(a.call_no_init, 20)

        fields = {f.name: f for f in dataclasses.fields(A)}
        eq_(fields["def_init"].default, LoaderCallableStatus.DONT_SET)
        eq_(fields["call_init"].default_factory, c10)
        eq_(fields["def_no_init"].default, dataclasses.MISSING)
        ne_(fields["def_no_init"].default_factory, dataclasses.MISSING)
        eq_(fields["call_no_init"].default_factory, c20)

    def test_dataclass_default_callable(self, dc_decl_base):
        """test for #9936"""

        def cd():
            return 42

        with expect_deprecated(
            "Callable object passed to the ``default`` parameter for "
            "attribute 'value' in a ORM-mapped Dataclasses context is "
            "ambiguous, and this use will raise an error in a future "
            "release.  If this callable is intended to produce Core level ",
            "Callable object passed to the ``default`` parameter for "
            "attribute 'no_init' in a ORM-mapped Dataclasses context is "
            "ambiguous, and this use will raise an error in a future "
            "release.  If this callable is intended to produce Core level ",
        ):

            class A(dc_decl_base):
                __tablename__ = "a"
                id: Mapped[int] = mapped_column(primary_key=True)
                value: Mapped[int] = mapped_column(default=cd)
                no_init: Mapped[int] = mapped_column(default=cd, init=False)

        a = A(id=100)
        is_false("no_init" in a.__dict__)
        eq_(a.value, cd)
        eq_(a.no_init, None)

        fields = {f.name: f for f in dataclasses.fields(A)}
        eq_(fields["value"].default, cd)
        eq_(fields["no_init"].default, cd)

    def test_dataclass_metadata(self, dc_decl_base):
        class A(dc_decl_base):
            __tablename__ = "a"
            id: Mapped[int] = mapped_column(primary_key=True)
            value: Mapped[str] = mapped_column(
                dataclass_metadata={"meta_key": "meta_value"}
            )

        fields = {f.name: f for f in dataclasses.fields(A)}

        eq_(fields["id"].metadata, {})
        eq_(fields["value"].metadata, {"meta_key": "meta_value"})

    @testing.requires.python314
    def test_restore_annotations_langhelper(self):
        """robust tests for the annotation replace/restore feature under
        all pep-649 modes (absent, disabled, enabled)

        """

        class Thing:
            data: Mapped[int]
            x: str

        import annotationlib

        is_pep649 = (
            hasattr(Thing, "__annotate__") and Thing.__annotate__ is not None
        )

        def assert_pristine_annotations():
            if is_pep649:
                eq_(
                    annotationlib.get_annotations(Thing),
                    {"data": Mapped[int], "x": str},
                )
                eq_(
                    annotationlib.get_annotations(
                        Thing, format=annotationlib.Format.VALUE
                    ),
                    {"data": Mapped[int], "x": str},
                )
            else:
                # from __future__ import annotations is in effect
                eq_(
                    annotationlib.get_annotations(Thing),
                    {"data": "Mapped[int]", "x": "str"},
                )
                # in __future__ annotations (which means, *past* annotations
                # mode), Format.VALUE is not effective; you're getting your
                # strings back
                eq_(
                    annotationlib.get_annotations(
                        Thing, format=annotationlib.Format.VALUE
                    ),
                    {"data": "Mapped[int]", "x": "str"},
                )

            eq_(
                annotationlib.get_annotations(
                    Thing, format=annotationlib.Format.STRING
                ),
                {"data": "Mapped[int]", "x": "str"},
            )

        assert_pristine_annotations()

        restore = util.restore_annotations(
            Thing, {"data": float, "x": str, "y": int}
        )

        eq_(
            annotationlib.get_annotations(Thing),
            {"data": float, "x": str, "y": int},
        )

        restore()

        assert_pristine_annotations()

    @testing.requires.python314
    def test_apply_dc_deferred_annotations(self, dc_decl_base):
        """test for #12952"""

        class Message(dc_decl_base):
            __tablename__ = "message"

            id: Mapped[int] = mapped_column(primary_key=True)
            content: Mapped[str]
            user_id: Mapped[int] = mapped_column(ForeignKey("user.id"))

            # annotation is unquoted and refers to nonexistent class (and if
            # this is test_dc_transforms.py, __future__ annotations is not
            # turned on), so would be rejected by any python interpreter < 3.14
            # up front.  with python 3.14, the dataclass scan takes place
            # and has to fetch the annotations using get_annotations()
            # so that refs are turned into FwdRef without being resolved
            user: Mapped[UnavailableUser] = relationship(  # type: ignore  # noqa
                back_populates="messages"
            )

        # The key assertion: Message should be a dataclass
        is_true(dataclasses.is_dataclass(Message))

        # Verify the dataclass has proper __init__ signature
        sig = pyinspect.signature(Message.__init__)
        is_true("id" in sig.parameters)
        is_true("content" in sig.parameters)
        is_true("user_id" in sig.parameters)
        is_true("user" in sig.parameters)

        expect_fail = True
        # anno only: expect_fail = False

        # annotations are restored exactly
        if expect_fail:
            # so in in pure pep649 mode the NameError raises again
            with expect_raises_message(
                NameError, "'UnavailableUser' is not defined"
            ):
                Message.__annotations__
        else:
            # in __future__ annotations mode, we get strings
            eq_(
                Message.__annotations__,
                {
                    "id": "Mapped[int]",
                    "content": "Mapped[str]",
                    "user_id": "Mapped[int]",
                    "user": "Mapped[UnavailableUser]",
                },
            )


class RelationshipDefaultFactoryTest(fixtures.TestBase):

    @testing.variation("collection_type", ["list", "set", "list_set_mismatch"])
    def test_no_funny_business(
        self,
        dc_decl_base: Type[MappedAsDataclass],
        collection_type: testing.Variation,
    ):
        if collection_type.list:
            expected = "list"
        else:
            expected = "set"

        with expect_raises_message(
            exc.ArgumentError,
            f"For relationship A.bs using dataclass options, "
            f"default_factory must be exactly <class '{expected}'>",
        ):

            class A(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)

                if collection_type.list:
                    bs: Mapped[List["B"]] = relationship(  # noqa: F821
                        default_factory=lambda: [B(data="hi")]  # noqa: F821
                    )
                elif collection_type.set:
                    bs: Mapped[Set["B"]] = relationship(  # noqa: F821
                        default_factory=lambda: {B(data="hi")}  # noqa: F821
                    )
                elif collection_type.list_set_mismatch:
                    bs: Mapped[Set["B"]] = relationship(  # noqa: F821
                        default_factory=list
                    )
                else:
                    collection_type.fail()

    @testing.variation(
        "collection_type",
        [
            "keyed_dict_list",
            "keyed_dict_separate_class",
            "list_subclass_set",
            "ordering_list_set",
            "ordering_list_separate_function",
        ],
    )
    def test_no_funny_business_custom_collection(
        self,
        dc_decl_base: Type[MappedAsDataclass],
        collection_type: testing.Variation,
    ):
        """test #13718"""

        class MyList(list):
            pass

        if (
            collection_type.keyed_dict_list
            or collection_type.keyed_dict_separate_class
        ):
            expected = (
                r"<class 'sqlalchemy.orm.mapped_collection.*_MKeyfuncMapped'>"
                r" or <class 'dict'>"
            )
        elif collection_type.list_subclass_set:
            expected = r"<class '.*MyList'> or <class 'list'>"
        elif (
            collection_type.ordering_list_set
            or collection_type.ordering_list_separate_function
        ):
            expected = r"<function ordering_list.* or <class 'list'>"
        else:
            collection_type.fail()

        with expect_raises_message(
            exc.ArgumentError,
            r"For relationship A.bs using dataclass options, "
            rf"default_factory must be exactly {expected}",
        ):

            class A(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)

                if collection_type.keyed_dict_list:
                    bs: Mapped[Dict[str, "B"]] = relationship(  # noqa: F821
                        collection_class=attribute_keyed_dict("data"),
                        default_factory=list,
                    )
                elif collection_type.keyed_dict_separate_class:
                    # each attribute_keyed_dict() call produces a new
                    # class, so the default_factory is not the exact
                    # collection class
                    bs: Mapped[Dict[str, "B"]] = relationship(  # noqa: F821
                        collection_class=attribute_keyed_dict("data"),
                        default_factory=attribute_keyed_dict("data"),
                    )
                elif collection_type.list_subclass_set:
                    bs: Mapped[List["B"]] = relationship(  # noqa: F821
                        collection_class=MyList, default_factory=set
                    )
                elif collection_type.ordering_list_set:
                    bs: Mapped[List["B"]] = relationship(  # noqa: F821
                        collection_class=ordering_list("position"),
                        default_factory=set,
                    )
                elif collection_type.ordering_list_separate_function:
                    # each ordering_list() call produces a new function,
                    # so the default_factory is not the exact
                    # collection class
                    bs: Mapped[List["B"]] = relationship(  # noqa: F821
                        collection_class=ordering_list("position"),
                        default_factory=ordering_list("position"),
                    )
                else:
                    collection_type.fail()

    @testing.variation("collection_type", ["write_only", "dynamic"])
    def test_no_funny_business_write_only(
        self,
        dc_decl_base: Type[MappedAsDataclass],
        collection_type: testing.Variation,
    ):
        """test #13227"""

        with expect_raises_message(
            exc.ArgumentError,
            "For relationship A.bs using dataclass options, "
            "default_factory must be exactly <class 'list'>",
        ):

            class A(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)

                if collection_type.write_only:
                    bs: WriteOnlyMapped["B"] = relationship(  # noqa: F821
                        default_factory=set
                    )
                elif collection_type.dynamic:
                    bs: DynamicMapped["B"] = relationship(  # noqa: F821
                        default_factory=set
                    )
                else:
                    collection_type.fail()

    @testing.variation("collection_type", ["write_only", "dynamic"])
    def test_write_only_default_factory(
        self, registry: _RegistryType, collection_type: testing.Variation
    ):
        """test #13227

        ``default_factory=list`` for a write only / dynamic relationship
        is accepted and leaves the collection empty, in the same way that
        ``default_factory=list`` works for a normal collection.

        """

        @mapped_as_dataclass(registry)
        class A:
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            if collection_type.write_only:
                bs: WriteOnlyMapped["B"] = relationship(  # noqa: F821
                    default_factory=list
                )
            elif collection_type.dynamic:
                bs: DynamicMapped["B"] = relationship(  # noqa: F821
                    default_factory=list
                )
            else:
                collection_type.fail()

        @mapped_as_dataclass(registry)
        class B:
            __tablename__ = "b"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            a_id: Mapped[int] = mapped_column(ForeignKey("a.id"), init=False)
            data: Mapped[str]

        registry.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            a1 = A("a1")
            a2 = A("a2", [B("b1"), B("b2")])

            sess.add_all([a1, a2])
            sess.commit()

            if collection_type.write_only:
                a1_bs = sess.scalars(a1.bs.select()).all()
                a2_bs = sess.scalars(a2.bs.select()).all()
            else:
                a1_bs = a1.bs.all()
                a2_bs = a2.bs.all()

            eq_(a1_bs, [])
            eq_([b.data for b in a2_bs], ["b1", "b2"])

    def test_one_to_one_example(self, dc_decl_base: Type[MappedAsDataclass]):
        """test example in the relationship docs will derive uselist=False
        correctly"""

        class Parent(dc_decl_base):
            __tablename__ = "parent"

            id: Mapped[int] = mapped_column(init=False, primary_key=True)
            child: Mapped["Child"] = relationship(  # noqa: F821
                back_populates="parent", default=None
            )

        class Child(dc_decl_base):
            __tablename__ = "child"

            id: Mapped[int] = mapped_column(init=False, primary_key=True)
            parent_id: Mapped[int] = mapped_column(
                ForeignKey("parent.id"), init=False
            )
            parent: Mapped["Parent"] = relationship(
                back_populates="child", default=None
            )

        c1 = Child()
        p1 = Parent(child=c1)
        is_(p1.child, c1)
        is_(c1.parent, p1)

        p2 = Parent()
        is_(p2.child, None)

    def test_replace_operation_works_w_history_etc(
        self, registry: _RegistryType
    ):
        @mapped_as_dataclass(registry)
        class A:
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            x: Mapped[Optional[int]] = mapped_column(default=None)

            bs: Mapped[List["B"]] = relationship(  # noqa: F821
                default_factory=list
            )

        @mapped_as_dataclass(registry)
        class B:
            __tablename__ = "b"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            a_id = mapped_column(ForeignKey("a.id"), init=False)
            data: Mapped[str]
            x: Mapped[Optional[int]] = mapped_column(default=None)

        registry.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            a1 = A("data", 10, [B("b1"), B("b2", x=5), B("b3")])
            sess.add(a1)
            sess.commit()

            a2 = dataclasses.replace(a1, x=12, bs=[B("b4")])

            assert a1 in sess
            assert not sess.is_modified(a1, include_collections=True)
            assert a2 not in sess
            eq_(inspect(a2).attrs.x.history, ([12], (), ()))
            sess.add(a2)
            sess.commit()

            eq_(sess.scalars(select(A.x).order_by(A.id)).all(), [10, 12])
            eq_(
                sess.scalars(select(B.data).order_by(B.id)).all(),
                ["b1", "b2", "b3", "b4"],
            )

    def test_post_init(self, registry: _RegistryType):
        @registry.mapped_as_dataclass
        class A:
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column(init=False)

            def __post_init__(self):
                self.data = "some data"

        a1 = A()
        eq_(a1.data, "some data")

    def test_no_field_args_w_new_style(self, registry: _RegistryType):
        with expect_raises_message(
            exc.InvalidRequestError,
            "SQLAlchemy mapped dataclasses can't consume mapping information",
        ):

            @registry.mapped_as_dataclass()
            class A:
                __tablename__ = "a"
                __sa_dataclass_metadata_key__ = "sa"

                account_id: int = dataclasses.field(
                    init=False,
                    metadata={"sa": Column(Integer, primary_key=True)},
                )

    def test_no_field_args_w_new_style_two(self, registry: _RegistryType):
        @dataclasses.dataclass
        class Base:
            pass

        with expect_raises_message(
            exc.InvalidRequestError,
            "SQLAlchemy mapped dataclasses can't consume mapping information",
        ):

            @registry.mapped_as_dataclass()
            class A(Base):
                __tablename__ = "a"
                __sa_dataclass_metadata_key__ = "sa"

                account_id: int = dataclasses.field(
                    init=False,
                    metadata={"sa": Column(Integer, primary_key=True)},
                )


class DataclassesForNonMappedClassesTest(fixtures.TestBase):
    """test for cases added in #9179 as well as #12854"""

    @testing.variation("target", ["base", "mixin", "abstract"])
    def test_unmapped_mixin_valid_dataclass(self, target: Variation):
        """test new capability as of #12854.  The MappedAsDataclass mixin
        creates the dataclass taking into account the mapped_column() and
        other objects with dataclass attributes

        """

        if target.abstract:

            class Base(DeclarativeBase):
                pass

            # A is only valid as a dataclass if the init=False parameters
            # are taken into account.  This class was not possible in 2.0
            # in this version, we go through the declarative process,
            # due to __abstract__ the class is not mapped, MappedAsDataclass
            # turns it into an unmapped dataclass
            class A(MappedAsDataclass, Base):
                __abstract__ = True

                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                data: Mapped[str]

                some_int: Mapped[int] = mapped_column(init=False, repr=False)

                x: Mapped[int | None] = mapped_column(default=7)

            class B(A):
                __tablename__ = "a"

        elif target.mixin:

            class Base(DeclarativeBase):
                pass

            # A is only valid as a dataclass if the init=False parameters
            # are taken into account.  This class was not possible in 2.0.
            # in this version, the class does not go through the declarative
            # process, MappedAsDataclass again turns it into an unmapped
            # dataclass
            class A(MappedAsDataclass):

                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                data: Mapped[str]

                some_int: Mapped[int] = mapped_column(init=False, repr=False)

                x: Mapped[int | None] = mapped_column(default=7)

            class B(Base, A):
                __tablename__ = "a"

        elif target.base:

            class A:
                pass

            # works on the base class too
            class Base(MappedAsDataclass, DeclarativeBase):
                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                data: Mapped[str]

                some_int: Mapped[int] = mapped_column(init=False, repr=False)

                x: Mapped[int | None] = mapped_column(default=7)

            class B(Base, A):
                __tablename__ = "a"

        else:
            target.fail()

        # mixin elements took effect as mapped columns
        is_(B.__table__.primary_key.columns[0], B.__table__.c.id)
        assert B.__table__.c.some_int.type._type_affinity is Integer

        eq_regex(
            repr(B(data="some data")), r".*B\(id=None, data='some data', x=7\)"
        )

    def test_base_is_dc(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: int

        class Child(Parent):
            __tablename__ = "child"
            b: Mapped[int] = mapped_column(primary_key=True)

        eq_regex(repr(Child(5, 6)), r".*\.Child\(a=5, b=6\)")

    def test_base_is_dc_plus_options(self):
        class Parent(MappedAsDataclass, DeclarativeBase, unsafe_hash=True):
            a: int

        class Child(Parent, repr=False):
            __tablename__ = "child"
            b: Mapped[int] = mapped_column(primary_key=True)

        c1 = Child(5, 6)
        eq_(hash(c1), hash(Child(5, 6)))

        # still reprs, because base has a repr, but b not included
        eq_regex(repr(c1), r".*\.Child\(a=5\)")

    def test_base_is_dc_init_var(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: InitVar[int]

        class Child(Parent):
            __tablename__ = "child"
            b: Mapped[int] = mapped_column(primary_key=True)

        c1 = Child(a=5, b=6)
        eq_regex(repr(c1), r".*\.Child\(b=6\)")

    def test_base_is_dc_field(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: int = dataclasses.field(default=10)

        class Child(Parent):
            __tablename__ = "child"
            b: Mapped[int] = mapped_column(primary_key=True, default=7)

        c1 = Child(a=5, b=6)
        eq_regex(repr(c1), r".*\.Child\(a=5, b=6\)")

        c1 = Child(b=6)
        eq_regex(repr(c1), r".*\.Child\(a=10, b=6\)")

        c1 = Child()
        eq_regex(repr(c1), r".*\.Child\(a=10, b=7\)")

    def test_abstract_and_base_is_dc(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: int

        class Mixin(Parent):
            __abstract__ = True
            b: int

        class Child(Mixin):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True)

        eq_regex(repr(Child(5, 6, 7)), r".*\.Child\(a=5, b=6, c=7\)")

    def test_abstract_and_base_is_dc_plus_options(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: int

        class Mixin(Parent, unsafe_hash=True):
            __abstract__ = True
            b: int

        class Child(Mixin, repr=False):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True)

        eq_(hash(Child(5, 6, 7)), hash(Child(5, 6, 7)))

        eq_regex(repr(Child(5, 6, 7)), r".*\.Child\(a=5, b=6\)")

    def test_abstract_and_base_is_dc_init_var(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: InitVar[int]

        class Mixin(Parent):
            __abstract__ = True
            b: InitVar[int]

        class Child(Mixin):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True)

        c1 = Child(a=5, b=6, c=7)
        eq_regex(repr(c1), r".*\.Child\(c=7\)")

    def test_abstract_and_base_is_dc_field(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: int = dataclasses.field(default=10)

        class Mixin(Parent):
            __abstract__ = True
            b: int = dataclasses.field(default=7)

        class Child(Mixin):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True, default=9)

        c1 = Child(b=6, c=7)
        eq_regex(repr(c1), r".*\.Child\(a=10, b=6, c=7\)")

        c1 = Child()
        eq_regex(repr(c1), r".*\.Child\(a=10, b=7, c=9\)")

    # TODO: get this test to work with future anno mode as well
    # anno only: @testing.exclusions.closed("doesn't work for future annotations mode yet")  # noqa: E501
    def test_abstract_is_dc(self):
        collected_annotations = {}

        def check_args(cls, **kw):
            collected_annotations[cls] = cls.__annotations__
            return dataclasses.dataclass(cls, **kw)

        class Parent(DeclarativeBase):
            a: int

        class Mixin(MappedAsDataclass, Parent, dataclass_callable=check_args):
            __abstract__ = True
            b: int

        class Child(Mixin):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True)

        eq_(
            collected_annotations,
            {Mixin: {"b": int}, Child: {"c": Mapped[int]}},
        )
        eq_regex(repr(Child(6, 7)), r".*\.Child\(b=6, c=7\)")

    # TODO: get this test to work with future anno mode as well
    # anno only: @testing.exclusions.closed("doesn't work for future annotations mode yet")  # noqa: E501
    @testing.variation("check_annotations", [True, False])
    def test_abstract_is_dc_w_mapped(self, check_annotations):
        if check_annotations:
            collected_annotations = {}

            def check_args(cls, **kw):
                collected_annotations[cls] = cls.__annotations__
                return dataclasses.dataclass(cls, **kw)

            class_kw = {"dataclass_callable": check_args}
        else:
            class_kw = {}

        class Parent(DeclarativeBase):
            a: int

        class Mixin(MappedAsDataclass, Parent, **class_kw):
            __abstract__ = True
            b: Mapped[int] = mapped_column()

        class Child(Mixin):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True)

        if check_annotations:
            # note: current dataclasses process adds Field() object to Child
            # based on attributes which include those from Mixin.  This means
            # the annotations of Child are also augmented while we do
            # dataclasses collection.
            eq_(
                collected_annotations,
                {
                    Mixin: {"b": Mapped[int]},
                    Child: {"b": Mapped[int], "c": Mapped[int]},
                },
            )
        eq_regex(repr(Child(6, 7)), r".*\.Child\(b=6, c=7\)")

    def test_mixin_and_base_is_dc(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: int

        @dataclasses.dataclass
        class Mixin:
            b: int

        class Child(Mixin, Parent):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True)

        eq_regex(repr(Child(5, 6, 7)), r".*\.Child\(a=5, b=6, c=7\)")

    def test_mixin_and_base_is_dc_init_var(self):
        class Parent(MappedAsDataclass, DeclarativeBase):
            a: InitVar[int]

        @dataclasses.dataclass
        class Mixin:
            b: InitVar[int]

        class Child(Mixin, Parent):
            __tablename__ = "child"
            c: Mapped[int] = mapped_column(primary_key=True)

        eq_regex(repr(Child(a=5, b=6, c=7)), r".*\.Child\(c=7\)")

    @testing.variation("decl_type", ["decorator", "mixin"])
    def test_non_dc_mixin_error(self, decl_type: Variation):
        class Mixin:
            create_user: Mapped[int] = mapped_column()
            update_user: Mapped[Optional[int]] = mapped_column(
                default=None, init=False
            )

        if decl_type.mixin:

            class Base(MappedAsDataclass, DeclarativeBase):
                pass

            bases = (Mixin, Base)
        elif decl_type.decorator:
            bases = (Mixin,)

        else:
            decl_type.fail()

        with testing.expect_raises_message(
            exc.InvalidRequestError,
            r"When transforming .* to a dataclass, attribute\(s\) "
            r"'create_user', 'update_user' originates from superclass .*Mixin",
        ):

            class User(*bases):
                __tablename__ = "sys_user"

                uid: Mapped[str] = mapped_column(
                    String(50),
                    init=False,
                    default_factory=lambda: "x",
                    primary_key=True,
                )
                username: Mapped[str] = mapped_column()
                email: Mapped[str] = mapped_column()

            if decl_type.decorator:
                reg = registry()
                User = mapped_as_dataclass(reg)(User)

    @testing.variation(
        "dataclass_scope",
        ["on_base", "on_mixin", "on_base_class"],
    )
    @testing.variation(
        "test_alternative_callable",
        [True, False],
    )
    def test_mixin_w_inheritance(
        self, dataclass_scope, test_alternative_callable
    ):
        """test #9226"""

        expected_annotations = {}

        if test_alternative_callable:
            collected_annotations = {}

            def check_args(cls, **kw):
                # de-stringify annotations to serve the cases
                # in test_tm_future_annotations_sync.py
                collected_annotations[cls] = {
                    k: de_stringify_annotation(
                        cls, v, __name__, locals(), include_generic=True
                    )
                    for k, v in getattr(cls, "__annotations__", {}).items()
                }
                return dataclasses.dataclass(cls, **kw)

            klass_kw = {"dataclass_callable": check_args}
        else:
            klass_kw = {}

        if dataclass_scope.on_base:

            class Base(MappedAsDataclass, DeclarativeBase, **klass_kw):
                pass

            expected_annotations[Base] = {}
        else:

            class Base(DeclarativeBase):
                pass

        if dataclass_scope.on_mixin:

            class Mixin(MappedAsDataclass, **klass_kw):
                @declared_attr.directive
                @classmethod
                def __tablename__(cls) -> str:
                    return cls.__name__.lower()

                @declared_attr.directive
                @classmethod
                def __mapper_args__(cls) -> Dict[str, Any]:
                    return {
                        "polymorphic_identity": cls.__name__,
                        "polymorphic_on": "polymorphic_type",
                    }

                @declared_attr
                @classmethod
                def polymorphic_type(cls) -> Mapped[str]:
                    return mapped_column(
                        String,
                        insert_default=cls.__name__,
                        init=False,
                    )

            expected_annotations[Mixin] = {}

            class Book(Mixin, Base, **klass_kw):
                id: Mapped[int] = mapped_column(
                    Integer,
                    primary_key=True,
                    init=False,
                )

        elif dataclass_scope.on_base_class:

            class Mixin:
                @declared_attr.directive
                @classmethod
                def __tablename__(cls) -> str:
                    return cls.__name__.lower()

                @declared_attr.directive
                @classmethod
                def __mapper_args__(cls) -> Dict[str, Any]:
                    return {
                        "polymorphic_identity": cls.__name__,
                        "polymorphic_on": "polymorphic_type",
                    }

            class Book(MappedAsDataclass, Mixin, Base, **klass_kw):
                polymorphic_type: Mapped[str] = mapped_column(
                    String,
                    insert_default="book",
                    init=False,
                )

                id: Mapped[int] = mapped_column(
                    Integer,
                    primary_key=True,
                    init=False,
                )

        else:

            class Mixin:
                @declared_attr.directive
                @classmethod
                def __tablename__(cls) -> str:
                    return cls.__name__.lower()

                @declared_attr.directive
                @classmethod
                def __mapper_args__(cls) -> Dict[str, Any]:
                    return {
                        "polymorphic_identity": cls.__name__,
                        "polymorphic_on": "polymorphic_type",
                    }

            class Book(Mixin, Base):
                polymorphic_type: Mapped[str] = mapped_column(
                    String,
                    insert_default="book",
                    init=False,
                )

                id: Mapped[int] = mapped_column(  # noqa: A001
                    Integer, primary_key=True
                )

        if MappedAsDataclass in Book.__mro__:
            expected_annotations[Book] = {
                "id": Mapped[int],
                "polymorphic_type": Mapped[str],
            }

        class Novel(Book):
            id: Mapped[int] = mapped_column(
                ForeignKey("book.id"),
                primary_key=True,
                init=False,
            )
            description: Mapped[Optional[str]]

        expected_annotations[Novel] = {
            "id": Mapped[int],
            "description": Mapped[Optional[str]],
        }

        if test_alternative_callable:
            eq_(collected_annotations, expected_annotations)

        # check that mixin worked
        eq_(inspect(Book).polymorphic_identity, "Book")
        eq_(inspect(Novel).polymorphic_identity, "Novel")

        n1 = Novel("the description")
        eq_(n1.description, "the description")

    @testing.variation(
        "test_alternative_callable",
        [True, False],
    )
    def test_unmapped_decorator(
        self, registry: _RegistryType, test_alternative_callable
    ):
        expected_annotations = {}

        dc_kw: dict[str, Any]

        if test_alternative_callable:
            collected_annotations = {}

            def check_args(cls, **kw):
                # de-stringify annotations to serve the cases
                # in test_tm_future_annotations_sync.py
                collected_annotations[cls] = {
                    k: de_stringify_annotation(
                        cls, v, __name__, locals(), include_generic=True
                    )
                    for k, v in getattr(cls, "__annotations__", {}).items()
                }
                return dataclasses.dataclass(cls, **kw)

            dc_kw = {"dataclass_callable": check_args}
        else:
            dc_kw = {}

        @unmapped_dataclass(**dc_kw)
        class Mixin:
            @declared_attr.directive
            @classmethod
            def __tablename__(cls) -> str:
                return cls.__name__.lower()

            @declared_attr.directive
            @classmethod
            def __mapper_args__(cls) -> Dict[str, Any]:
                return {
                    "polymorphic_identity": cls.__name__,
                    "polymorphic_on": "polymorphic_type",
                }

        @registry.mapped_as_dataclass(**dc_kw)
        class Book(Mixin):
            polymorphic_type: Mapped[str] = mapped_column(
                String,
                insert_default="book",
                init=False,
            )

            id: Mapped[int] = mapped_column(
                Integer,
                primary_key=True,
                init=False,
            )

        @registry.mapped_as_dataclass(**dc_kw)
        class Novel(Book):
            id: Mapped[int] = mapped_column(
                ForeignKey("book.id"),
                primary_key=True,
                init=False,
            )
            description: Mapped[Optional[str]]

        expected_annotations[Book] = {
            "id": Mapped[int],
            "polymorphic_type": Mapped[str],
        }
        expected_annotations[Novel] = {
            "id": Mapped[int],
            "description": Mapped[Optional[str]],
        }
        expected_annotations[Mixin] = {}

        if test_alternative_callable:
            eq_(collected_annotations, expected_annotations)

        # check that mixin worked
        eq_(inspect(Book).polymorphic_identity, "Book")
        eq_(inspect(Novel).polymorphic_identity, "Novel")

        n1 = Novel("the description")
        eq_(n1.description, "the description")

    @testing.fails_if(
        lambda: sys.version_info[0:3] == (3, 14, 1),
        reason="See cpython issue 142214",
    )
    def test_cpython_142214(self, dc_decl_base):
        """test for the cpython issue shown in issue #13021"""

        class User(dc_decl_base):
            __tablename__ = "user_account"

            id: Mapped[int] = mapped_column(init=False, primary_key=True)
            name: Mapped[str]

        class CreatedByMixin(MappedAsDataclass, kw_only=True):
            created_by_fk: Mapped[int] = mapped_column(
                ForeignKey("user_account.id"), init=False
            )

            @declared_attr
            @classmethod
            def created_by(cls) -> Mapped[User]:
                return relationship(foreign_keys=[cls.created_by_fk])

        class Item(CreatedByMixin, dc_decl_base, kw_only=True):
            __tablename__ = "item"

            id: Mapped[int] = mapped_column(init=False, primary_key=True)
            description: Mapped[str]

        class SpecialItem(Item, kw_only=True):
            __tablename__ = "special_item"

            id: Mapped[int] = mapped_column(
                ForeignKey("item.id"), init=False, primary_key=True
            )
            special_description: Mapped[str]

        special_item = SpecialItem(
            special_description="sd1",
            description="d1",
            created_by=User(name="u1"),
        )

        eq_(
            special_item,
            SpecialItem(
                special_description="sd1",
                description="d1",
                created_by=User(name="u1"),
            ),
        )

    @testing.variation(
        "levels",
        [
            "one",
            (
                "two",
                testing.fails_if(
                    lambda: sys.version_info[0:3] == (3, 14, 1),
                    reason="See cpython issue 142214",
                ),
            ),
        ],
    )
    @testing.variation("type_", ["mixin", "abstract"])
    @testing.variation("kwonly", [True, False])
    def test_declared_attr_relationships(
        self,
        dc_decl_base,
        kwonly: testing.Variation,
        levels: testing.Variation,
        type_: testing.Variation,
    ):
        """further tests related to #13021 where we need to support
        declared_attr on mixins"""

        if kwonly:
            dc_kwargs = {"kw_only": True}
        else:
            dc_kwargs = {}

        class User(dc_decl_base):
            __tablename__ = "user_account"

            id: Mapped[int] = mapped_column(init=False, primary_key=True)
            name: Mapped[str]

        if type_.abstract:

            class CreatedByMixin(dc_decl_base, **dc_kwargs):
                __abstract__ = True

                created_by_fk: Mapped[int] = mapped_column(
                    ForeignKey("user_account.id"), init=False
                )

                @declared_attr
                @classmethod
                def created_by(cls) -> Mapped[User]:
                    return relationship(foreign_keys=[cls.created_by_fk])

            bases = (CreatedByMixin,)
        elif type_.mixin:

            class CreatedByMixin(MappedAsDataclass, **dc_kwargs):
                created_by_fk: Mapped[int] = mapped_column(
                    ForeignKey("user_account.id"), init=False
                )

                @declared_attr
                @classmethod
                def created_by(cls) -> Mapped[User]:
                    return relationship(foreign_keys=[cls.created_by_fk])

            bases = (CreatedByMixin, dc_decl_base)

        else:
            type_.fail()

        class Item(*bases, **dc_kwargs):
            __tablename__: ClassVar[str] = "item"

            id: Mapped[int] = mapped_column(init=False, primary_key=True)
            description: Mapped[str]

        if levels.one:
            item = Item(
                description="d1",
                created_by=User(name="u1"),
            )
            eq_(
                item,
                Item(
                    description="d1",
                    created_by=User(name="u1"),
                ),
            )

            # check if annotations were restored in acceptable-enough order,
            # but also including the descriptor field we got from
            # CreatedByMixin.   this allows python issue #142214 to work
            eq_(
                list(Item.__annotations__),
                [
                    "__tablename__",
                    # created_by_fk came from the superclass, and while we
                    # added this to local annotations, we restored the old
                    # ones, so that is also gone
                    # "created_by_fk",
                    "id",
                    "description",
                    # created_by was added by us, and we are restoring the
                    # old annotations so it's gone
                    # "created_by",
                ],
            )

        if levels.two:

            class SpecialItem(Item, **dc_kwargs):

                id: Mapped[int] = mapped_column(
                    ForeignKey("item.id"), init=False, primary_key=True
                )
                special_description: Mapped[str]

                __tablename__: ClassVar[str] = "special_item"

            special_item = SpecialItem(
                special_description="sd1",
                description="d1",
                created_by=User(name="u1"),
            )

            eq_(
                special_item,
                SpecialItem(
                    special_description="sd1",
                    description="d1",
                    created_by=User(name="u1"),
                ),
            )

            # check if annotations were restored in acceptable-enough order
            eq_(
                list(SpecialItem.__annotations__),
                ["id", "special_description", "__tablename__"],
            )


class DataclassArgsTest(fixtures.TestBase):
    dc_arg_names = (
        "init",
        "repr",
        "eq",
        "order",
        "unsafe_hash",
        "match_args",
        "kw_only",
    )

    @testing.fixture(params=product(dc_arg_names, (True, False)))
    def dc_argument_fixture(self, request: Any, registry: _RegistryType):
        name, use_defaults = request.param

        args = {n: n == name for n in self.dc_arg_names}
        if args["order"]:
            args["eq"] = True
        if use_defaults:
            default = {
                "init": True,
                "repr": True,
                "eq": True,
                "order": False,
                "unsafe_hash": False,
                "match_args": True,
                "kw_only": False,
            }
            to_apply = {k: v for k, v in args.items() if v}
            effective = {**default, **to_apply}
            return to_apply, effective
        else:
            return args, args

    @testing.fixture(params=["mapped_column", "deferred"])
    def mapped_expr_constructor(self, request):
        name = request.param

        if name == "mapped_column":
            yield mapped_column(default=7, init=True)
        elif name == "deferred":
            yield deferred(Column(Integer), default=7, init=True)

    def test_attrs_rejected_if_not_a_dc(
        self, mapped_expr_constructor, decl_base: Type[DeclarativeBase]
    ):
        if isinstance(mapped_expr_constructor, MappedColumn):
            unwanted_args = "'init'"
        else:
            unwanted_args = "'default', 'init'"
        with expect_raises_message(
            exc.ArgumentError,
            r"Attribute 'x' on class .*A.* includes dataclasses "
            r"argument\(s\): "
            rf"{unwanted_args} but class does not specify SQLAlchemy native "
            "dataclass configuration",
        ):

            class A(decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True)

                x: Mapped[int] = mapped_expr_constructor

    def _assert_cls(self, cls, dc_arguments):
        if dc_arguments["init"]:

            def create(data, x):
                if dc_arguments.get("kw_only"):
                    return cls(data=data, x=x)
                else:
                    return cls(data, x)

        else:

            def create(data, x):
                a1 = cls()
                a1.data = data
                a1.x = x
                return a1

        for n in self.dc_arg_names:
            if dc_arguments[n]:
                getattr(self, f"_assert_{n}")(cls, create, dc_arguments)
            else:
                getattr(self, f"_assert_not_{n}")(cls, create, dc_arguments)

            if dc_arguments["init"]:
                a1 = cls(data="some data")
                eq_(a1.x, 7)

        a1 = create("some data", 15)
        some_int = a1.some_int

        if not _is_mapped_class(cls):
            a1.id = None
            a1.some_int = some_int = 10

        eq_(
            dataclasses.asdict(a1),
            {"data": "some data", "id": None, "some_int": some_int, "x": 15},
        )
        eq_(dataclasses.astuple(a1), (None, "some data", some_int, 15))

    def _assert_unsafe_hash(self, cls, create, dc_arguments):
        a1 = create("d1", 5)
        hash(a1)

    def _assert_not_unsafe_hash(self, cls, create, dc_arguments):
        a1 = create("d1", 5)

        if dc_arguments["eq"]:
            with expect_raises(TypeError):
                hash(a1)
        else:
            hash(a1)

    def _assert_eq(self, cls, create, dc_arguments):
        a1 = create("d1", 5)
        a2 = create("d2", 10)
        a3 = create("d1", 5)

        eq_(a1, a3)
        ne_(a1, a2)

    def _assert_not_eq(self, cls, create, dc_arguments):
        a1 = create("d1", 5)
        a2 = create("d2", 10)
        a3 = create("d1", 5)

        eq_(a1, a1)
        ne_(a1, a3)
        ne_(a1, a2)

    def _assert_order(self, cls, create, dc_arguments):
        is_false(create("g", 10) < create("b", 7))

        is_true(create("g", 10) > create("b", 7))

        is_false(create("g", 10) <= create("b", 7))

        is_true(create("g", 10) >= create("b", 7))

        eq_(
            list(sorted([create("g", 10), create("g", 5), create("b", 7)])),
            [
                create("b", 7),
                create("g", 5),
                create("g", 10),
            ],
        )

    def _assert_not_order(self, cls, create, dc_arguments):
        with expect_raises(TypeError):
            create("g", 10) < create("b", 7)

        with expect_raises(TypeError):
            create("g", 10) > create("b", 7)

        with expect_raises(TypeError):
            create("g", 10) <= create("b", 7)

        with expect_raises(TypeError):
            create("g", 10) >= create("b", 7)

    def _assert_repr(self, cls, create, dc_arguments):
        assert "__repr__" in cls.__dict__
        a1 = create("some data", 12)

        if _is_mapped_class(cls):
            eq_regex(repr(a1), r".*A\(id=None, data='some data', x=12\)")
        else:
            eq_regex(
                repr(a1), r".*A\(id=.*MappedColumn.*, data='some data', x=12\)"
            )

    def _assert_not_repr(self, cls, create, dc_arguments):
        assert "__repr__" not in cls.__dict__

        # if a superclass has __repr__, then we still get repr.
        # so can't test this
        # a1 = create("some data", 12)
        # eq_regex(repr(a1), r"<.*A object at 0x.*>")

    def _assert_init(self, cls, create, dc_arguments):
        if not dc_arguments.get("kw_only", False):
            a1 = cls("some data", 5)

            eq_(a1.data, "some data")
            eq_(a1.x, 5)

        a2 = cls(data="some data", x=5)
        eq_(a2.data, "some data")
        eq_(a2.x, 5)

        a3 = cls(data="some data")
        eq_(a3.data, "some data")
        eq_(a3.x, 7)

    def _assert_not_init(self, cls, create, dc_arguments):
        with expect_raises(TypeError):
            cls("Some data", 5)

        if not _is_mapped_class(cls):
            # for an unmapped dataclass, assert we can construct it
            a1 = cls()

            # then it has no "data" attribute
            assert not hasattr(a1, "data")

            # dataclass defaults don't work because we necessarily restored
            # the mappedcolumn/column_property()/etc
            assert isinstance(a1.x, _DeclarativeMapped)

            return

        # behavior change in 2.1, even if init=False we set descriptor
        # defaults
        a1 = cls(data="some data")
        eq_(a1.data, "some data")

        eq_(a1.x, 7)

        a1 = cls()
        eq_(a1.data, None)

        # but this breaks for synonyms
        eq_(a1.x, 7)

    def _assert_match_args(self, cls, create, dc_arguments):
        if not dc_arguments["kw_only"]:
            is_true(len(cls.__match_args__) > 0)

    def _assert_not_match_args(self, cls, create, dc_arguments):
        is_false(hasattr(cls, "__match_args__"))

    def _assert_kw_only(self, cls, create, dc_arguments):
        if dc_arguments["init"]:
            fas = pyinspect.getfullargspec(cls.__init__)
            eq_(fas.args, ["self"])
            eq_(
                len(fas.kwonlyargs),
                len(pyinspect.signature(cls.__init__).parameters) - 1,
            )

    def _assert_not_kw_only(self, cls, create, dc_arguments):
        if dc_arguments["init"]:
            fas = pyinspect.getfullargspec(cls.__init__)
            eq_(
                len(fas.args),
                len(pyinspect.signature(cls.__init__).parameters),
            )
            eq_(fas.kwonlyargs, [])

    @testing.variation("decorator_type", ["unmapped", "fn", "method"])
    def test_dc_arguments_decorator(
        self,
        dc_argument_fixture,
        mapped_expr_constructor,
        registry: _RegistryType,
        decorator_type,
    ):
        if decorator_type.unmapped:
            dec = unmapped_dataclass(**dc_argument_fixture[0])
        elif decorator_type.fn:
            dec = mapped_as_dataclass(registry, **dc_argument_fixture[0])
        else:
            dec = registry.mapped_as_dataclass(**dc_argument_fixture[0])

        @dec
        class A:
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            some_int: Mapped[int] = mapped_column(init=False, repr=False)

            x: Mapped[Optional[int]] = mapped_expr_constructor

        self._assert_cls(A, dc_argument_fixture[1])

    def test_dc_arguments_base(
        self,
        dc_argument_fixture,
        mapped_expr_constructor,
        registry: _RegistryType,
    ):
        reg = registry

        class Base(
            MappedAsDataclass, DeclarativeBase, **dc_argument_fixture[0]
        ):
            registry = reg

        class A(Base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            some_int: Mapped[int] = mapped_column(init=False, repr=False)

            x: Mapped[Optional[int]] = mapped_expr_constructor

        self._assert_cls(A, dc_argument_fixture[1])

    def test_dc_arguments_perclass(
        self,
        dc_argument_fixture,
        mapped_expr_constructor,
        decl_base: Type[DeclarativeBase],
    ):
        class A(MappedAsDataclass, decl_base, **dc_argument_fixture[0]):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            some_int: Mapped[int] = mapped_column(init=False, repr=False)

            x: Mapped[Optional[int]] = mapped_expr_constructor

        self._assert_cls(A, dc_argument_fixture[1])

    def test_dc_arguments_override_base(self, registry: _RegistryType):
        reg = registry

        class Base(MappedAsDataclass, DeclarativeBase, init=False, order=True):
            registry = reg

        class A(Base, init=True, repr=False):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            some_int: Mapped[int] = mapped_column(init=False, repr=False)

            x: Mapped[Optional[int]] = mapped_column(default=7)

        effective = {
            "init": True,
            "repr": False,
            "eq": True,
            "order": True,
            "unsafe_hash": False,
            "match_args": True,
            "kw_only": False,
        }
        self._assert_cls(A, effective)

    def test_dc_base_unsupported_argument(self, registry: _RegistryType):
        reg = registry
        with expect_raises(TypeError):

            class Base(MappedAsDataclass, DeclarativeBase, slots=True):
                registry = reg

        class Base2(MappedAsDataclass, DeclarativeBase, order=True):
            registry = reg

        with expect_raises(TypeError):

            class A(Base2, slots=False):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)

    def test_dc_decorator_unsupported_argument(self, registry: _RegistryType):
        reg = registry
        with expect_raises(TypeError):

            @registry.mapped_as_dataclass(slots=True)
            class Base(DeclarativeBase):
                registry = reg

        class Base2(MappedAsDataclass, DeclarativeBase, order=True):
            registry = reg

        with expect_raises(TypeError):

            @registry.mapped_as_dataclass(slots=True)
            class A(Base2):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)

    def test_dc_raise_for_slots(
        self,
        registry: _RegistryType,
        decl_base: Type[DeclarativeBase],
    ):
        reg = registry
        with expect_raises_message(
            exc.ArgumentError,
            r"Dataclass argument\(s\) 'slots', 'unknown' are not accepted",
        ):

            class A(MappedAsDataclass, decl_base):
                __tablename__ = "a"
                _sa_apply_dc_transforms = {"slots": True, "unknown": 5}

                id: Mapped[int] = mapped_column(primary_key=True, init=False)

        with expect_raises_message(
            exc.ArgumentError,
            r"Dataclass argument\(s\) 'slots' are not accepted",
        ):

            class Base(MappedAsDataclass, DeclarativeBase, order=True):
                registry = reg
                _sa_apply_dc_transforms = {"slots": True}

        with expect_raises_message(
            exc.ArgumentError,
            r"Dataclass argument\(s\) 'slots', 'unknown' are not accepted",
        ):

            @reg.mapped
            class C:
                __tablename__ = "a"
                _sa_apply_dc_transforms = {"slots": True, "unknown": 5}

                id: Mapped[int] = mapped_column(primary_key=True, init=False)

    @testing.variation("use_arguments", [True, False])
    @testing.combinations(
        mapped_column,
        lambda **kw: synonym("some_int", **kw),
        lambda **kw: deferred(Column(Integer), **kw),
        lambda **kw: composite("foo", **kw),
        lambda **kw: relationship("Foo", **kw),
        lambda **kw: association_proxy("foo", "bar", **kw),
        argnames="construct",
    )
    def test_attribute_options(self, use_arguments, construct):
        if use_arguments:
            kw = {
                "init": False,
                "repr": False,
                "default": None,
                "default_factory": list,
                "compare": True,
                "kw_only": False,
                "hash": False,
                "dataclass_metadata": None,
            }
            exp = interfaces._AttributeOptions(
                False, False, None, list, True, False, False, None
            )
        else:
            kw = {}
            exp = interfaces._DEFAULT_ATTRIBUTE_OPTIONS

        prop = construct(**kw)
        eq_(prop._attribute_options, exp)

    @testing.variation("use_arguments", [True, False])
    @testing.combinations(
        lambda **kw: column_property(Column(Integer), **kw),
        lambda **kw: query_expression(**kw),
        argnames="construct",
    )
    def test_ro_attribute_options(self, use_arguments, construct):
        if use_arguments:
            kw = {
                "repr": False,
                "compare": True,
            }
            exp = interfaces._AttributeOptions(
                False,
                False,
                _NoArg.NO_ARG,
                _NoArg.NO_ARG,
                True,
                _NoArg.NO_ARG,
                _NoArg.NO_ARG,
                _NoArg.NO_ARG,
            )
        else:
            kw = {}
            exp = interfaces._DEFAULT_READONLY_ATTRIBUTE_OPTIONS

        prop = construct(**kw)
        eq_(prop._attribute_options, exp)


class MixinColumnTest(fixtures.TestBase, testing.AssertsCompiledSQL):
    """tests for #8718"""

    __dialect__ = "default"

    @testing.fixture
    def model(self):
        def go(use_mixin, use_inherits, mad_setup, dataclass_kw):
            if use_mixin:
                if mad_setup == "dc, mad":

                    class BaseEntity(
                        DeclarativeBase, MappedAsDataclass, **dataclass_kw
                    ):
                        pass

                elif mad_setup == "mad, dc":

                    class BaseEntity(
                        MappedAsDataclass, DeclarativeBase, **dataclass_kw
                    ):
                        pass

                elif mad_setup == "subclass":

                    class BaseEntity(DeclarativeBase):
                        pass

                class IdMixin(MappedAsDataclass):
                    id: Mapped[int] = mapped_column(
                        primary_key=True, init=False
                    )

                if mad_setup == "subclass":

                    class A(
                        IdMixin, MappedAsDataclass, BaseEntity, **dataclass_kw
                    ):
                        __mapper_args__ = {
                            "polymorphic_on": "type",
                            "polymorphic_identity": "a",
                        }

                        __tablename__ = "a"
                        type: Mapped[str] = mapped_column(String, init=False)
                        data: Mapped[str] = mapped_column(String, init=False)

                else:

                    class A(IdMixin, BaseEntity):
                        __mapper_args__ = {
                            "polymorphic_on": "type",
                            "polymorphic_identity": "a",
                        }

                        __tablename__ = "a"
                        type: Mapped[str] = mapped_column(String, init=False)
                        data: Mapped[str] = mapped_column(String, init=False)

            else:
                if mad_setup == "dc, mad":

                    class BaseEntity(
                        DeclarativeBase, MappedAsDataclass, **dataclass_kw
                    ):
                        id: Mapped[int] = mapped_column(
                            primary_key=True, init=False
                        )

                elif mad_setup == "mad, dc":

                    class BaseEntity(
                        MappedAsDataclass, DeclarativeBase, **dataclass_kw
                    ):
                        id: Mapped[int] = mapped_column(
                            primary_key=True, init=False
                        )

                elif mad_setup == "subclass":

                    class BaseEntity(MappedAsDataclass, DeclarativeBase):
                        id: Mapped[int] = mapped_column(
                            primary_key=True, init=False
                        )

                if mad_setup == "subclass":

                    class A(BaseEntity, **dataclass_kw):
                        __mapper_args__ = {
                            "polymorphic_on": "type",
                            "polymorphic_identity": "a",
                        }

                        __tablename__ = "a"
                        type: Mapped[str] = mapped_column(String, init=False)
                        data: Mapped[str] = mapped_column(String, init=False)

                else:

                    class A(BaseEntity):
                        __mapper_args__ = {
                            "polymorphic_on": "type",
                            "polymorphic_identity": "a",
                        }

                        __tablename__ = "a"
                        type: Mapped[str] = mapped_column(String, init=False)
                        data: Mapped[str] = mapped_column(String, init=False)

            if use_inherits:

                class B(A):
                    __mapper_args__ = {
                        "polymorphic_identity": "b",
                    }
                    b_data: Mapped[str] = mapped_column(String, init=False)

                return B
            else:
                return A

        yield go

    @testing.combinations("inherits", "plain", argnames="use_inherits")
    @testing.combinations("mixin", "base", argnames="use_mixin")
    @testing.combinations(
        "mad, dc", "dc, mad", "subclass", argnames="mad_setup"
    )
    def test_mapping(self, model, use_inherits, use_mixin, mad_setup):
        target_cls = model(
            use_inherits=use_inherits == "inherits",
            use_mixin=use_mixin == "mixin",
            mad_setup=mad_setup,
            dataclass_kw={},
        )

        obj = target_cls()
        assert "id" not in obj.__dict__


class MixinColumnOrderTest(fixtures.TestBase):
    """test #13634"""

    @testing.fixture(
        params=[
            "pk_first",
            "default_factory",
            "init_false",
            "kw_only",
            "non_field",
        ]
    )
    def mixin_layout(self, request):
        def pk_first(bases, decorate):
            @decorate
            class Mixin(*bases):
                id: Mapped[int] = mapped_column(primary_key=True)
                name: Mapped[Optional[str]] = mapped_column(default=None)
                data: Mapped[Optional[str]] = mapped_column(default=None)

            return Mixin, ["id", "name", "data"], ["id", "name", "data"]

        def default_factory(bases, decorate):
            @decorate
            class Mixin(*bases):
                id: Mapped[int] = mapped_column(primary_key=True)
                x: Mapped[str] = mapped_column(default="x")
                y: Mapped[str] = mapped_column(default_factory=lambda: "y")
                z: Mapped[Optional[str]] = mapped_column(default=None)

            return Mixin, ["id", "x", "y", "z"], ["id", "x", "y", "z"]

        def init_false(bases, decorate):
            @decorate
            class Mixin(*bases):
                x: Mapped[Optional[str]] = mapped_column(default=None)
                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                y: Mapped[Optional[str]] = mapped_column(default=None)

            return Mixin, ["x", "id", "y"], ["x", "id", "y"]

        def kw_only(bases, decorate):
            @decorate
            class Mixin(*bases):
                id: Mapped[int] = mapped_column(primary_key=True)
                x: Mapped[Optional[str]] = mapped_column(default=None)
                y: Mapped[str] = mapped_column(kw_only=True)
                z: Mapped[Optional[str]] = mapped_column(default=None)

            return Mixin, ["id", "x", "y", "z"], ["id", "x", "y", "z"]

        def non_field(bases, decorate):
            @decorate
            class Mixin(*bases):
                id: Mapped[int] = mapped_column(primary_key=True)
                x = Column(Integer)
                y: Mapped[Optional[str]] = mapped_column(default=None)

            return Mixin, ["id", "y"], ["id", "x", "y"]

        return {
            "pk_first": pk_first,
            "default_factory": default_factory,
            "init_false": init_false,
            "kw_only": kw_only,
            "non_field": non_field,
        }[request.param]

    @testing.variation("style", ["mixin", "mixin_dc_base", "decorator"])
    def test_mixin_column_order(self, mixin_layout, style):
        if style.decorator:
            Mixin, expected_fields, expected_cols = mixin_layout(
                (), unmapped_dataclass
            )

            reg = registry()

            @reg.mapped_as_dataclass
            class Model(Mixin):
                __tablename__ = "model"

        else:
            Mixin, expected_fields, expected_cols = mixin_layout(
                (MappedAsDataclass,), lambda c: c
            )

            if style.mixin_dc_base:

                class Base(MappedAsDataclass, DeclarativeBase):
                    pass

            else:

                class Base(DeclarativeBase):
                    pass

            class Model(Base, Mixin):
                __tablename__ = "model"

        eq_(
            (
                [f.name for f in dataclasses.fields(Model)],
                Model.__table__.c.keys(),
            ),
            (expected_fields, expected_cols),
        )


class CompositeTest(fixtures.TestBase, testing.AssertsCompiledSQL):
    __dialect__ = "default"

    def test_composite_setup(self, dc_decl_base: Type[MappedAsDataclass]):
        @dataclasses.dataclass
        class Point:
            x: int
            y: int

        class Edge(dc_decl_base):
            __tablename__ = "edge"
            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            graph_id: Mapped[int] = mapped_column(
                ForeignKey("graph.id"), init=False
            )

            start: Mapped[Point] = composite(
                Point, mapped_column("x1"), mapped_column("y1"), default=None
            )

            end: Mapped[Point] = composite(
                Point, mapped_column("x2"), mapped_column("y2"), default=None
            )

        class Graph(dc_decl_base):
            __tablename__ = "graph"
            id: Mapped[int] = mapped_column(primary_key=True, init=False)

            edges: Mapped[List[Edge]] = relationship()

        Point.__qualname__ = "mymodel.Point"
        Edge.__qualname__ = "mymodel.Edge"
        Graph.__qualname__ = "mymodel.Graph"
        g = Graph(
            edges=[
                Edge(start=Point(1, 2), end=Point(3, 4)),
                Edge(start=Point(7, 8), end=Point(5, 6)),
            ]
        )
        eq_(
            repr(g),
            "mymodel.Graph(id=None, edges=[mymodel.Edge(id=None, "
            "graph_id=None, start=mymodel.Point(x=1, y=2), "
            "end=mymodel.Point(x=3, y=4)), "
            "mymodel.Edge(id=None, graph_id=None, "
            "start=mymodel.Point(x=7, y=8), end=mymodel.Point(x=5, y=6))])",
        )

    def test_named_setup(self, dc_decl_base: Type[MappedAsDataclass]):
        @dataclasses.dataclass
        class Address:
            street: str
            state: str
            zip_: str

        class User(dc_decl_base):
            __tablename__ = "user"

            id: Mapped[int] = mapped_column(
                primary_key=True, init=False, repr=False
            )
            name: Mapped[str] = mapped_column()

            address: Mapped[Address] = composite(
                Address,
                mapped_column(),
                mapped_column(),
                mapped_column("zip"),
                default=None,
            )

        Address.__qualname__ = "mymodule.Address"
        User.__qualname__ = "mymodule.User"
        u = User(
            name="user 1",
            address=Address("123 anywhere street", "NY", "12345"),
        )
        u2 = User("u2")
        eq_(
            repr(u),
            "mymodule.User(name='user 1', "
            "address=mymodule.Address(street='123 anywhere street', "
            "state='NY', zip_='12345'))",
        )
        eq_(repr(u2), "mymodule.User(name='u2', address=None)")

    def test_column_template(self, dc_decl_base: Type[MappedAsDataclass]):
        @dataclasses.dataclass
        class Address:
            street: str
            city: str
            zip_: str

        class Person(dc_decl_base):
            __tablename__ = "person"

            id: Mapped[int] = mapped_column(
                primary_key=True, init=False, repr=False
            )

            home_address: Mapped[Address] = composite(
                Address, column_template="home_%s", default=None
            )
            work_address: Mapped[Address] = composite(
                Address, column_template="work_%s", default=None
            )

        eq_(
            {c.name for c in Person.__table__.c},
            {
                "id",
                "home_street",
                "home_city",
                "home_zip_",
                "work_street",
                "work_city",
                "work_zip_",
            },
        )

        p = Person(
            home_address=Address("123 anywhere", "Springfield", "00000"),
            work_address=Address("1 Main St", "Metropolis", "11111"),
        )
        eq_(p.home_address, Address("123 anywhere", "Springfield", "00000"))
        eq_(p.work_address, Address("1 Main St", "Metropolis", "11111"))

    def test_column_template_explicit_override(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        @dataclasses.dataclass
        class Address:
            country: str
            city: str
            zip_: str

        class Person(dc_decl_base):
            __tablename__ = "person"

            id: Mapped[int] = mapped_column(
                primary_key=True, init=False, repr=False
            )

            shipping_address: Mapped[Address] = composite(
                Address,
                mapped_column("shipping_country_code"),
                column_template="shipping_%s",
                default=None,
            )

        eq_(
            {c.name for c in Person.__table__.c},
            {"id", "shipping_country_code", "shipping_city", "shipping_zip_"},
        )

    def test_column_template_requires_dataclass(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        class Address:
            def __init__(self, street, city):
                self.street = street
                self.city = city

            def __composite_values__(self):
                return (self.street, self.city)

        with expect_raises_message(
            exc.ArgumentError,
            "column_template is only supported when composite_class "
            "is a dataclass",
        ):

            class Person(dc_decl_base):
                __tablename__ = "person"

                id: Mapped[int] = mapped_column(
                    primary_key=True, init=False, repr=False
                )

                address: Mapped[Address] = composite(
                    Address,
                    mapped_column("street"),
                    mapped_column("city"),
                    column_template="home_%s",
                    default=None,
                )

    @testing.combinations(
        "person",
        "person_%s_%s",
        "%(name)s",
        argnames="bad_template",
    )
    def test_column_template_bad_format(self, bad_template):
        with expect_raises_message(
            exc.ArgumentError,
            "is not a valid template",
        ):
            composite(column_template=bad_template)

    @testing.variation("collide_on", ["column_name", "column_key"])
    @testing.variation("order", ["before", "after"])
    def test_column_template_collision(
        self,
        dc_decl_base: Type[MappedAsDataclass],
        collide_on: testing.Variation,
        order: testing.Variation,
    ):
        """test that a generated column name colliding with another column
        is reported by the Table, whether the other column appears before
        or after the composite in the class body."""

        @dataclasses.dataclass
        class Address:
            street: str
            city: str

        def other_column():
            if collide_on.column_name:
                return mapped_column("home_street", init=False, default=None)
            elif collide_on.column_key:
                return mapped_column(
                    "other", key="home_street", init=False, default=None
                )
            else:
                collide_on.fail()

        with expect_raises_message(
            exc.DuplicateColumnError,
            "A column with (name|key) 'home_street' is already "
            "present in table 'person'",
        ):

            class Person(dc_decl_base):
                __tablename__ = "person"

                id: Mapped[int] = mapped_column(
                    primary_key=True, init=False, repr=False
                )

                if order.before:
                    other: Mapped[str] = other_column()

                home_address: Mapped[Address] = composite(
                    Address, column_template="home_%s", default=None
                )

                if order.after:
                    other: Mapped[str] = other_column()


class ReadOnlyAttrTest(fixtures.TestBase, testing.AssertsCompiledSQL):
    """tests related to #9628"""

    __dialect__ = "default"

    @testing.combinations(
        (query_expression,), (column_property,), argnames="construct"
    )
    def test_default_behavior(
        self, dc_decl_base: Type[MappedAsDataclass], construct
    ):
        class MyClass(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column()

            const: Mapped[str] = construct(data + "asdf")

        m1 = MyClass(data="foo")
        eq_(m1, MyClass(data="foo"))
        ne_(m1, MyClass(data="bar"))

        eq_regex(
            repr(m1),
            r".*MyClass\(id=None, data='foo', const=None\)",
        )

    @testing.combinations(
        (query_expression,), (column_property,), argnames="construct"
    )
    def test_no_repr_behavior(
        self, dc_decl_base: Type[MappedAsDataclass], construct
    ):
        class MyClass(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column()

            const: Mapped[str] = construct(data + "asdf", repr=False)

        m1 = MyClass(data="foo")

        eq_regex(
            repr(m1),
            r".*MyClass\(id=None, data='foo'\)",
        )

    @testing.combinations(
        (query_expression,), (column_property,), argnames="construct"
    )
    def test_enable_compare(
        self, dc_decl_base: Type[MappedAsDataclass], construct
    ):
        class MyClass(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column()

            const: Mapped[str] = construct(data + "asdf", compare=True)

        m1 = MyClass(data="foo")
        eq_(m1, MyClass(data="foo"))
        ne_(m1, MyClass(data="bar"))

        m2 = MyClass(data="foo")
        m2.const = "some const"
        ne_(m2, MyClass(data="foo"))
        m3 = MyClass(data="foo")
        m3.const = "some const"
        eq_(m2, m3)


class UseDescriptorDefaultsTest(fixtures.TestBase, testing.AssertsCompiledSQL):
    """tests related to #12168"""

    __dialect__ = "default"

    @testing.fixture(params=[True, False])
    def dc_decl_base(self, request, metadata):
        _md = metadata

        udd = request.param

        class Base(MappedAsDataclass, DeclarativeBase):
            use_descriptor_defaults = udd

            if not use_descriptor_defaults:
                _sa_disable_descriptor_defaults = True

            metadata = _md
            type_annotation_map = {
                str: String().with_variant(
                    String(50), "mysql", "mariadb", "oracle"
                )
            }

        yield Base
        Base.registry.dispose()

    def test_mapped_column_default(self, dc_decl_base):

        class MyClass(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column(default="my_default")

        mc = MyClass()
        eq_(mc.data, "my_default")

        if not MyClass.use_descriptor_defaults:
            eq_(mc.__dict__["data"], "my_default")
        else:
            assert "data" not in mc.__dict__

        eq_(MyClass.__table__.c.data.default.arg, "my_default")

    def test_mapped_column_default_and_insert_default(self, dc_decl_base):
        with expect_raises_message(
            exc.ArgumentError,
            "The 'default' and 'insert_default' parameters of "
            "Column are mutually exclusive",
        ):
            mapped_column(default="x", insert_default="y")

    def test_relationship_only_none_default(self):
        with expect_raises_message(
            exc.ArgumentError,
            r"Only 'None' is accepted as dataclass "
            r"default for a relationship\(\)",
        ):
            relationship(default="not none")

    @testing.variation("uselist_type", ["implicit", "m2o_explicit"])
    def test_relationship_only_nouselist_none_default(
        self, dc_decl_base, uselist_type
    ):
        with expect_raises_message(
            exc.ArgumentError,
            rf"On relationship {'A.bs' if uselist_type.implicit else 'B.a'}, "
            "the dataclass default for relationship "
            "may only be set for a relationship that references a scalar "
            "value, i.e. many-to-one or explicitly uselist=False",
        ):

            class A(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True)
                data: Mapped[str]

                if uselist_type.implicit:
                    bs: Mapped[List["B"]] = relationship("B", default=None)

            class B(dc_decl_base):
                __tablename__ = "b"
                id: Mapped[int] = mapped_column(primary_key=True)
                a_id: Mapped[int] = mapped_column(ForeignKey("a.id"))
                data: Mapped[str]

                if uselist_type.m2o_explicit:
                    a: Mapped[List[A]] = relationship(
                        "A", uselist=True, default=None
                    )

            dc_decl_base.registry.configure()

    def test_constructor_repr(self, dc_decl_base):

        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]

            x: Mapped[Optional[int]] = mapped_column(default=None)

            bs: Mapped[List["B"]] = relationship(  # noqa: F821
                default_factory=list
            )

        class B(dc_decl_base):
            __tablename__ = "b"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]
            a_id: Mapped[Optional[int]] = mapped_column(
                ForeignKey("a.id"), init=False
            )
            x: Mapped[Optional[int]] = mapped_column(default=None)

        A.__qualname__ = "some_module.A"
        B.__qualname__ = "some_module.B"

        eq_(
            pyinspect.getfullargspec(A.__init__),
            pyinspect.FullArgSpec(
                args=["self", "data", "x", "bs"],
                varargs=None,
                varkw=None,
                defaults=(
                    (LoaderCallableStatus.DONT_SET, mock.ANY)
                    if A.use_descriptor_defaults
                    else (None, mock.ANY)
                ),
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )
        eq_(
            pyinspect.getfullargspec(B.__init__),
            pyinspect.FullArgSpec(
                args=["self", "data", "x"],
                varargs=None,
                varkw=None,
                defaults=(
                    (LoaderCallableStatus.DONT_SET,)
                    if B.use_descriptor_defaults
                    else (None,)
                ),
                kwonlyargs=[],
                kwonlydefaults=None,
                annotations={},
            ),
        )

        a2 = A("10", x=5, bs=[B("data1"), B("data2", x=12)])
        eq_(
            repr(a2),
            "some_module.A(id=None, data='10', x=5, "
            "bs=[some_module.B(id=None, data='data1', a_id=None, x=None), "
            "some_module.B(id=None, data='data2', a_id=None, x=12)])",
        )

        a3 = A("data")
        eq_(repr(a3), "some_module.A(id=None, data='data', x=None, bs=[])")

    def test_defaults_if_no_init_dc_level(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):

        class MyClass(dc_decl_base, init=False):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column(default="default_status")

        mc = MyClass()
        if MyClass.use_descriptor_defaults:
            # behavior change of honoring default when dataclass init=False
            eq_(mc.data, "default_status")
        else:
            eq_(mc.data, None)  # "default_status")

    def test_defaults_w_no_init_attr_level(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):

        class MyClass(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str] = mapped_column(
                default="default_status", init=False
            )

        mc = MyClass()
        eq_(mc.data, "default_status")

        if MyClass.use_descriptor_defaults:
            assert "data" not in mc.__dict__
        else:
            eq_(mc.__dict__["data"], "default_status")

    @testing.variation("parent_default", [True, False])
    @testing.variation("use_attr_init", [True, False])
    def test_use_existing_column_default(
        self, dc_decl_base, parent_default, use_attr_init
    ):
        """test #13748"""

        if use_attr_init:
            attr_init_kw = {}
        else:
            attr_init_kw = {"init": False}

        class Parent(dc_decl_base):
            __tablename__ = "parent"
            __mapper_args__ = {
                "polymorphic_on": "type",
                "polymorphic_identity": "parent",
            }

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            type: Mapped[str] = mapped_column(init=False)

            if parent_default:
                data: Mapped[str] = mapped_column(default="parent_default")
            else:
                data: Mapped[str] = mapped_column()

        class Child(Parent):
            __mapper_args__ = {"polymorphic_identity": "child"}

            data: Mapped[str] = mapped_column(
                default="child_default",
                use_existing_column=True,
                **attr_init_kw,
            )

        is_(Child.__table__.c.data, Parent.__table__.c.data)

        c1 = Child()
        eq_(c1.data, "child_default")

        if Child.use_descriptor_defaults:
            assert "data" not in c1.__dict__
        else:
            eq_(c1.__dict__["data"], "child_default")

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            if parent_default:
                sess.add(Parent())
            else:
                sess.add(Parent(data="parent_data"))
            sess.add(c1)
            sess.flush()

            # value delivered to the INSERT is present after the flush,
            # as is the case for column defaults
            eq_(c1.__dict__["data"], "child_default")

            sess.commit()

            eq_(
                sess.execute(
                    select(Parent.type, Parent.data).order_by(Parent.type)
                ).all(),
                [
                    ("child", "child_default"),
                    (
                        "parent",
                        "parent_default" if parent_default else "parent_data",
                    ),
                ],
            )

    def test_use_existing_column_default_siblings(self, dc_decl_base):
        """test #13748"""

        class Parent(dc_decl_base):
            __tablename__ = "parent"
            __mapper_args__ = {
                "polymorphic_on": "type",
                "polymorphic_identity": "parent",
            }

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            type: Mapped[str] = mapped_column(init=False)

        class A(Parent):
            __mapper_args__ = {"polymorphic_identity": "a"}

            data: Mapped[str] = mapped_column(
                default="a_default", use_existing_column=True
            )

        class B(Parent):
            __mapper_args__ = {"polymorphic_identity": "b"}

            data: Mapped[str] = mapped_column(
                default="b_default", use_existing_column=True
            )

        is_(A.__table__.c.data, B.__table__.c.data)

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            sess.add_all([A(), B()])
            sess.commit()

            eq_(
                sess.execute(
                    select(Parent.type, Parent.__table__.c.data).order_by(
                        Parent.type
                    )
                ).all(),
                [("a", "a_default"), ("b", "b_default")],
            )

    def test_use_existing_column_default_explicit_none(self, dc_decl_base):
        """test #13748; None given for a use_existing_column attribute
        with a default is omitted from the INSERT and the default takes
        effect, as is the case for a column default"""

        class Parent(dc_decl_base):
            __tablename__ = "parent"
            __mapper_args__ = {
                "polymorphic_on": "type",
                "polymorphic_identity": "parent",
            }

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            type: Mapped[str] = mapped_column(init=False)
            data: Mapped[Optional[str]] = mapped_column(
                default="parent_default"
            )

        class Child(Parent):
            __mapper_args__ = {"polymorphic_identity": "child"}

            data: Mapped[Optional[str]] = mapped_column(
                default="child_default", use_existing_column=True
            )

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            p1 = Parent(data=None)
            c1 = Child(data=None)
            sess.add_all([p1, c1])
            sess.flush()

            eq_(
                (p1.__dict__["data"], c1.__dict__["data"]),
                (
                    "parent_default",
                    (
                        "child_default"
                        if Child.use_descriptor_defaults
                        else "parent_default"
                    ),
                ),
            )
            sess.commit()

            eq_(
                sess.execute(
                    select(Parent.type, Parent.__table__.c.data).order_by(
                        Parent.type
                    )
                ).all(),
                [
                    (
                        "child",
                        (
                            "child_default"
                            if Child.use_descriptor_defaults
                            else "parent_default"
                        ),
                    ),
                    ("parent", "parent_default"),
                ],
            )

    def test_use_existing_column_default_refresh_flush(self, dc_decl_base):
        """test #13748; a default delivered to the INSERT for a
        use_existing_column attribute is reported by the refresh_flush
        event, as is the case for a column default, and an attribute given
        a value is not"""

        class Parent(dc_decl_base):
            __tablename__ = "parent"
            __mapper_args__ = {
                "polymorphic_on": "type",
                "polymorphic_identity": "parent",
            }

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            type: Mapped[str] = mapped_column(init=False)
            data: Mapped[str] = mapped_column(default="parent_default")

        class Child(Parent):
            __mapper_args__ = {"polymorphic_identity": "child"}

            data: Mapped[str] = mapped_column(
                default="child_default", use_existing_column=True
            )

        refreshed = []

        @event.listens_for(Child, "refresh_flush")
        def refresh_flush(target, flush_context, attrs):
            refreshed.append((target, attrs))

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            c1 = Child()
            c2 = Child(data="custom_data")
            sess.add_all([c1, c2])
            sess.flush()

            eq_(
                (c1.__dict__["data"], c2.__dict__["data"]),
                ("child_default", "custom_data"),
            )

        if Child.use_descriptor_defaults:
            eq_(refreshed, [(c1, ["data"])])
        else:
            eq_(refreshed, [])

    def test_use_existing_column_default_merge(self, dc_decl_base):
        """test #13748; the default delivered to INSERT for a
        use_existing_column attribute does not override a persisted
        value on merge, as established by #12168"""

        class Parent(dc_decl_base):
            __tablename__ = "parent"
            __mapper_args__ = {
                "polymorphic_on": "type",
                "polymorphic_identity": "parent",
            }

            id: Mapped[int] = mapped_column(
                primary_key=True, autoincrement=False
            )
            type: Mapped[str] = mapped_column(init=False)
            data: Mapped[str] = mapped_column(default="parent_default")

        class Child(Parent):
            __mapper_args__ = {"polymorphic_identity": "child"}

            data: Mapped[str] = mapped_column(
                default="child_default", use_existing_column=True
            )

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            c1 = Child(id=1, data="custom_data")
            sess.add(c1)
            sess.flush()

            c2 = sess.merge(Child(id=1))
            is_(c2, c1)

            if Child.use_descriptor_defaults:
                eq_(c2.data, "custom_data")
            else:
                # was overridden by the default in __dict__
                eq_(c2.data, "child_default")

            sess.commit()

            eq_(
                sess.scalar(select(Parent.__table__.c.data)),
                (
                    "custom_data"
                    if Child.use_descriptor_defaults
                    else "child_default"
                ),
            )

    def test_column_property_default_persisted(self, dc_decl_base):
        """test #13748; a dataclass default on column_property() is not
        part of the Column, and is delivered to the INSERT"""

        with expect_deprecated(
            "The column_property.default parameter is deprecated"
        ):

            class MyClass(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                data: Mapped[str] = column_property(
                    Column(String(50)), default="some_default"
                )

        is_(MyClass.__table__.c.data.default, None)

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            sess.add(MyClass())
            sess.commit()

            eq_(
                sess.scalar(select(MyClass.__table__.c.data)),
                "some_default",
            )

    def test_orm_insert_sentinel(self, dc_decl_base):
        """test #13788"""

        class MyClass(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[str]
            _sentinel: Mapped[int] = orm_insert_sentinel()

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            sess.add_all([MyClass(data="d1"), MyClass(data="d2")])
            sess.commit()

            eq_(
                sess.scalars(
                    select(MyClass.data).order_by(MyClass.data)
                ).all(),
                ["d1", "d2"],
            )

    @testing.variation("default_type", ["column_default", "sequence"])
    def test_default_generator_as_default(self, dc_decl_base, default_type):
        """test #13788; a ColumnDefault or Sequence given as the default
        applies to the Column only, and is not a value for the attribute"""

        if not dc_decl_base.use_descriptor_defaults:
            testing.config.skip_test(
                "default generator is placed in __dict__ by the dataclass "
                "__init__ when descriptor defaults are disabled"
            )

        if default_type.column_default:
            default = ColumnDefault(5)
        elif default_type.sequence:
            default = Sequence("some_seq")
        else:
            default_type.fail()

        class MyClass(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            data: Mapped[Optional[int]] = mapped_column(default=default)

        is_(MyClass.__table__.c.data.default, default)

        mc = MyClass()
        eq_(mc.data, None)
        assert "data" not in mc.__dict__

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            sess.add(mc)
            sess.commit()

            if default_type.column_default:
                expected = 5
            elif testing.requires.sequences.enabled:
                expected = 1
            else:
                # sequence is ignored on backends that don't support them
                expected = None

            eq_(sess.scalar(select(MyClass.__table__.c.data)), expected)

    @testing.variation("use_attr_init", [True, False])
    def test_fk_set_scenario(self, dc_decl_base, use_attr_init):
        if use_attr_init:
            attr_init_kw = {}
        else:
            attr_init_kw = {"init": False}

        class Parent(dc_decl_base):
            __tablename__ = "parent"
            id: Mapped[int] = mapped_column(
                primary_key=True, autoincrement=False
            )

        class Child(dc_decl_base):
            __tablename__ = "child"
            id: Mapped[int] = mapped_column(primary_key=True)
            parent_id: Mapped[Optional[int]] = mapped_column(
                ForeignKey("parent.id"), default=None
            )
            parent: Mapped[Optional[Parent]] = relationship(
                default=None, **attr_init_kw
            )

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            p1 = Parent(id=14)
            sess.add(p1)
            sess.flush()

            # parent_id=14, parent=None but fk is kept
            c1 = Child(id=7, parent_id=14)
            sess.add(c1)
            sess.flush()

            if Parent.use_descriptor_defaults:
                assert c1.parent is p1
            else:
                assert c1.parent is None

    @testing.variation("use_attr_init", [True, False])
    def test_merge_scenario(self, dc_decl_base, use_attr_init):
        if use_attr_init:
            attr_init_kw = {}
        else:
            attr_init_kw = {"init": False}

        class MyClass(dc_decl_base):
            __tablename__ = "myclass"

            id: Mapped[int] = mapped_column(
                primary_key=True, autoincrement=False
            )
            name: Mapped[str]
            status: Mapped[str] = mapped_column(
                default="default_status", **attr_init_kw
            )

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            if use_attr_init:
                u1 = MyClass(id=1, name="x", status="custom_status")
            else:
                u1 = MyClass(id=1, name="x")
                u1.status = "custom_status"
            sess.add(u1)

            sess.flush()

            u2 = sess.merge(MyClass(id=1, name="y"))
            is_(u2, u1)
            eq_(u2.name, "y")

            if MyClass.use_descriptor_defaults:
                eq_(u2.status, "custom_status")
            else:
                # was overridden by the default in __dict__
                eq_(u2.status, "default_status")

            if use_attr_init:
                u3 = sess.merge(
                    MyClass(id=1, name="z", status="default_status")
                )
            else:
                mc = MyClass(id=1, name="z")
                mc.status = "default_status"
                u3 = sess.merge(mc)

            is_(u3, u1)
            eq_(u3.name, "z")

            # field was explicit so is overridden by merge
            eq_(u3.status, "default_status")

    @testing.variation("use_attr_init", [True, False])
    def test_collection_merge_scenario(self, dc_decl_base, use_attr_init):
        if use_attr_init:
            attr_init_kw = {}
        else:
            attr_init_kw = {"init": False}

        class MyClass(dc_decl_base):
            __tablename__ = "myclass"

            id: Mapped[int] = mapped_column(
                primary_key=True, autoincrement=False
            )
            name: Mapped[str]
            things: Mapped[List["Thing"]] = relationship(
                cascade="all, delete-orphan",
                default_factory=list,
                **attr_init_kw,
            )

        class Thing(dc_decl_base):
            __tablename__ = "thing"
            id: Mapped[int] = mapped_column(
                primary_key=True, autoincrement=False
            )
            my_id: Mapped[int] = mapped_column(
                ForeignKey("myclass.id"), init=False
            )
            name: Mapped[str]

        dc_decl_base.metadata.create_all(testing.db)

        with Session(testing.db) as sess:
            if use_attr_init:
                u1 = MyClass(id=1, name="x", things=[Thing(id=1, name="t1")])
            else:
                u1 = MyClass(id=1, name="x")
                u1.things = [Thing(id=1, name="t1")]
            sess.add(u1)

            sess.flush()

            u2 = sess.merge(MyClass(id=1, name="y"))
            is_(u2, u1)
            eq_(u2.name, "y")

            if MyClass.use_descriptor_defaults:
                tt = Thing(id=1, name="t1")
                tt.my_id = 1
                eq_(u2.things, [tt])
            else:
                eq_(u2.things, [])

            if use_attr_init:
                u3 = sess.merge(MyClass(id=1, name="z", things=[]))
            else:
                mc = MyClass(id=1, name="z")
                mc.things = []
                u3 = sess.merge(mc)

            is_(u3, u1)
            eq_(u3.name, "z")

            # field was explicit so is overridden by merge
            eq_(u3.things, [])

    @testing.combinations(
        ("attr_keyed_dict", lambda: attribute_keyed_dict("name"), dict),
        (
            "col_keyed_dict",
            lambda Thing: column_keyed_dict(Thing.__table__.c.name),
            dict,
        ),
        ("list_subclass", lambda MyList: MyList, list),
        ("set_subclass", lambda MySet: MySet, set),
        argnames="collection_class, plain_type",
        id_="iaa",
    )
    @testing.variation("default_factory_type", ["plain", "exact"])
    def test_default_factory_custom_collection(
        self, dc_decl_base, collection_class, plain_type, default_factory_type
    ):
        """test #13718"""

        class MyList(list):
            pass

        class MySet(set):
            pass

        class Thing(dc_decl_base, eq=False):
            __tablename__ = "thing"

            # identity hash so that instances can be placed in a set
            __hash__ = object.__hash__

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            my_id: Mapped[int] = mapped_column(
                ForeignKey("myclass.id"), init=False
            )
            name: Mapped[str]

        collection_class = testing.resolve_lambda(
            collection_class, MyList=MyList, MySet=MySet, Thing=Thing
        )

        if default_factory_type.plain:
            default_factory = plain_type
        elif default_factory_type.exact:
            default_factory = collection_class
        else:
            default_factory_type.fail()

        class MyClass(dc_decl_base):
            __tablename__ = "myclass"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)

            if plain_type is dict:
                things: Mapped[Dict[str, Thing]] = relationship(
                    collection_class=collection_class,
                    default_factory=default_factory,
                )
            elif plain_type is list:
                things: Mapped[List[Thing]] = relationship(
                    collection_class=collection_class,
                    default_factory=default_factory,
                    order_by=Thing.id,
                )
            elif plain_type is set:
                things: Mapped[Set[Thing]] = relationship(
                    collection_class=collection_class,
                    default_factory=default_factory,
                )

        dc_decl_base.metadata.create_all(testing.db)

        t1, t2 = Thing(name="t1"), Thing(name="t2")

        if plain_type is dict:
            expected = {"t1": t1, "t2": t2}
        else:
            expected = plain_type([t1, t2])

        m1 = MyClass()
        m2 = MyClass(things=plain_type(expected))

        is_true(isinstance(m1.things, collection_class))
        is_true(isinstance(m2.things, collection_class))
        eq_([m1.things, m2.things], [plain_type(), expected])

        with Session(testing.db) as sess:
            sess.add_all([m1, m2])
            sess.commit()

            is_true(isinstance(m1.things, collection_class))
            is_true(isinstance(m2.things, collection_class))
            eq_([m1.things, m2.things], [plain_type(), expected])

    @testing.variation("factory_type", ["ordering_list", "function"])
    @testing.variation("default_factory_type", ["plain", "exact"])
    def test_default_factory_function_collection(
        self, dc_decl_base, factory_type, default_factory_type
    ):
        """test #13818"""

        class MyList(list):
            pass

        class Thing(dc_decl_base):
            __tablename__ = "thing"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            my_id: Mapped[int] = mapped_column(
                ForeignKey("myclass.id"), init=False
            )
            position: Mapped[Optional[int]] = mapped_column(init=False)
            name: Mapped[str]

        if factory_type.ordering_list:
            collection_class = ordering_list("position")
            expected_cls = OrderingList
        elif factory_type.function:

            def collection_class():
                return MyList()

            expected_cls = MyList
        else:
            factory_type.fail()

        if default_factory_type.plain:
            default_factory = list
        elif default_factory_type.exact:
            default_factory = collection_class
        else:
            default_factory_type.fail()

        class MyClass(dc_decl_base):
            __tablename__ = "myclass"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)

            things: Mapped[List[Thing]] = relationship(
                collection_class=collection_class,
                default_factory=default_factory,
                order_by=Thing.position,
            )

        dc_decl_base.metadata.create_all(testing.db)

        t1, t2 = Thing(name="t1"), Thing(name="t2")

        m1 = MyClass()
        m2 = MyClass(things=[t1, t2])

        is_true(isinstance(m1.things, expected_cls))
        is_true(isinstance(m2.things, expected_cls))
        eq_([m1.things, m2.things], [[], [t1, t2]])

        with Session(testing.db) as sess:
            sess.add_all([m1, m2])
            sess.commit()

            m2.things.append(Thing(name="t3"))
            sess.commit()

            eq_(
                sess.execute(
                    select(Thing.name, Thing.position).order_by(Thing.id)
                ).all(),
                (
                    [("t1", 0), ("t2", 1), ("t3", 2)]
                    if factory_type.ordering_list
                    else [("t1", None), ("t2", None), ("t3", None)]
                ),
            )


class SynonymDescriptorDefaultTest(AssertsCompiledSQL, fixtures.TestBase):
    """test new behaviors for synonyms given dataclasses descriptor defaults
    introduced in 2.1.  Related to #12168"""

    __dialect__ = "default"

    @testing.fixture(params=[True, False])
    def dc_decl_base(self, request, metadata):
        _md = metadata

        udd = request.param

        class Base(MappedAsDataclass, DeclarativeBase):
            use_descriptor_defaults = udd

            if not use_descriptor_defaults:
                _sa_disable_descriptor_defaults = True

            metadata = _md
            type_annotation_map = {
                str: String().with_variant(
                    String(50), "mysql", "mariadb", "oracle"
                )
            }

        yield Base
        Base.registry.dispose()

    def test_syn_matches_col_default(
        self, dc_decl_base: Type[MappedAsDataclass]
    ):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)
            some_int: Mapped[int] = mapped_column(default=7, init=False)
            some_syn: Mapped[int] = synonym("some_int", default=7)

        a1 = A()
        eq_(a1.some_syn, 7)
        eq_(a1.some_int, 7)

        a1 = A(some_syn=10)
        eq_(a1.some_syn, 10)
        eq_(a1.some_int, 10)

    @testing.variation("some_int_init", [True, False])
    def test_syn_does_not_match_col_default(
        self, dc_decl_base: Type[MappedAsDataclass], some_int_init
    ):
        with (
            expect_raises_message(
                exc.ArgumentError,
                "Synonym 'some_syn' default argument 10 must match the "
                "dataclasses default value of proxied object 'some_int', "
                "currently 7",
            )
            if dc_decl_base.use_descriptor_defaults
            else contextlib.nullcontext()
        ):

            class A(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                some_int: Mapped[int] = mapped_column(
                    default=7, init=bool(some_int_init)
                )
                some_syn: Mapped[int] = synonym("some_int", default=10)

    @testing.variation("some_int_init", [True, False])
    def test_syn_requires_col_default(
        self, dc_decl_base: Type[MappedAsDataclass], some_int_init
    ):
        with (
            expect_raises_message(
                exc.ArgumentError,
                "Synonym 'some_syn' default argument 10 must match the "
                "dataclasses default value of proxied object 'some_int', "
                "currently not set",
            )
            if dc_decl_base.use_descriptor_defaults
            else contextlib.nullcontext()
        ):

            class A(dc_decl_base):
                __tablename__ = "a"

                id: Mapped[int] = mapped_column(primary_key=True, init=False)
                some_int: Mapped[int] = mapped_column(init=bool(some_int_init))
                some_syn: Mapped[int] = synonym("some_int", default=10)

    @testing.variation("intermediary_init", [True, False])
    @testing.variation("some_syn_2_first", [True, False])
    def test_syn_matches_syn_default_one(
        self,
        intermediary_init,
        some_syn_2_first,
        dc_decl_base: Type[MappedAsDataclass],
    ):
        class A(dc_decl_base):
            __tablename__ = "a"

            id: Mapped[int] = mapped_column(primary_key=True, init=False)

            if some_syn_2_first:
                some_syn_2: Mapped[int] = synonym("some_syn", default=7)

            some_int: Mapped[int] = mapped_column(default=7, init=False)
            some_syn: Mapped[int] = synonym(
                "some_int", default=7, init=bool(intermediary_init)
            )

            if not some_syn_2_first:
                some_syn_2: Mapped[int] = synonym("some_syn", default=7)

        a1 = A()
        eq_(a1.some_syn_2, 7)
        eq_(a1.some_syn, 7)
        eq_(a1.some_int, 7)

        a1 = A(some_syn_2=10)

        if not A.use_descriptor_defaults:
            if some_syn_2_first:
                eq_(a1.some_syn_2, 7)
                eq_(a1.some_syn, 7)
                eq_(a1.some_int, 7)
            else:
                eq_(a1.some_syn_2, 10)
                eq_(a1.some_syn, 10)
                eq_(a1.some_int, 10)
        else:
            eq_(a1.some_syn_2, 10)
            eq_(a1.some_syn, 10)
            eq_(a1.some_int, 10)

        # here we have both some_syn and some_syn_2 in the constructor,
        # which makes absolutely no sense to do in practice.
        # the new 2.1 behavior we can see is better, however, having
        # multiple synonyms in a chain with dataclasses with more than one
        # of them in init is pretty much a bad idea
        if intermediary_init:
            a1 = A(some_syn_2=10, some_syn=12)
            if some_syn_2_first:
                eq_(a1.some_syn_2, 12)
                eq_(a1.some_syn, 12)
                eq_(a1.some_int, 12)
            else:
                eq_(a1.some_syn_2, 10)
                eq_(a1.some_syn, 10)
                eq_(a1.some_int, 10)


class UnmappedDataclassInstantiationTest(fixtures.TestBase):
    """Test warning emitted when directly instantiating unmapped dataclass
    mixins/abstracts (#10064).
    """

    def test_warn_on_unmapped_mixin_instantiation(self):
        class MyMixin(MappedAsDataclass):
            data: Mapped[str]

        with expect_warnings(
            r"Direct instantiation of unmapped dataclass 'MyMixin' "
            r"is not supported and will become an error in a future release\."
        ):
            m = MyMixin(data="foo")
            eq_(m.data, "foo")

    def test_warn_on_unmapped_abstract_instantiation(self):
        class Base(DeclarativeBase):
            pass

        class MyAbstract(MappedAsDataclass, Base):
            __abstract__ = True
            id: Mapped[int] = mapped_column(primary_key=True)
            data: Mapped[str]

        with expect_warnings(
            r"Direct instantiation of unmapped dataclass 'MyAbstract' "
            r"is not supported and will become an error in a future release\."
        ):
            a = MyAbstract(id=1, data="bar")
            eq_(a.id, 1)
            eq_(a.data, "bar")

    def test_no_warn_on_concrete_mapped_subclass(self):
        class Base(DeclarativeBase):
            pass

        class MyMixin(MappedAsDataclass):
            data: Mapped[str]

        class MyAbstract(MappedAsDataclass, Base):
            __abstract__ = True
            id: Mapped[int] = mapped_column(primary_key=True)

        class Concrete(MyAbstract, MyMixin):
            __tablename__ = "concrete"

        # Concrete subclass should instantiate cleanly with NO warnings
        c = Concrete(id=1, data="test")
        eq_(c.id, 1)
        eq_(c.data, "test")
