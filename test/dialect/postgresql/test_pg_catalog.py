from sqlalchemy import select
from sqlalchemy.dialects.postgresql import base as postgresql
from sqlalchemy.dialects.postgresql import pg_catalog
from sqlalchemy.testing import AssertsCompiledSQL
from sqlalchemy.testing import fixtures


class TestPGCatalogInternalChar(fixtures.TestBase, AssertsCompiledSQL):
    __dialect__ = postgresql.dialect()

    def test_attgenerated_is_cast_to_text(self):
        self.assert_compile(
            select(pg_catalog.pg_attribute.c.attgenerated),
            "SELECT CAST(pg_catalog.pg_attribute.attgenerated AS TEXT) "
            "AS attgenerated FROM pg_catalog.pg_attribute",
        )
