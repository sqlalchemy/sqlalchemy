from unittest import mock

from sqlalchemy import testing
from sqlalchemy.engine import url as sa_url
from sqlalchemy.testing import eq_
from sqlalchemy.testing import fixtures
from sqlalchemy.testing import provision


class GenerateDBURLsTest(fixtures.TestBase):
    """test the expansion of --dburi / --dbdriver into configured URLs"""

    db_urls = [
        "postgresql+psycopg2://scott:tiger@db1/test",
        "postgresql+psycopg2://scott:tiger@db2/test",
        "postgresql+psycopg2://scott:tiger@db3/test",
    ]

    @testing.fixture(autouse=True)
    def _clear_driver_urls(self):
        with mock.patch.dict(provision._driver_urls, clear=True):
            yield

    def _hosts(self, urls):
        return [(url.get_driver_name(), url.host) for url in urls]

    def _generate(self, extra_drivers):
        return (
            self._hosts(
                provision.generate_db_urls(self.db_urls, extra_drivers)
            ),
            self._hosts(
                provision.generate_per_driver_db_urls(
                    self.db_urls, extra_drivers
                )
            ),
        )

    def test_extra_driver_placed_on_first_url(self):
        eq_(
            self._generate(["psycopg2", "asyncpg", "pg8000"]),
            (
                [
                    ("psycopg2", "db1"),
                    ("asyncpg", "db1"),
                    ("pg8000", "db1"),
                    ("psycopg2", "db2"),
                    ("psycopg2", "db3"),
                ],
                [
                    ("asyncpg", "db2"),
                    ("pg8000", "db2"),
                    ("asyncpg", "db3"),
                    ("pg8000", "db3"),
                ],
            ),
        )

    def test_extra_driver_query_string(self):
        eq_(
            [
                url.render_as_string()
                for url in provision.generate_db_urls(
                    self.db_urls[0:1], ["asyncpg?some_option=a_value"]
                )
            ],
            [
                "postgresql+psycopg2://scott:***@db1/test",
                "postgresql+asyncpg://scott:***@db1/test"
                "?some_option=a_value",
            ],
        )

    def test_preferred_url(self):
        def prefer(url, driver):
            return driver != "asyncpg" or url.host == "db2"

        with mock.patch.dict(
            provision.prefer_url_for_driver.fns, {"postgresql": prefer}
        ):
            eq_(
                self._generate(["asyncpg", "pg8000"]),
                (
                    [
                        ("psycopg2", "db1"),
                        ("pg8000", "db1"),
                        ("psycopg2", "db2"),
                        ("asyncpg", "db2"),
                        ("psycopg2", "db3"),
                    ],
                    [
                        ("asyncpg", "db1"),
                        ("pg8000", "db2"),
                        ("asyncpg", "db3"),
                        ("pg8000", "db3"),
                    ],
                ),
            )

    def test_no_preferred_url_uses_first_accepted(self):
        def prefer(url, driver):
            return driver != "asyncpg"

        with mock.patch.dict(
            provision.prefer_url_for_driver.fns, {"postgresql": prefer}
        ):
            eq_(
                self._generate(["asyncpg"]),
                (
                    [
                        ("psycopg2", "db1"),
                        ("asyncpg", "db1"),
                        ("psycopg2", "db2"),
                        ("psycopg2", "db3"),
                    ],
                    [("asyncpg", "db2"), ("asyncpg", "db3")],
                ),
            )

    def test_rejected_url(self):
        generate_driver_url = provision.generate_driver_url.fns["*"]

        def reject_db1(url, driver, query_str):
            if driver == "asyncpg" and url.host == "db1":
                return None
            return generate_driver_url(url, driver, query_str)

        with mock.patch.dict(
            provision.generate_driver_url.fns, {"postgresql": reject_db1}
        ):
            eq_(
                self._generate(["asyncpg"]),
                (
                    [
                        ("psycopg2", "db1"),
                        ("psycopg2", "db2"),
                        ("asyncpg", "db2"),
                        ("psycopg2", "db3"),
                    ],
                    [("asyncpg", "db3")],
                ),
            )

    def test_dburi_drivers_used_with_each_url(self):
        self.db_urls = [
            "postgresql+psycopg2://scott:tiger@db1/test",
            "postgresql+asyncpg://scott:tiger@db2/test",
        ]
        eq_(
            self._generate([]),
            (
                [("psycopg2", "db1"), ("asyncpg", "db2")],
                [("asyncpg", "db1"), ("psycopg2", "db2")],
            ),
        )

    def test_backends_kept_separate(self):
        self.db_urls = [
            "postgresql+psycopg2://scott:tiger@db1/test",
            "sqlite:///file1.db",
        ]
        eq_(
            self._generate(["asyncpg", "aiosqlite"]),
            (
                [
                    ("psycopg2", "db1"),
                    ("asyncpg", "db1"),
                    ("pysqlite", None),
                    ("aiosqlite", None),
                ],
                [],
            ),
        )

    def test_url_objects(self):
        # the plugin passes strings; URL objects work the same way
        eq_(
            self._hosts(
                provision.generate_db_urls(
                    [sa_url.make_url(u) for u in self.db_urls[0:2]],
                    ["asyncpg"],
                )
            ),
            [("psycopg2", "db1"), ("asyncpg", "db1"), ("psycopg2", "db2")],
        )
