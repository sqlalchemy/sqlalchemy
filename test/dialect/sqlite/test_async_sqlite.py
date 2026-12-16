import asyncio
import os
from tempfile import mkstemp
import threading

from sqlalchemy import event
from sqlalchemy import exc
from sqlalchemy import testing
from sqlalchemy import text
from sqlalchemy.testing import async_test
from sqlalchemy.testing import config
from sqlalchemy.testing import eq_
from sqlalchemy.testing import expect_raises
from sqlalchemy.testing import expect_raises_message
from sqlalchemy.testing import fixtures
from sqlalchemy.testing import is_true
from sqlalchemy.testing import mock


class AiosqliteTest(fixtures.TestBase):
    __requires__ = ("async_dialect",)
    __only_on__ = "sqlite+aiosqlite"
    __backend__ = True

    @config.fixture()
    def file_engine(self, async_testing_engine):
        fd, name = mkstemp(suffix=".db")
        os.close(fd)
        try:
            yield async_testing_engine(
                url=config.db.url.set(database=name),
                options={"connect_args": {"timeout": 0.5}},
            )
        finally:
            os.unlink(name)

    @async_test
    async def test_cancel_during_execute_releases_lock(self, file_engine):
        """a cancelled execute() closes its driver cursor, so that the
        invalidated connection doesn't keep the database file locked.
        #13831"""

        entered = threading.Event()
        release = threading.Event()

        def block():
            # runs in aiosqlite's worker thread, holding the statement
            # in progress until the task awaiting it has been cancelled
            entered.set()
            release.wait(10)
            return 1

        @event.listens_for(file_engine.sync_engine, "connect")
        def connect(dbapi_connection, connection_record):
            dbapi_connection.create_function("block", 0, block)

        async with file_engine.begin() as conn:
            await conn.execute(text("create table t (x integer)"))
            await conn.execute(text("insert into t (x) values (1)"))

        async def read():
            async with file_engine.connect() as conn:
                await conn.execute(text("select x, block() from t"))

        task = asyncio.create_task(read())
        for _ in range(1000):
            if entered.is_set():
                break
            await asyncio.sleep(0.01)
        is_true(entered.is_set())

        task.cancel()
        release.set()
        with expect_raises(asyncio.CancelledError, check_context=False):
            await task

        async with file_engine.begin() as conn:
            await conn.execute(text("insert into t (x) values (2)"))
            result = await conn.execute(text("select x from t order by x"))
            eq_(result.scalars().all(), [1, 2])

        await file_engine.dispose()

    @testing.combinations(
        (asyncio.CancelledError, True),
        (asyncio.TimeoutError, True),
        (KeyboardInterrupt, True),
        (ZeroDivisionError, False),
        argnames="exception_cls, closed",
    )
    @testing.variation("server_side", [True, False])
    @testing.variation("executemany", [True, False])
    @async_test
    async def test_driver_cursor_closed_on_exit_exception(
        self,
        async_testing_engine,
        exception_cls,
        closed,
        server_side,
        executemany,
    ):
        """the driver cursor is closed when an exit exception, including
        those that are Exception subclasses, interrupts execution.  #13831"""

        engine = async_testing_engine()

        closes = []

        class DriverCursor:
            description = None

            async def execute(self, *arg):
                raise exception_cls()

            async def executemany(self, *arg):
                raise exception_cls()

            async def close(self):
                closes.append(True)

        driver_cursor = DriverCursor()

        class DriverCursorCall:
            """stands in for what aiosqlite's Connection.cursor() returns,
            which may be awaited or used as an async context manager"""

            def __await__(self):
                yield from []
                return driver_cursor

            async def __aenter__(self):
                return driver_cursor

            async def __aexit__(self, *arg):
                pass

        def go(sync_conn):
            dbapi_connection = sync_conn.connection.dbapi_connection

            with mock.patch.object(
                dbapi_connection._connection, "cursor", DriverCursorCall
            ):
                cursor = dbapi_connection.cursor(server_side=bool(server_side))
                with expect_raises(exception_cls):
                    if executemany:
                        cursor.executemany("select ?", [(1,), (2,)])
                    else:
                        cursor.execute("select 1")

        async with engine.connect() as conn:
            await conn.run_sync(go)

        eq_(closes, [True] if closed else [])

        await engine.dispose()

    @testing.variation("use_file", [True, False])
    @testing.variation("method", ["commit", "rollback", "close"])
    @async_test
    async def test_closed_driver_connection_is_disconnect(
        self, async_testing_engine, file_engine, use_file, method
    ):
        """commit() and rollback() on a closed aiosqlite connection raise
        a disconnect error and invalidate the connection, rather than
        silently passing and returning the closed connection to the
        pool.  #13863"""

        if use_file:
            engine = file_engine
        else:
            engine = async_testing_engine()

        invalidated = []

        @event.listens_for(engine.sync_engine, "invalidate")
        def invalidate(dbapi_connection, connection_record, exception):
            invalidated.append(exception)

        conn = await engine.connect()
        await conn.execute(text("select 1"))

        raw_conn = await conn.get_raw_connection()
        await raw_conn.driver_connection.close()

        with expect_raises_message(
            exc.OperationalError, "no active connection"
        ):
            if method.commit:
                await conn.commit()
            elif method.rollback:
                await conn.rollback()
            elif method.close:
                # close() with a transaction in progress emits rollback()
                await conn.close()
            else:
                method.fail()

        eq_(len(invalidated), 1)
        await conn.close()

        async with engine.connect() as conn:
            eq_(await conn.scalar(text("select 1")), 1)

        await engine.dispose()
