from sqlalchemy import testing
from sqlalchemy.testing import exclusions
from sqlalchemy.testing import fixtures


class CombinationsExclusionsTest(fixtures.TestBase):
    @testing.combinations(
        (
            "excluded",
            exclusions.fails_if(lambda: True, "parameter set fails"),
        ),
        ("not_excluded",),
        argnames="name",
    )
    @exclusions.open()
    def test_exclusions_per_parameter_set(self, name):
        """test #13845; the exclusions of the first parameter set are
        applied to it only, not to the parameter set that runs after it,
        including when the test function has exclusions of its own"""

        if name == "excluded":
            raise AssertionError("expected failure")
