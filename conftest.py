import pytest
from lib.Utils import get_spark_session

# THIS DOESNT RELEASE THE RESOURCES AFTER TESTS ARE DONE, SO IT LEADS TO MEMORY LEAKS
# @pytest.fixture
# def spark():
#     return get_spark_session("LOCAL")
    

@pytest.fixture
def spark():
    """Creates spark session for testing and releases resources after tests are done."""
    spark_session = get_spark_session("LOCAL")
    yield spark_session
    spark_session.stop()

@pytest.fixture
def expected_results(spark):
    """Creates expected results for count_orders_state test."""
    res_schema = "state string, cust_count int"
    return spark.read \
        .format("csv") \
        .option("header", "true") \
        .schema(res_schema) \
        .load("data/test_result/state_aggregate.csv")