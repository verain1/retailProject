import pytest
from lib.Utils import get_spark_session
from lib.DataReader import read_customers, read_orders
from lib.DataManipulation import filter_closed_orders, count_orders_state, filter_orders_generic
from lib.ConfigReader import get_app_config
from conftest import spark


def test_read_customers_df(spark):
    customers_count = read_customers(spark, "LOCAL").count()
    assert customers_count == 12435

def test_read_orders_df(spark):
    orders_count = read_orders(spark, "LOCAL").count()
    assert orders_count == 68884


@pytest.mark.transformation
def test_filter_closed_orders(spark):
    orders_df = read_orders(spark, "LOCAL")
    res_filter = filter_closed_orders(orders_df).count()
    assert res_filter == 7556



def test_read_app_config():
    config = get_app_config("LOCAL")
    assert config["orders.file.path"] == "data/orders.csv"
    assert config["customers.file.path"] == "data/customers.csv"


@pytest.mark.transformation
def test_count_orders_state(spark, expected_results):
    cust_df = read_customers(spark, "LOCAL")
    actual_res = count_orders_state(cust_df)

    actual_res = actual_res.orderBy("state")
    expected_results = expected_results.orderBy("state")

    assert actual_res.collect() == expected_results.collect()
    # list == list 


# @pytest.mark.latest()
# def test_check_closed_count(spark):
#     orders_df = read_orders(spark, "LOCAL")
#     res_filter = filter_orders_generic(orders_df, "CLOSED").count()
#     assert res_filter == 7556

# @pytest.mark.latest()
# def test_check_pending_payment_count(spark):
#     orders_df = read_orders(spark, "LOCAL")
#     res_filter = filter_orders_generic(orders_df, "PENDING_PAYMENT").count()
#     assert res_filter == 15030

# @pytest.mark.latest()
# def test_check_complete_count(spark):
#     orders_df = read_orders(spark, "LOCAL")
#     res_filter = filter_orders_generic(orders_df, "COMPLETE").count()
#     assert res_filter == 22900

# TO PARAMETERIZE THE TESTS ABOVE, SO THAT WE CAN TEST MULTIPLE ORDER STATUS VALUES IN A SINGLE TEST FUNCTION.

# GENERIC VERSION:

@pytest.mark.parametrize(
        "status, expected_count",
        [("CLOSED", 7556),
         ("PENDING_PAYMENT", 15030),
         ("COMPLETE", 22900)]
)
@pytest.mark.latest()
def test_check_count(spark, status, expected_count):
    orders_df = read_orders(spark, "LOCAL")
    res_filter = filter_orders_generic(orders_df, status).count()
    assert res_filter == expected_count
