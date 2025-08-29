from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType, FloatType
import pyspark.sql.functions as F

MYSQL_URL = "jdbc:mysql://mysql:3308/olist_db" 
MYSQL_PROPERTIES = {
    "user": "test",
    "password": "test",
    "driver": "com.mysql.cj.jdbc.Driver"
}


## this function defines the schema for each table in the dataset
def define_schema():
    # Define schemas for each table
    orderItemsSchema = F.StructType([
        StructField("order_id", StringType(), True),
        StructField("order_item_id", IntegerType(), True),
        StructField("product_id", StringType(), True),
        StructField("seller_id", StringType(), True),
        StructField("shipping_limit_date", TimestampType(), True),
        StructField("price", FloatType(), True),
        StructField("freight_value", FloatType(), True)])

    orderPaymentsSchema = F.StructType([
        StructField("order_id", StringType(), True),
        StructField("payment_sequential", IntegerType(), True),
        StructField("payment_type", StringType(), True),
        StructField("payment_installments", IntegerType(), True),
        StructField("payment_value", FloatType(), True)
    ])

    ordersSchema = F.StructType([ 
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_status", StringType(), True),
        StructField("order_purchase_timestamp", TimestampType(), True),
        StructField("order_approved_at", TimestampType(), True),
        StructField("order_delivered_carrier_date", TimestampType(), True),
        StructField("order_delivered_customer_date", TimestampType(), True),
        StructField("order_estimated_delivery_date", TimestampType(), True)
    ])

    productSchema = F.StructType([ 
        StructField("product_id", StringType(), True),
        StructField("product_category_name", StringType(), True),
        StructField("product_name_lenght", IntegerType(), True),
        StructField("product_description_lenght", IntegerType(), True),
        StructField("product_photos_qty", IntegerType(), True),
        StructField("product_weight_g", FloatType(), True),
        StructField("product_length_cm", FloatType(), True),
        StructField("product_height_cm", FloatType(), True),
        StructField("product_width_cm", FloatType(), True)
    ])

    productCategorySchema = F.StructType([ 
        StructField("product_category_name", StringType(), True),
        StructField("product_category_name_english", StringType(), True)
    ])

    sellerSchema = F.StructType([ 
        StructField("seller_id", StringType(), True),
        StructField("seller_zip_code_prefix", IntegerType(), True),
        StructField("seller_city", StringType(), True),
        StructField("seller_state", StringType(), True)
    ])

    customerSchema = F.StructType([ 
        StructField("customer_id", StringType(), True),
        StructField("customer_unique_id", StringType(), True),
        StructField("customer_zip_code_prefix", IntegerType(), True),
        StructField("customer_city", StringType(), True),
        StructField("customer_state", StringType(), True)
    ])

    geolocationSchema = F.StructType([ 
        StructField("geolocation_zip_code_prefix", IntegerType(), True),
        StructField("geolocation_lat", FloatType(), True),
        StructField("geolocation_lng", FloatType(), True),
        StructField("geolocation_city", StringType(), True),
        StructField("geolocation_state", StringType(), True)
    ])
    return (orderItemsSchema, orderPaymentsSchema, ordersSchema, productSchema, productCategorySchema, sellerSchema, customerSchema, geolocationSchema)

## This function reads the data from the csv files and returns a dataframe for each table
def read_data(spark, orderItemsSchema, orderPaymentsSchema, ordersSchema, productSchema, productCategorySchema, sellerSchema, customerSchema, geolocationSchema):

    data_paths = {
        "customers": "/home/jovyan/work/data/olist_customers_dataset.csv",
        "geolocations": "/home/jovyan/work/data/olist_geolocation_dataset.csv",
        "order_items": "/home/jovyan/work/data/olist_order_items_dataset.csv",
        "order_payments": "/home/jovyan/work/data/olist_order_payments_dataset.csv",
        "orders": "/home/jovyan/work/data/olist_orders_dataset.csv",
        "products": "/home/jovyan/work/data/olist_products_dataset.csv",
        "sellers": "/home/jovyan/work/data/olist_sellers_dataset.csv",
        "product_category": "/home/jovyan/work/data/product_category_name_translation.csv"
    }

    customers_df = spark.read.option("header", "true").schema(customerSchema).csv(data_paths["customers"])
    geolocations_df = spark.read.option("header", "true").schema(geolocationSchema).csv(data_paths["geolocations"])
    orderItems_df = spark.read.option("header", "true").schema(orderItemsSchema).csv(data_paths["order_items"])
    orderPayments_df = spark.read.option("header", "true").schema(orderPaymentsSchema).csv(data_paths["order_payments"])
    orders_df = spark.read.option("header", "true").schema(ordersSchema).csv(data_paths["orders"])
    products_df = spark.read.option("header", "true").schema(productSchema).csv(data_paths["products"])
    sellers_df = spark.read.option("header", "true").schema(sellerSchema).csv(data_paths["sellers"])
    productCategory_df = spark.read.option("header", "true").schema(productCategorySchema).csv(data_paths["product_category"])  
    return (customers_df, geolocations_df, orderItems_df, orderPayments_df, orders_df, products_df, sellers_df, productCategory_df)

# This function adds an index column to a dataframe (used for product category table)
def add_index_column(df):
    return df.withColumn("index", F.monotonically_increasing_id())

# This function replaces the product category name with the corresponding index from the product category table
def replace_values(df1, df2):
    df_joined = df1.join(df2, df1.product_category_name == df2.product_category_name, how="left")
    df_cleaned = df_joined.select("product_id", "index", "product_name_lenght", "product_description_lenght", "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm")
    df_final = df_cleaned.withColumnRenamed("index", "product_category_id")
    return df_final

from pyspark.sql import functions as F

def join_data_cleaner(df_customer, df_seller, df_geo):
    # Rename columns to have a consistent join key
    df_geo_renamed = df_geo.withColumnRenamed("geolocation_zip_code_prefix", "zip_code_prefix")
    df_customer_renamed = df_customer.withColumnRenamed("customer_zip_code_prefix", "zip_code_prefix")
    df_seller_renamed = df_seller.withColumnRenamed("seller_zip_code_prefix", "zip_code_prefix")

    # Use the cleaner 'on' syntax
    customer_final = df_customer_renamed.join(df_geo_renamed, on="zip_code_prefix", how="left")
    customer_final = customer_final.select("customer_id", "customer_unique_id", "customer_city","customer_state", "geolocation_lat", "geolocation_lng")
    seller_final = df_seller_renamed.join(df_geo_renamed, on="zip_code_prefix", how="left")
    seller_final = seller_final.select("seller_id", "seller_city", "seller_state", "geolocation_lat", "geolocation_lng")

    return (customer_final, seller_final)

# def ensure_table_exists(spark):
#     """Vérifie que la table MySQL existe"""
#     try:
#         spark.read \
#             .format("jdbc") \
#             .option("url", MYSQL_URL) \
#             .option("dbtable", "stock_moving_averages") \
#             .option("user", MYSQL_PROPERTIES["user"]) \
#             .option("password", MYSQL_PROPERTIES["password"]) \
#             .load() \
#             .limit(1) \
#             .collect()
#     except Exception as e:
#         print(f"Table might not exist, attempting to create: {str(e)}")

def extract(spark, path, schema):
    schema = define_schema()
    dataframes = read_data(spark, *schema)
    return dataframes

def transform(dataframes):
    customers_df, geolocations_df, orderItems_df, orderPayments_df, orders_df, products_df, sellers_df, productCategory_df = dataframes
    productCategory_df = add_index_column(productCategory_df)
    products_df = replace_values(products_df, productCategory_df)
    customers_df, sellers_df = join_data_cleaner(customers_df, sellers_df, geolocations_df)
    return (customers_df, geolocations_df, orderItems_df, orderPayments_df, orders_df, products_df, sellers_df, productCategory_df)

def load(customers_df, geolocations_df, orderItems_df, orderPayments_df, orders_df, products_df, sellers_df, productCategory_df):
    # Save transformed data to Parquet files
    customers_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/customers")
    geolocations_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/geolocations")
    orderItems_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/order_items")
    orderPayments_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/order_payments")
    orders_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/orders")
    products_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/products")
    sellers_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/sellers")
    productCategory_df.write.mode("overwrite").parquet("/home/jovyan/work/data/landing/product_category")



def main():
    spark = SparkSession.builder \
    .appName("MySQL Connection") \
    .getOrCreate()
    # .config("spark.jars.packages", "mysql:mysql-connector-java:8.0.30") \
    
    dataframes = extract(spark, None, None)
    customers_df, geolocations_df, orderItems_df, orderPayments_df, orders_df, products_df, sellers_df, productCategory_df = transform(dataframes)
    customers_df.show(5)
    sellers_df.show(5)
    # Stop the Spark session
    spark.stop()
    

if __name__ == "__main__":
    main()