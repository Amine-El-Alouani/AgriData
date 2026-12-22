
from getpass import getpass

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import ArrayType, MapType, StructType, UserDefinedType

# --------------------------------------------------
# CONFIGURATION
# --------------------------------------------------

GOLD_PATH = "/data/delta/gold"

TABLES = [
    "cube_irrigation",
    "daily_parcel",
    "irrigation_recommendations",
    "ml_features",
]

JDBC_URL = "jdbc:postgresql://agridata-postgres-1:5432/agridata"

JDBC_DRIVER = "org.postgresql.Driver"


def quote_column(name):
    """Protect column names containing special characters."""
    return F.col("`" + name.replace("`", "``") + "`")


def prepare_for_postgres(df, table_name):
    """
    Convert complex Spark columns into JSON strings
    so they can be stored in PostgreSQL.
    """
    for field in df.schema.fields:
        name = field.name
        data_type = field.dataType

        if isinstance(data_type, (ArrayType, MapType, StructType)):
            print(f"  Conversion JSON : {name}")
            df = df.withColumn(
                name,
                F.to_json(quote_column(name))
            )

        elif isinstance(data_type, UserDefinedType):
            if data_type.simpleString() == "vector":
                from pyspark.ml.functions import vector_to_array

                print(f"  Conversion vecteur : {name}")
                df = df.withColumn(
                    name,
                    F.to_json(vector_to_array(quote_column(name)))
                )
            else:
                raise TypeError(
                    f"Type Spark non pris en charge dans "
                    f"{table_name}.{name}: {data_type}"
                )

    return df


def main():

    print("=" * 60)
    print("EXPORT GOLD DELTA LAKE -> POSTGRESQL")
    print("=" * 60)

    password = getpass("Mot de passe PostgreSQL : ")

    spark = (
        SparkSession.builder
        .appName("AgriData-Gold-to-PostgreSQL")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # First phase: read and inspect all Gold tables.
    datasets = {}

    print("\nPHASE 1 - LECTURE ET VERIFICATION")

    for table in TABLES:

        path = f"{GOLD_PATH}/{table}"

        print(f"\nTable : {table}")
        print(f"Path  : {path}")

        df = (
            spark.read
            .format("delta")
            .load(path)
        )

        count = df.count()

        print(f"Nombre de lignes : {count}")
        print("Schema :")
        df.printSchema()

        datasets[table] = df

    # Second phase: export to PostgreSQL.
    print("\nPHASE 2 - EXPORT POSTGRESQL")

    for table, df in datasets.items():

        print(f"\nExport de {table}...")

        df = prepare_for_postgres(df, table)

        (
            df.write
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", f"public.{table}")
            .option("user", "agridata")
            .option("password", password)
            .option("driver", JDBC_DRIVER)
            .option("batchsize", "1000")
            .mode("overwrite")
            .save()
        )

        print(f"OK : {table} exportee")

    print("\n" + "=" * 60)
    print("EXPORT TERMINE")
    print("=" * 60)

    spark.stop()


if __name__ == "__main__":
    main()
