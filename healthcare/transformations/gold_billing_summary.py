from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(name="gold_billing_summary")
def gold_billing_summary():


    billing = spark.read.table("silver_billing")


    patients = spark.read.table("silver_patients")


    df = billing.join(
        patients.select(
            "patient_id",
            "insurance_type"
        ),
        on="patient_id",
        how="left"
    )


    df = (
        df
        .withColumn(
            "insurance_type",
            F.coalesce(F.col("insurance_type"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "outstanding_amount",
            F.round(
                F.col("total_amount") -
                F.col("insurance_covered") -
                F.col("amount_paid"),
                2
            )
        )
    )


    result = (
        df
        .groupBy(
            "bill_date",
            "branch_id",
            "branch_name",
            "bill_type",
            "insurance_type"
        )
        .agg(
            F.count("bill_id").alias("total_bills"),
            F.round(
                F.sum("total_amount"), 2
            ).alias("total_billed_amount"),
            F.round(
                F.sum("insurance_covered"), 2
            ).alias("total_insurance_covered"),
            F.round(
                F.sum("amount_paid"), 2
            ).alias("total_patient_paid"),
            F.round(
                F.sum("outstanding_amount"), 2
            ).alias("total_outstanding_amount"),
            F.sum(
                F.when(F.col("payment_status") != "PAID", 1)
                .otherwise(0)
            ).alias("unpaid_or_partial_bills")
        )
        .withColumn(
            "collection_rate_percentage",
            F.when(
                F.col("total_billed_amount") > 0,
                F.round(
                    (
                        F.col("total_insurance_covered") +
                        F.col("total_patient_paid")
                    ) /
                    F.col("total_billed_amount") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result
