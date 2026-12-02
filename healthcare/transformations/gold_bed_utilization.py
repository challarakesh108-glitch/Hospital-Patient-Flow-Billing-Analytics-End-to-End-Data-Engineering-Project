from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(name="gold_bed_utilization")
def gold_bed_utilization():


    df = spark.read.table("silver_admissions")


    discharged = F.col("admission_status") == "DISCHARGED"


    df = (
        df
        .withColumn(
            "admission_date",
            F.to_date("admission_time")
        )
        .withColumn(
            "stay_hours",
            F.when(
                discharged,
                (
                    F.unix_timestamp("discharge_time") -
                    F.unix_timestamp("admission_time")
                ) / 3600
            )
        )
    )


    result = (
        df
        .groupBy(
            "admission_date",
            "branch_id",
            "branch_name",
            "ward_type"
        )
        .agg(
            F.count("admission_id").alias("total_admissions"),
            F.countDistinct("bed_id").alias("distinct_beds_used"),
            F.sum(
                F.when(discharged, 1).otherwise(0)
            ).alias("discharged_patients"),
            F.sum(
                F.when(F.col("admission_status") == "ADMITTED", 1)
                .otherwise(0)
            ).alias("currently_admitted"),
            F.coalesce(
                F.sum("stay_hours"), F.lit(0.0)
            ).alias("total_stay_hours")
        )
        .withColumn(
            "avg_length_of_stay_hours",
            F.when(
                F.col("discharged_patients") > 0,
                F.round(
                    F.col("total_stay_hours") /
                    F.col("discharged_patients"),
                    2
                )
            ).otherwise(0)
        )
    )


    return result
