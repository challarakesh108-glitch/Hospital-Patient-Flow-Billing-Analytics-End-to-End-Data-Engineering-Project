from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(name="gold_appointment_performance")
def gold_appointment_performance():


    df = spark.read.table("silver_appointments")


    completed = F.col("appointment_status") == "COMPLETED"


    df = (
        df
        .withColumn(
            "wait_minutes",
            F.when(
                completed,
                (
                    F.unix_timestamp("consultation_start") -
                    F.unix_timestamp("check_in_time")
                ) / 60
            )
        )
        .withColumn(
            "delay_minutes",
            F.when(
                completed,
                (
                    F.unix_timestamp("consultation_start") -
                    F.unix_timestamp("scheduled_time")
                ) / 60
            )
        )
        .withColumn(
            "consultation_minutes",
            F.when(
                completed,
                (
                    F.unix_timestamp("consultation_end") -
                    F.unix_timestamp("consultation_start")
                ) / 60
            )
        )
    )


    result = (
        df
        .groupBy(
            "appointment_date",
            "branch_id",
            "branch_name",
            "department"
        )
        .agg(
            F.count("appointment_id").alias("total_appointments"),
            F.sum(
                F.when(completed, 1).otherwise(0)
            ).alias("completed_appointments"),
            F.sum(
                F.when(F.col("appointment_status") == "NO_SHOW", 1)
                .otherwise(0)
            ).alias("no_show_appointments"),
            F.sum(
                F.when(F.col("appointment_status") == "CANCELLED", 1)
                .otherwise(0)
            ).alias("cancelled_appointments"),
            F.coalesce(
                F.sum("wait_minutes"), F.lit(0.0)
            ).alias("total_wait_minutes"),
            F.coalesce(
                F.sum("delay_minutes"), F.lit(0.0)
            ).alias("total_delay_minutes"),
            F.coalesce(
                F.sum("consultation_minutes"), F.lit(0.0)
            ).alias("total_consultation_minutes")
        )
        .withColumn(
            "avg_wait_minutes",
            F.when(
                F.col("completed_appointments") > 0,
                F.round(
                    F.col("total_wait_minutes") /
                    F.col("completed_appointments"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "avg_delay_minutes",
            F.when(
                F.col("completed_appointments") > 0,
                F.round(
                    F.col("total_delay_minutes") /
                    F.col("completed_appointments"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "no_show_rate_percentage",
            F.when(
                F.col("total_appointments") > 0,
                F.round(
                    F.col("no_show_appointments") /
                    F.col("total_appointments") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result
