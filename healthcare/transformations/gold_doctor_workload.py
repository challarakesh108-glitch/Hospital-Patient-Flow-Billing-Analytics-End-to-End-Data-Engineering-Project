from pyspark import pipelines as dp


from pyspark.sql import functions as F
from pyspark.sql.window import Window

@dp.materialized_view(name="gold_doctor_workload")
def gold_doctor_workload():


    df = spark.read.table("silver_appointments")


    completed = F.col("appointment_status") == "COMPLETED"


    df = df.withColumn(
        "consultation_minutes",
        F.when(
            completed,
            (
                F.unix_timestamp("consultation_end") -
                F.unix_timestamp("consultation_start")
            ) / 60
        )
    )


    result = (
        df
        .groupBy(
            "doctor_id",
            "doctor_name",
            "department",
            "branch_id",
            "branch_name"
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
            F.countDistinct(
                F.when(completed, F.col("patient_id"))
            ).alias("unique_patients_seen"),
            F.coalesce(
                F.sum("consultation_minutes"), F.lit(0.0)
            ).alias("total_consultation_minutes")
        )
        .withColumn(
            "avg_consultation_minutes",
            F.when(
                F.col("completed_appointments") > 0,
                F.round(
                    F.col("total_consultation_minutes") /
                    F.col("completed_appointments"),
                    2
                )
            ).otherwise(0)
        )
        .withColumn(
            "completion_rate_percentage",
            F.when(
                F.col("total_appointments") > 0,
                F.round(
                    F.col("completed_appointments") /
                    F.col("total_appointments") * 100,
                    2
                )
            ).otherwise(0)
        )
    )


    return result
