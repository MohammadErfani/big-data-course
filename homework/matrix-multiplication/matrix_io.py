def read_matrix(spark, path):
    return (
        spark.read
        .option("header", True)
        .schema("row INT, col INT, value LONG")
        .csv(path)
    )


def matrix_shape(spark, matrix):
    matrix.createOrReplaceTempView("shape_input")

    result = spark.sql("""
        SELECT
            MAX(row) + 1 AS rows,
            MAX(col) + 1 AS cols
        FROM shape_input
    """).first()

    return result.rows, result.cols


def write_matrix(matrix, path):
    (
        matrix.write
        .mode("overwrite")
        .option("header", True)
        .csv(path)
    )