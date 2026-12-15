def multiply_two_step(spark, A, B):
    A.createOrReplaceTempView("matrix_a")
    B.createOrReplaceTempView("matrix_b")

    return spark.sql("""
        WITH partial_products AS (
            SELECT
                A.row AS i,
                B.col AS j,
                A.value * B.value AS product

            FROM matrix_a AS A

            JOIN matrix_b AS B
                ON A.col = B.row
        )

        SELECT
            i AS row,
            j AS col,
            SUM(product) AS value

        FROM partial_products
        GROUP BY i, j
    """)