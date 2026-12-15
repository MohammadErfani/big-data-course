def multiply_one_step(spark, A, B, m, p):
    A.createOrReplaceTempView("matrix_a")
    B.createOrReplaceTempView("matrix_b")

    return spark.sql(f"""
        WITH mapped AS (
            SELECT
                row AS i,
                EXPLODE(SEQUENCE(0, {p - 1})) AS j,
                col AS k,
                value,
                'A' AS source
            FROM matrix_a

            UNION ALL

            SELECT
                EXPLODE(SEQUENCE(0, {m - 1})) AS i,
                col AS j,
                row AS k,
                value,
                'B' AS source
            FROM matrix_b
        ),

        grouped AS (
            SELECT
                i,
                j,
                COLLECT_LIST(
                    NAMED_STRUCT(
                        'k', k,
                        'value', value,
                        'source', source
                    )
                ) AS elements
            FROM mapped
            GROUP BY i, j
        ),

        separated AS (
            SELECT
                i,
                j,
                FILTER(
                    elements, x -> x.source = 'A'
                ) AS a_elements,

                MAP_FROM_ENTRIES(
                    TRANSFORM(
                        FILTER(elements, x -> x.source = 'B'),
                        x -> STRUCT(x.k, x.value)
                    )
                ) AS b_elements

            FROM grouped
        )

        SELECT
            i AS row,
            j AS col,
            AGGREGATE(
                a_elements,
                CAST(0 AS BIGINT),
                (acc, a) -> acc + a.value *
                    COALESCE(ELEMENT_AT(b_elements, a.k), 0)
            ) AS value
        FROM separated
    """)