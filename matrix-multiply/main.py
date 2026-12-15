import argparse

from pyspark.sql import SparkSession

from matrix_io import (
    read_matrix,
    matrix_shape,
    write_matrix
)

from one_step import multiply_one_step
from two_step import multiply_two_step


def main():
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--algorithm",
        choices=["one-step", "two-step", "both"],
        default="both"
    )

    parser.add_argument("--a", default="input/A.csv")
    parser.add_argument("--b", default="input/B.csv")

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("MatrixMultiplication")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    try:
        A = read_matrix(spark, args.a)
        B = read_matrix(spark, args.b)

        m, n = matrix_shape(spark, A)
        n_b, p = matrix_shape(spark, B)

        if n != n_b:
            raise ValueError(
                "Incompatible matrix dimensions"
            )

        print(f"A: {m} x {n}")
        print(f"B: {n} x {p}")
        print(f"C: {m} x {p}")

        if args.algorithm in ["one-step", "both"]:
            result = multiply_one_step(
                spark, A, B, m, p
            )

            write_matrix(result, "output/one_step")

        if args.algorithm in ["two-step", "both"]:
            result = multiply_two_step(spark, A, B)

            write_matrix(result, "output/two_step")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()