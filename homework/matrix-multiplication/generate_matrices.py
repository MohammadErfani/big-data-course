import csv
import random
from pathlib import Path


def generate_matrix(path, rows, cols):
    with open(path, "w", newline="") as file:
        writer = csv.writer(file)
        writer.writerow(["row", "col", "value"])

        for i in range(rows):
            for j in range(cols):
                writer.writerow([
                    i, j, random.randint(1, 10)
                ])


if __name__ == "__main__":
    Path("input").mkdir(exist_ok=True)

    random.seed(42)

    m, n, p = 2, 3, 2

    generate_matrix("input/A.csv", m, n)
    generate_matrix("input/B.csv", n, p)