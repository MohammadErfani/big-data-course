# Matrix Multiplication Using Spark SQL and MapReduce

This project implements matrix multiplication using Apache Spark and Python. Two approaches based on the MapReduce programming model are implemented using Spark SQL, without directly using RDDs.

## Algorithms

- **One-step MapReduce:** Matrix elements are distributed based on the coordinates of the output matrix. Each output element is calculated in a single logical MapReduce round.
- **Two-step MapReduce:** Matrix elements are joined based on their common index to calculate partial products. These products are then grouped and summed to calculate the final matrix elements.

## Project Structure

```text
matrix-multiplication/
├── input/
│   ├── A.csv
│   └── B.csv
├── output/
│   ├── one_step/
│   └── two_step/
├── generate_matrices.py
├── matrix_io.py
├── one_step.py
├── two_step.py
├── main.py
├── requirements.txt
├── .gitignore
└── README.md
```

| File                   | Description                                             |
| ---------------------- | ------------------------------------------------------- |
| `generate_matrices.py` | Generates random matrices with configurable dimensions  |
| `matrix_io.py`         | Handles matrix reading, writing and dimension detection |
| `one_step.py`          | Implements the one-step algorithm                       |
| `two_step.py`          | Implements the two-step algorithm                       |
| `main.py`              | Manages Spark initialization and algorithm execution    |
| `requirements.txt`     | Contains project dependencies                           |
| `input/`               | Contains input matrices                                 |
| `output/`              | Contains multiplication results                         |

## Generating Input Matrices

To generate random input matrices, run:

```bash
python generate_matrices.py
```

Matrix dimensions can be configured by modifying the following variables in `generate_matrices.py`:

```python
m, n, p = 2, 3, 2
```

- Matrix A: m × n
- Matrix B: n × p
- Result matrix C: m × p

Matrix generation is independent of the Spark implementation. Therefore, larger matrices can be generated without modifying the multiplication algorithms.

## Input Format

Matrices are stored as CSV files using Coordinate Format (COO). Each record represents a matrix element with its row index, column index and value.

All indices are zero-based.

Example:

```csv
row,col,value
0,0,2
0,1,1
0,2,5
1,0,4
1,1,4
1,2,3
```

The current implementation assumes dense, non-empty matrices with unique coordinates.

The number of columns in matrix A must equal the number of rows in matrix B.

## Installation and Execution

All commands should be executed from the project's root directory.

### Option 1: Using an Existing Spark Installation

If Apache Spark is already installed and `spark-submit` is available, run:

```bash
spark-submit main.py
```

If PySpark is already installed in your Python environment, you can also run the project directly:

```bash
python main.py
```

### Option 2: Using a Virtual Environment

If PySpark is not installed, create a Python virtual environment and install the required dependencies.

Create the virtual environment:

```bash
python3 -m venv .venv
```

Activate the environment on Linux or macOS:

```bash
source .venv/bin/activate
```

On Windows (PowerShell):

```powershell
.venv\Scripts\Activate.ps1
```

Install the dependencies:

```bash
pip install -r requirements.txt
```

Run the application:

```bash
python main.py
```

Note that installing PySpark through pip does not eliminate the requirement for a compatible Java installation.

## Selecting an Algorithm

Run both algorithms (default):

```bash
python main.py --algorithm both
```

Run the one-step algorithm:

```bash
python main.py --algorithm one-step
```

Run the two-step algorithm:

```bash
python main.py --algorithm two-step
```

To provide custom input files:

```bash
python main.py --a input/A.csv --b input/B.csv
```

All command-line arguments are also supported when using `spark-submit`:

```bash
spark-submit main.py --algorithm two-step
```

## Output

The results are stored in the following directories:

```text
output/one_step/
output/two_step/
```

Due to the distributed nature of Apache Spark, each output directory may contain multiple CSV files.

The order of output records is not guaranteed and does not affect the correctness of the results.

Existing output directories are overwritten when the corresponding algorithm is executed again.

## Example

Matrix A (2 × 3):

```text
2  1  5
4  4  3
```

Matrix B (3 × 2):

```text
2   9
2  10
7   1
```

Expected result (2 × 2):

```text
41  33
37  79
```

Expected CSV output:

```csv
row,col,value
0,0,41
0,1,33
1,0,37
1,1,79
```

Both algorithms should produce identical results, regardless of record ordering.

## Algorithm Comparison

For dense matrices A (m × n) and B (n × p):

| Property                       | One-step | Two-step      |
| ------------------------------ | -------- | ------------- |
| Logical MapReduce rounds       | 1        | 2             |
| Initial grouping key           | (i, j)   | k             |
| Final grouping key             | (i, j)   | (i, j)        |
| Theoretical communication cost | 2mnp     | mn + np + mnp |
| Arithmetic complexity          | O(mnp)   | O(mnp)        |
| Output dimensions              | m × p    | m × p         |

## Implementation Notes

- Both algorithms are implemented using Spark SQL.
- Matrix generation is independent of Spark.
- Matrix dimensions are automatically detected from the input files.
- Incompatible matrix dimensions are rejected before multiplication.
- Large input and output files are processed using Spark's distributed execution model.
- The communication costs and number of MapReduce rounds describe the theoretical algorithms. Actual Spark execution stages and network communication may differ due to query optimization.
