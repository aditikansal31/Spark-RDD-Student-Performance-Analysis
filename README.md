# Assignment 1: Student Academic Performance Analysis Using Apache Spark RDDs

## Overview
This assignment demonstrates Scala programming and distributed data processing using Apache Spark Resilient Distributed Datasets (RDDs) on university student academic records.

## Contents
- `StudentPerformanceRDD.scala` — Scala Spark application defining the `Student` case class, RDD transformations/actions, lazy evaluation verification with accumulators, and DAG lineage inspection (`toDebugString`).
- `students.csv` — Kaggle *Student Information Dataset* (`zeeshier/student-information-dataset`, 200 records).
- `main.tex` — LaTeX lab report with code, tables, terminal screenshots, and observations.
- `a1_terminal_1.png`, `a1_terminal_2.png` — Execution output screenshots.
- `Assignment_1.zip` — Overleaf-ready archive.

## Key Results
- **Total Students:** 200 across 5 departments (Physics: 51, Chemistry: 46, Computer Science: 46, Mathematics: 30, Biology: 27).
- **Students Scoring > 75 Marks:** 105 / 200 (52.5%).
- **Overall Average Marks:** 75.70 (Highest departmental average: Physics at 78.10).
- **Top Scorer:** Peter Day (ID: 7637, Mathematics, Semester 3) with 99.75 marks (GPA: 3.99).
