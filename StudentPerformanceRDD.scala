import org.apache.spark.sql.SparkSession
import org.apache.spark.rdd.RDD
import java.time.LocalTime
import java.time.format.DateTimeFormatter

/**
 * Assignment 1: Scala Programming and Distributed Data Processing Using RDDs
 * Title: Student Academic Performance Analysis Using Apache Spark RDDs
 */
case class Student(
    studentId: Int,
    name: String,
    department: String,
    semester: Int,
    marks: Double
)

object StudentPerformanceRDD {

  private val timeFmt: DateTimeFormatter = DateTimeFormatter.ofPattern("HH:mm:ss.SSS")

  private def ts(): String = LocalTime.now().format(timeFmt)

  /** Maps GraduationYear (2024..2030) to an active university semester (2..8). */
  private def deriveSemester(graduationYear: Int): Int = {
    val sem = 8 - (graduationYear - 2024)
    math.max(1, math.min(8, sem))
  }

  /** Converts 4.0-scale GPA from students.csv to 100-point Marks (GPA * 25.0). */
  private def gpaToMarks(gpa: Double): Double = {
    math.round(gpa * 25.0 * 100.0) / 100.0
  }

  def main(args: Array[String]): Unit = {
    val csvPath = if (args.nonEmpty) args(0) else "students.csv"
    val keepUiSeconds = sys.env.getOrElse("SPARK_UI_HOLD_SECONDS", "0").toInt

    val spark = SparkSession
      .builder()
      .appName("Student Academic Performance Analysis - RDD")
      .master("local[*]")
      .config("spark.ui.enabled", "true")
      .config("spark.ui.port", "4040")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("WARN")

    println("=" * 75)
    println("ASSIGNMENT 1: STUDENT ACADEMIC PERFORMANCE ANALYSIS USING SPARK RDDs")
    println("=" * 75)
    println(s"Spark Version      : ${spark.version}")
    println(s"Master             : ${sc.master}")
    println(s"Default Parallelism: ${sc.defaultParallelism}")
    println(s"Spark UI URL       : ${sc.uiWebUrl.getOrElse("N/A")}")

    // -------------------------------------------------------------------------
    // Task 1 & 2: Load CSV, instantiate Student objects, and create RDD[Student]
    // -------------------------------------------------------------------------
    val rawLines = scala.io.Source.fromFile(csvPath, "UTF-8").getLines().toList
    val studentList: List[Student] = rawLines.drop(1).flatMap { line =>
      val cols = line.split(",").map(_.trim)
      if (cols.length >= 7) {
        val id = cols(0).toInt
        val name = cols(1)
        val dept = cols(4)
        val gpa = cols(5).toDouble
        val gradYear = cols(6).toInt
        Some(Student(id, name, dept, deriveSemester(gradYear), gpaToMarks(gpa)))
      } else {
        None
      }
    }

    val studentRDD: RDD[Student] = sc.parallelize(studentList, numSlices = 4)
    studentRDD.setName("StudentRDD")
    println(s"\nCreated StudentRDD with ${studentRDD.getNumPartitions} partitions.")

    // -------------------------------------------------------------------------
    // Task 3a: Display all student records (summary + sample & count)
    // -------------------------------------------------------------------------
    val allStudents = studentRDD.collect()
    println(s"\n--- Task 3a: All Student Records (Total: ${allStudents.length}) ---")
    println(f"${"ID"}%-6s | ${"Name"}%-22s | ${"Department"}%-17s | ${"Sem"}%3s | ${"Marks"}%6s")
    println("-" * 66)
    allStudents.take(15).foreach { s =>
      println(f"${s.studentId}%-6d | ${s.name}%-22s | ${s.department}%-17s | ${s.semester}%3d | ${s.marks}%6.2f")
    }
    println(s"... (${allStudents.length - 15} additional student records omitted from console preview)")

    // -------------------------------------------------------------------------
    // Task 3b: Filter students who scored more than 75 marks
    // -------------------------------------------------------------------------
    val highScorersRDD = studentRDD.filter(_.marks > 75.0)
    highScorersRDD.setName("HighScorers_GT75")
    val highScorers = highScorersRDD.sortBy(-_.marks).collect()
    println(s"\n--- Task 3b: Students Scoring > 75 Marks (Count: ${highScorers.length} / ${allStudents.length}) ---")
    println(f"${"ID"}%-6s | ${"Name"}%-22s | ${"Department"}%-17s | ${"Sem"}%3s | ${"Marks"}%6s")
    println("-" * 66)
    highScorers.take(10).foreach { s =>
      println(f"${s.studentId}%-6d | ${s.name}%-22s | ${s.department}%-17s | ${s.semester}%3d | ${s.marks}%6.2f")
    }

    // -------------------------------------------------------------------------
    // Task 3c: Calculate total number of students in each department
    // -------------------------------------------------------------------------
    val deptCountsRDD = studentRDD
      .map(s => (s.department, 1))
      .reduceByKey(_ + _)
      .sortBy(_._2, ascending = false)
    deptCountsRDD.setName("DepartmentCounts")
    val deptCounts = deptCountsRDD.collect()

    println("\n--- Task 3c: Total Number of Students per Department ---")
    println(f"${"Department"}%-20s | ${"Student Count"}%13s")
    println("-" * 36)
    deptCounts.foreach { case (dept, count) =>
      println(f"$dept%-20s | $count%13d")
    }

    // -------------------------------------------------------------------------
    // Task 3d: Calculate average marks of students (overall & department-wise)
    // -------------------------------------------------------------------------
    val (totalMarks, totalCount) = studentRDD
      .map(s => (s.marks, 1))
      .reduce { case ((m1, c1), (m2, c2)) => (m1 + m2, c1 + c2) }
    val overallAvg = totalMarks / totalCount

    val deptAvgMarks = studentRDD
      .map(s => (s.department, (s.marks, 1)))
      .reduceByKey { case ((m1, c1), (m2, c2)) => (m1 + m2, c1 + c2) }
      .mapValues { case (sum, cnt) => sum / cnt }
      .sortBy(_._2, ascending = false)
      .collect()

    println(f"\n--- Task 3d: Average Marks of Students ---")
    println(f"Overall Average Marks across $totalCount students: $overallAvg%.2f")
    println(f"${"Department"}%-20s | ${"Average Marks"}%13s")
    println("-" * 36)
    deptAvgMarks.foreach { case (dept, avg) =>
      println(f"$dept%-20s | $avg%13.2f")
    }

    // -------------------------------------------------------------------------
    // Task 3e: Identify the student with the highest marks
    // -------------------------------------------------------------------------
    val topStudent = studentRDD.reduce((a, b) => if (a.marks >= b.marks) a else b)
    println("\n--- Task 3e: Student with the Highest Marks ---")
    println(s"Student ID : ${topStudent.studentId}")
    println(s"Name       : ${topStudent.name}")
    println(s"Department : ${topStudent.department}")
    println(s"Semester   : ${topStudent.semester}")
    println(f"Marks      : ${topStudent.marks}%.2f (GPA: ${topStudent.marks / 25.0}%.2f)")

    // -------------------------------------------------------------------------
    // Task 4 & 5: Transformations vs Actions & Lazy Evaluation Demonstration
    // -------------------------------------------------------------------------
    println("\n--- Task 4 & 5: Transformations vs Actions & Lazy Evaluation ---")
    val mapCounter = sc.longAccumulator("MapExecutions")
    val filterCounter = sc.longAccumulator("FilterExecutions")

    println(s"[${ts()}] Defining Transformation 1: map (uppercase department & +0.5 bonus cap 100)")
    val t1 = studentRDD.map { s =>
      mapCounter.add(1)
      s.copy(department = s.department.toUpperCase, marks = math.min(100.0, s.marks + 0.5))
    }
    println(s"[${ts()}] After defining t1 -> mapCounter = ${mapCounter.value} (0 because LAZY!)")

    println(s"[${ts()}] Defining Transformation 2: filter (marks > 85.0)")
    val t2 = t1.filter { s =>
      filterCounter.add(1)
      s.marks > 85.0
    }
    println(s"[${ts()}] After defining t2 -> filterCounter = ${filterCounter.value} (0 because LAZY!)")

    println(s"[${ts()}] Defining Transformation 3: map to (dept, 1) + reduceByKey (wide dependency)")
    val t3 = t2.map(s => (s.department, 1)).reduceByKey(_ + _)
    println(s"[${ts()}] After defining t3 -> mapCounter = ${mapCounter.value}, filterCounter = ${filterCounter.value}")

    println(s"[${ts()}] Invoking ACTION: collect() on t3...")
    val lazyResult = t3.collect()
    println(s"[${ts()}] After ACTION collect() -> mapCounter = ${mapCounter.value}, filterCounter = ${filterCounter.value}")
    println("High-achieving (>85 after bonus) counts by department:")
    lazyResult.sortBy(-_._2).foreach { case (d, c) => println(s"  $d -> $c") }

    // -------------------------------------------------------------------------
    // Task 6: Examine DAG / Lineage via toDebugString
    // -------------------------------------------------------------------------
    println("\n--- Task 6: RDD Lineage / DAG (t3.toDebugString) ---")
    println(t3.toDebugString)

    if (keepUiSeconds > 0) {
      println(s"\nKeeping Spark UI alive at ${sc.uiWebUrl.getOrElse("http://localhost:4040")} for $keepUiSeconds seconds...")
      Thread.sleep(keepUiSeconds * 1000L)
    }

    spark.stop()
  }
}
