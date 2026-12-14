import org.apache.spark.graphx.{Edge, Graph}
import org.apache.spark.sql.SparkSession

object AgriculturalGraph {
  def run(spark: SparkSession, directory: String): Unit = {
    val vertexFrame = spark.read.option("header", "true")
      .schema("id LONG, region STRING, crop STRING, year INT, week INT, avg_yield DOUBLE, observations INT")
      .csv(s"$directory/vertices.csv")
      .filter("id IS NOT NULL AND region IS NOT NULL AND crop IS NOT NULL")
    val ids = vertexFrame.select("id")
    val edgeFrame = spark.read.option("header", "true")
      .schema("src LONG, dst LONG, relation_type STRING")
      .csv(s"$directory/edges.csv")
      .join(ids.withColumnRenamed("id", "src"), Seq("src"), "left_semi")
      .join(ids.withColumnRenamed("id", "dst"), Seq("dst"), "left_semi")

    val vertices = vertexFrame.select("id", "region", "crop", "year", "week").rdd.map { row =>
      (row.getLong(0), s"${row.getString(1)} / ${row.getString(2)} / ${row.getInt(3)}-W${row.getInt(4)}")
    }
    val edges = edgeFrame.select("src", "dst", "relation_type").rdd.map { row =>
      Edge(row.getLong(0), row.getLong(1), row.getString(2))
    }
    val graph = Graph(vertices, edges, "Unknown").cache()
    println(s"Synthetic graph: ${graph.numVertices} vertices, ${graph.numEdges} edges")
    println("Largest connected components:")
    graph.connectedComponents().vertices.map { case (_, component) => (component, 1L) }
      .reduceByKey(_ + _).takeOrdered(5)(Ordering.by[(Long, Long), (Long, Long)] {
        case (id, size) => (-size, id)
      }).foreach { case (id, size) => println(s"  $id: $size vertices") }

    println("Top PageRank vertices:")
    graph.staticPageRank(10).vertices.join(graph.vertices)
      .takeOrdered(5)(Ordering.by[(Long, (Double, String)), (Double, Long)] {
        case (id, (rank, _)) => (-rank, id)
      }).foreach { case (_, (rank, label)) => println(f"  $rank%.4f  $label") }
  }
}

AgriculturalGraph.run(spark, sys.env.getOrElse("AGRI_DATA_DIR", "run/data"))
