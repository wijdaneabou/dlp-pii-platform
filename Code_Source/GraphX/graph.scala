import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

val df = spark.read.json("/data/Graph_Data/clean_logs")

// Sommets : (type, nom) -> id unique
val keys = df.rdd.flatMap { r =>
  val l = r.getAs[String]("log_id"); val a = r.getAs[String]("app_name"); val s = r.getAs[String]("server_name")
  Seq(("log", l), ("app", a), ("server", s)) ++ r.getAs[Seq[String]]("pii_labels").map(p => ("pii", p))
}.distinct().zipWithUniqueId()
val vertices: RDD[(VertexId, (String, String))] = keys.map { case ((t, n), i) => (i, (t, n)) }
val ids = spark.sparkContext.broadcast(keys.collectAsMap())

// Aretes avec attribut = type de relation
val edges: RDD[Edge[String]] = df.rdd.flatMap { r =>
  val m = ids.value
  val l = m(("log", r.getAs[String]("log_id")))
  Seq(Edge(l, m(("app", r.getAs[String]("app_name"))), "written_by"),
      Edge(l, m(("server", r.getAs[String]("server_name"))), "runs_on")) ++
    r.getAs[Seq[String]]("pii_labels").map(p => Edge(l, m(("pii", p)), "contains"))
}

val g = Graph(vertices, edges).cache()
println(s"SOMMETS=${g.numVertices} ARETES=${g.numEdges}")
vertices.map(_._2._1).countByValue().foreach(println)

// Analyse 1 (connectivite) : composantes connexes
val cc = g.connectedComponents().vertices
val sizes = cc.map(_._2).countByValue().toSeq.sortBy(-_._2)
println(s"COMPOSANTES=${sizes.size}"); sizes.take(5).foreach(println)

// Analyse 2 (importance) : PageRank et degres, hors logs
val pr = vertices.join(g.pageRank(0.001).vertices).map { case (_, ((t, n), r)) => (t, n, r) }
println("TOP PAGERANK"); pr.filter(_._1 != "log").sortBy(-_._3).take(10).foreach(println)
println("TOP DEGRES")
g.degrees.join(vertices).map { case (_, (d, (t, n))) => (t, n, d) }.filter(_._1 != "log").sortBy(-_._3).take(10).foreach(println)
sys.exit(0)