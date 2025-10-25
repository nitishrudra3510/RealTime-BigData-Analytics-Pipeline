/*
 * Spark GraphX Analysis for Real-Time Big Data Analytics Pipeline
 * Performs customer influence analysis using PageRank algorithm
 */

import org.apache.spark._
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD
import org.apache.spark.sql._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import scala.collection.mutable

object GraphXAnalysis {
  
  def main(args: Array[String]): Unit = {
    
    // Create Spark session
    val spark = SparkSession.builder()
      .appName("RetailGraphXAnalysis")
      .master("local[*]")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
      .getOrCreate()
    
    // Set log level
    spark.sparkContext.setLogLevel("WARN")
    
    try {
      println("=" * 60)
      println("SPARK GRAPHX ANALYSIS - Real-Time Big Data Pipeline")
      println("=" * 60)
      
      // Create analyzer instance
      val analyzer = new RetailGraphXAnalyzer(spark)
      
      // Run complete analysis
      val success = analyzer.runCompleteAnalysis()
      
      if (success) {
        println("✅ GraphX analysis completed successfully")
      } else {
        println("❌ GraphX analysis failed")
        System.exit(1)
      }
      
    } finally {
      spark.stop()
    }
  }
}

class RetailGraphXAnalyzer(spark: SparkSession) {
  
  import spark.implicits._
  
  def runCompleteAnalysis(): Boolean = {
    try {
      println("Starting complete GraphX analysis...")
      
      // Load and prepare data
      val df = loadAndPrepareData()
      if (df.isEmpty) {
        println("Failed to load and prepare data")
        return false
      }
      
      // Build customer-category graph
      val graph = buildCustomerCategoryGraph(df)
      if (graph.isEmpty) {
        println("Failed to build graph")
        return false
      }
      
      // Run PageRank analysis
      val pageRankResults = runPageRankAnalysis(graph.get)
      if (pageRankResults.isEmpty) {
        println("Failed to run PageRank analysis")
        return false
      }
      
      // Analyze graph properties
      val graphProperties = analyzeGraphProperties(graph.get)
      
      // Generate customer influence insights
      val insights = generateCustomerInsights(pageRankResults.get)
      
      // Save results
      saveResults(pageRankResults.get, insights)
      
      println("=" * 50)
      println("GRAPHX ANALYSIS COMPLETED SUCCESSFULLY")
      println("=" * 50)
      
      true
      
    } catch {
      case e: Exception =>
        println(s"Error during GraphX analysis: ${e.getMessage}")
        e.printStackTrace()
        false
    }
  }
  
  def loadAndPrepareData(): Option[DataFrame] = {
    try {
      println("Loading retail transaction data...")
      
      val dataPath = "../data/online_retail_full_dataset.csv"
      
      val df = spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(dataPath)
        .filter($"CustomerID".isNotNull)
        .filter($"Category".isNotNull)
        .filter($"Quantity" > 0)
        .filter($"Price" > 0)
      
      // Add calculated fields
      val enrichedDf = df.withColumn("TotalAmount", $"Quantity" * $"Price")
        .withColumn("TransactionWeight", 
          when($"TotalAmount" > 100, 2.0)
          .when($"TotalAmount" > 50, 1.5)
          .otherwise(1.0))
      
      println(s"Loaded ${enrichedDf.count()} transactions")
      Some(enrichedDf)
      
    } catch {
      case e: Exception =>
        println(s"Error loading data: ${e.getMessage}")
        None
    }
  }
  
  def buildCustomerCategoryGraph(df: Option[DataFrame]): Option[Graph[String, Double]] = {
    try {
      println("Building customer-category graph...")
      
      val transactions = df.get
      
      // Create customer-category relationships with weights
      val relationships = transactions
        .groupBy($"CustomerID", $"Category")
        .agg(
          sum($"TransactionWeight").as("Weight"),
          count("*").as("TransactionCount"),
          sum($"TotalAmount").as("TotalAmount")
        )
        .filter($"Weight" > 0)
      
      // Create vertices (customers and categories)
      val customerVertices = transactions
        .select($"CustomerID")
        .distinct()
        .rdd
        .map(row => (row.getString(0).hashCode.toLong, s"Customer_${row.getString(0)}"))
      
      val categoryVertices = transactions
        .select($"Category")
        .distinct()
        .rdd
        .map(row => (row.getString(0).hashCode.toLong, s"Category_${row.getString(0)}"))
      
      val allVertices = customerVertices.union(categoryVertices)
      
      // Create edges (customer-category relationships)
      val edges = relationships.rdd.map { row =>
        val customerId = row.getString(0)
        val category = row.getString(1)
        val weight = row.getDouble(2)
        val transactionCount = row.getLong(3)
        val totalAmount = row.getDouble(4)
        
        Edge(
          customerId.hashCode.toLong,
          category.hashCode.toLong,
          weight
        )
      }
      
      // Build graph
      val graph = Graph(allVertices, edges)
      
      println(s"Graph created with ${graph.vertices.count()} vertices and ${graph.edges.count()} edges")
      Some(graph)
      
    } catch {
      case e: Exception =>
        println(s"Error building graph: ${e.getMessage}")
        None
    }
  }
  
  def runPageRankAnalysis(graph: Graph[String, Double]): Option[Graph[Double, Double]] = {
    try {
      println("Running PageRank analysis...")
      
      // Run PageRank with custom edge weights
      val pageRankGraph = graph.pageRank(0.15, 10)
      
      // Get top customers by PageRank score
      val topCustomers = pageRankGraph.vertices
        .filter { case (id, score) =>
          graph.vertices.lookup(id).headOption.exists(_.startsWith("Customer_"))
        }
        .sortBy(-_._2)
        .take(20)
      
      println("Top 10 customers by PageRank score:")
      topCustomers.take(10).foreach { case (id, score) =>
        val customerName = graph.vertices.lookup(id).headOption.getOrElse(s"Customer_$id")
        println(f"$customerName: $score%.4f")
      }
      
      Some(pageRankGraph)
      
    } catch {
      case e: Exception =>
        println(s"Error running PageRank: ${e.getMessage}")
        None
    }
  }
  
  def analyzeGraphProperties(graph: Graph[String, Double]): Map[String, Any] = {
    try {
      println("Analyzing graph properties...")
      
      val numVertices = graph.vertices.count()
      val numEdges = graph.edges.count()
      
      // Calculate degree statistics
      val degrees = graph.degrees
      val avgDegree = degrees.map(_._2).mean()
      val maxDegree = degrees.map(_._2).max()
      
      // Calculate connected components
      val connectedComponents = graph.connectedComponents()
      val numComponents = connectedComponents.vertices.map(_._2).distinct().count()
      
      // Calculate triangle count
      val triangleCount = graph.triangleCount()
      val totalTriangles = triangleCount.vertices.map(_._2).sum()
      
      val properties = Map(
        "numVertices" -> numVertices,
        "numEdges" -> numEdges,
        "avgDegree" -> avgDegree,
        "maxDegree" -> maxDegree,
        "numComponents" -> numComponents,
        "totalTriangles" -> totalTriangles
      )
      
      println(s"Graph Properties:")
      println(s"  Vertices: $numVertices")
      println(s"  Edges: $numEdges")
      println(s"  Average Degree: $avgDegree")
      println(s"  Max Degree: $maxDegree")
      println(s"  Connected Components: $numComponents")
      println(s"  Total Triangles: $totalTriangles")
      
      properties
      
    } catch {
      case e: Exception =>
        println(s"Error analyzing graph properties: ${e.getMessage}")
        Map.empty
    }
  }
  
  def generateCustomerInsights(pageRankGraph: Graph[Double, Double]): List[Map[String, Any]] = {
    try {
      println("Generating customer insights...")
      
      val customerScores = pageRankGraph.vertices
        .filter { case (id, score) =>
          pageRankGraph.vertices.lookup(id).headOption.exists(_.startsWith("Customer_"))
        }
        .sortBy(-_._2)
        .collect()
        .toList
      
      val insights = customerScores.map { case (id, score) =>
        val customerName = pageRankGraph.vertices.lookup(id).headOption.getOrElse(s"Customer_$id")
        
        // Categorize customers based on PageRank score
        val influenceLevel = if (score > 0.1) "High Influence"
        else if (score > 0.05) "Medium Influence"
        else "Low Influence"
        
        Map(
          "customerId" -> customerName,
          "pageRankScore" -> score,
          "influenceLevel" -> influenceLevel,
          "rank" -> (customerScores.indexOf((id, score)) + 1)
        )
      }
      
      println(s"Generated insights for ${insights.length} customers")
      insights
      
    } catch {
      case e: Exception =>
        println(s"Error generating insights: ${e.getMessage}")
        List.empty
    }
  }
  
  def saveResults(pageRankGraph: Graph[Double, Double], insights: List[Map[String, Any]]): Unit = {
    try {
      println("Saving results...")
      
      // Save PageRank results
      val pageRankResults = pageRankGraph.vertices
        .filter { case (id, score) =>
          pageRankGraph.vertices.lookup(id).headOption.exists(_.startsWith("Customer_"))
        }
        .map { case (id, score) =>
          val customerName = pageRankGraph.vertices.lookup(id).headOption.getOrElse(s"Customer_$id")
          (customerName, score)
        }
        .toDF("CustomerID", "PageRankScore")
      
      pageRankResults.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("../results/graphx_output")
      
      // Save insights
      val insightsDf = spark.createDataFrame(insights.map(_.toSeq.map(_.asInstanceOf[Any])))
        .toDF("CustomerID", "PageRankScore", "InfluenceLevel", "Rank")
      
      insightsDf.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", "true")
        .csv("../results/customer_influence_insights")
      
      println("Results saved successfully")
      
    } catch {
      case e: Exception =>
        println(s"Error saving results: ${e.getMessage}")
    }
  }
}
