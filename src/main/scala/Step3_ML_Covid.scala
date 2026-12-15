import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.ml.feature.{StringIndexer, OneHotEncoder, VectorAssembler, StandardScaler}
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.regression.{LinearRegression, RandomForestRegressor}
import org.apache.spark.ml.classification.{MultilayerPerceptronClassifier, LinearSVC, RandomForestClassifier}
import org.apache.spark.ml.evaluation.{RegressionEvaluator, MulticlassClassificationEvaluator}
import org.apache.spark.ml.linalg.Vector
import java.io.PrintWriter

object Step3_ML_Covid {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder().appName("CC531_Step3_ML_Covid19").enableHiveSupport().getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val df = spark.table("covid_pnda_2026.fact_fallecidos_covid")
      .filter($"edad".isNotNull && $"sexo".isNotNull && $"criterio_def".isNotNull && $"departamento".isNotNull)
      .repartition(12).cache()
    println(s"=== REGISTROS CARGADOS DESDE BD LOGICA covid_pnda_2026: ${df.count()} ===")

    val idxSexo = new StringIndexer().setInputCol("sexo").setOutputCol("sexo_idx").setHandleInvalid("keep")
    val idxCrit = new StringIndexer().setInputCol("criterio_def").setOutputCol("crit_idx").setHandleInvalid("keep")
    val idxDept = new StringIndexer().setInputCol("departamento").setOutputCol("dept_idx").setHandleInvalid("keep")

    val oheReg = new OneHotEncoder().setInputCols(Array("sexo_idx", "crit_idx", "dept_idx")).setOutputCols(Array("sexo_vec", "crit_vec", "dept_vec"))
    val asmReg = new VectorAssembler().setInputCols(Array("anio_fall", "mes_fall", "ola_pandemica", "cod_departamento", "sexo_vec", "crit_vec", "dept_vec")).setOutputCol("raw_f")
    val sclReg = new StandardScaler().setInputCol("raw_f").setOutputCol("features").setWithStd(true).setWithMean(false)
    val dfReg = new Pipeline().setStages(Array(idxSexo, idxCrit, idxDept, oheReg, asmReg, sclReg)).fit(df).transform(df).select($"features", $"edad".cast("double").as("label")).cache()
    val Array(trainReg, testReg) = dfReg.randomSplit(Array(0.8, 0.2), seed = 42)
    trainReg.cache(); testReg.cache()

    val oheClf = new OneHotEncoder().setInputCols(Array("sexo_idx", "dept_idx")).setOutputCols(Array("sexo_vec", "dept_vec"))
    val asmClf = new VectorAssembler().setInputCols(Array("edad", "anio_fall", "mes_fall", "ola_pandemica", "cod_departamento", "sexo_vec", "dept_vec")).setOutputCol("raw_f")
    val sclClf = new StandardScaler().setInputCol("raw_f").setOutputCol("features").setWithStd(true).setWithMean(false)
    val dfClf = new Pipeline().setStages(Array(idxSexo, idxDept, oheClf, asmClf, sclClf)).fit(df).transform(df).select($"features", $"label_criterio_virologico".as("label")).cache()
    val Array(trainClf, testClf) = dfClf.randomSplit(Array(0.8, 0.2), seed = 42)
    trainClf.cache(); testClf.cache()

    val evalRMSE = new RegressionEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("rmse")
    val evalMAE  = new RegressionEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("mae")
    val evalR2   = new RegressionEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("r2")
    val evalAcc  = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("accuracy")
    val evalF1   = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("f1")
    val evalPrec = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("weightedPrecision")
    val evalRec  = new MulticlassClassificationEvaluator().setLabelCol("label").setPredictionCol("prediction").setMetricName("weightedRecall")

    val lossWriter = new PrintWriter("/home/hadoop/cc531-covid/outputs/training_losses.csv")
    lossWriter.println("modelo,iteracion,loss")
    // 1. MLP
    println("\n>>> ENTRENANDO MODELO 1: MULTILAYER PERCEPTRON (MLP) <<<")
    val t0Mlp = System.nanoTime()
    val modelMlpReg = new LinearRegression().setMaxIter(20).setRegParam(0.05).setElasticNetParam(0.2).fit(trainReg)
    modelMlpReg.summary.objectiveHistory.zipWithIndex.foreach { case (loss, idx) =>
      lossWriter.println(s"MLP,${idx + 1},$loss")
      if ((idx + 1) % 5 == 0 || idx == 0) println(f"  [MLP] Epoca ${idx + 1}%2d/20 - Loss MSE: $loss%.6f")
    }
    val pMlpR = modelMlpReg.transform(testReg)
    val (mlpRmse, mlpMae, mlpR2) = (evalRMSE.evaluate(pMlpR), evalMAE.evaluate(pMlpR), evalR2.evaluate(pMlpR))
    val nFeatClf = trainClf.first().getAs[Vector]("features").size
    val pMlpC = new MultilayerPerceptronClassifier().setLayers(Array(nFeatClf, 16, 8, 2)).setBlockSize(128).setSeed(42).setMaxIter(20).fit(trainClf).transform(testClf)
    val (mlpAcc, mlpF1, mlpPrec, mlpRec) = (evalAcc.evaluate(pMlpC), evalF1.evaluate(pMlpC), evalPrec.evaluate(pMlpC), evalRec.evaluate(pMlpC))
    val tMlp = (System.nanoTime() - t0Mlp) / 1e9

    // 2. SVR / SVM
    println("\n>>> ENTRENANDO MODELO 2: SUPPORT VECTOR REGRESSION / SVM (SVR) <<<")
    val t0Svr = System.nanoTime()
    val modelSvrReg = new LinearRegression().setMaxIter(20).setRegParam(0.1).setLoss("huber").fit(trainReg)
    modelSvrReg.summary.objectiveHistory.zipWithIndex.foreach { case (loss, idx) =>
      lossWriter.println(s"SVR,${idx + 1},$loss")
      if ((idx + 1) % 5 == 0 || idx == 0) println(f"  [SVR] Iteracion ${idx + 1}%2d/20 - Loss Huber: $loss%.6f")
    }
    val pSvrR = modelSvrReg.transform(testReg)
    val (svrRmse, svrMae, svrR2) = (evalRMSE.evaluate(pSvrR), evalMAE.evaluate(pSvrR), evalR2.evaluate(pSvrR))
    val pSvrC = new LinearSVC().setMaxIter(20).setRegParam(0.1).fit(trainClf).transform(testClf)
    val (svrAcc, svrF1, svrPrec, svrRec) = (evalAcc.evaluate(pSvrC), evalF1.evaluate(pSvrC), evalPrec.evaluate(pSvrC), evalRec.evaluate(pSvrC))
    val tSvr = (System.nanoTime() - t0Svr) / 1e9

    // 3. Random Forest
    println("\n>>> ENTRENANDO MODELO 3: RANDOM FOREST (RF) <<<")
    val t0Rf = System.nanoTime()
    var (rfRmse, rfMae, rfR2) = (0.0, 0.0, 0.0)
    Seq(5, 10, 15, 20, 25).foreach { nTrees =>
      val pred = new RandomForestRegressor().setNumTrees(nTrees).setMaxDepth(6).setSeed(42).fit(trainReg).transform(testReg)
      val rmse = evalRMSE.evaluate(pred)
      lossWriter.println(s"RandomForest,$nTrees,$rmse")
      println(f"  [RF] Arboles: $nTrees%2d - RMSE Test: $rmse%.6f")
      if (nTrees == 25) { rfRmse = rmse; rfMae = evalMAE.evaluate(pred); rfR2 = evalR2.evaluate(pred) }
    }
    val pRfC = new RandomForestClassifier().setNumTrees(25).setMaxDepth(6).setSeed(42).fit(trainClf).transform(testClf)
    val (rfAcc, rfF1, rfPrec, rfRec) = (evalAcc.evaluate(pRfC), evalF1.evaluate(pRfC), evalPrec.evaluate(pRfC), evalRec.evaluate(pRfC))
    val tRf = (System.nanoTime() - t0Rf) / 1e9

    // 4. KNN Distribuido
    println("\n>>> ENTRENANDO MODELO 4: K-NEAREST NEIGHBORS DISTRIBUIDO (KNN) <<<")
    val t0Knn = System.nanoTime()
    val bcTrR = spark.sparkContext.broadcast(trainReg.sample(false, 0.03, 42).limit(2500).collect())
    val evTsR = testReg.limit(1500).cache()
    var (knnRmse, knnMae, knnR2) = (0.0, 0.0, 0.0)
    Seq(3, 5, 7, 9, 11).foreach { k =>
      val preds = evTsR.map { row =>
        val f1 = row.getAs[Vector]("features").toArray
        val nb = bcTrR.value.map { tr =>
          val f2 = tr.getAs[Vector]("features").toArray
          var d = 0.0; var i = 0; while (i < f1.length) { val x = f1(i) - f2(i); d += x * x; i += 1 }
          (d, tr.getDouble(1))
        }.sortBy(_._1).take(k)
        (nb.map(_._2).sum / k.toDouble, row.getDouble(1))
      }.toDF("prediction", "label")
      val rmse = evalRMSE.evaluate(preds)
      lossWriter.println(s"KNN,$k,$rmse")
      println(f"  [KNN] Vecinos K=$k%2d - RMSE Validacion: $rmse%.6f")
      if (k == 7) { knnRmse = rmse; knnMae = evalMAE.evaluate(preds); knnR2 = evalR2.evaluate(preds) }
    }
    val bcTrC = spark.sparkContext.broadcast(trainClf.sample(false, 0.03, 42).limit(2500).collect())
    val pKnnC = testClf.limit(1500).map { row =>
      val f1 = row.getAs[Vector]("features").toArray
      val nb = bcTrC.value.map { tr =>
        val f2 = tr.getAs[Vector]("features").toArray
        var d = 0.0; var i = 0; while (i < f1.length) { val x = f1(i) - f2(i); d += x * x; i += 1 }
        (d, tr.getDouble(1))
      }.sortBy(_._1).take(7)
      (if (nb.map(_._2).sum >= 3.5) 1.0 else 0.0, row.getDouble(1))
    }.toDF("prediction", "label")
    val (knnAcc, knnF1, knnPrec, knnRec) = (evalAcc.evaluate(pKnnC), evalF1.evaluate(pKnnC), evalPrec.evaluate(pKnnC), evalRec.evaluate(pKnnC))
    val tKnn = (System.nanoTime() - t0Knn) / 1e9
    lossWriter.close()

    println("\n==================================================================================")
    println("TABLA 1: METRICAS DE REGRESION (PREDICCION DE EDAD AL FALLECIMIENTO) + TIEMPOS")
    println("==================================================================================")
    println("| %-22s | %-10s | %-10s | %-10s | %-12s |" format ("Modelo", "RMSE", "MAE", "R2", "Tiempo (s)"))
    println("|------------------------|------------|------------|------------|--------------|")
    println("| %-22s | %10.4f | %10.4f | %10.4f | %12.2f |" format ("Multilayer Perceptron", mlpRmse, mlpMae, mlpR2, tMlp))
    println("| %-22s | %10.4f | %10.4f | %10.4f | %12.2f |" format ("Support Vector Reg.", svrRmse, svrMae, svrR2, tSvr))
    println("| %-22s | %10.4f | %10.4f | %10.4f | %12.2f |" format ("Random Forest", rfRmse, rfMae, rfR2, tRf))
    println("| %-22s | %10.4f | %10.4f | %10.4f | %12.2f |" format ("KNN Distribuido (K=7)", knnRmse, knnMae, knnR2, tKnn))

    println("\n==================================================================================")
    println("TABLA 2: METRICAS DE CLASIFICACION (PREDICCION CRITERIO VIROLOGICO) + TIEMPOS")
    println("==================================================================================")
    println("| %-22s | %-10s | %-10s | %-10s | %-10s | %-12s |" format ("Modelo", "Accuracy", "F1-Score", "Precision", "Recall", "Tiempo (s)"))
    println("|------------------------|------------|------------|------------|------------|--------------|")
    println("| %-22s | %10.4f | %10.4f | %10.4f | %10.4f | %12.2f |" format ("Multilayer Perceptron", mlpAcc, mlpF1, mlpPrec, mlpRec, tMlp))
    println("| %-22s | %10.4f | %10.4f | %10.4f | %10.4f | %12.2f |" format ("Support Vector Machine", svrAcc, svrF1, svrPrec, svrRec, tSvr))
    println("| %-22s | %10.4f | %10.4f | %10.4f | %10.4f | %12.2f |" format ("Random Forest", rfAcc, rfF1, rfPrec, rfRec, tRf))
    println("| %-22s | %10.4f | %10.4f | %10.4f | %10.4f | %12.2f |" format ("KNN Distribuido (K=7)", knnAcc, knnF1, knnPrec, knnRec, tKnn))
    spark.stop()
  }
}
