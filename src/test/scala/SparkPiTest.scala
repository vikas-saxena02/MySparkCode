import org.scalatest.funsuite.AnyFunSuite
import com.holdenkarau.spark.testing.SharedSparkContext
import com.vikas.SparkPi
import org.apache.spark.sql.SparkSession
class SparkPiTest extends AnyFunSuite with SharedSparkContext {
    test("computePi nshould estimate Pi with reasonable accuracy") {
        val slices = 100
        val spark = SparkSession.builder().config(sc.getConf).getOrCreate()
        val pi = SparkPi.computePi(spark, slices)
        assert(math.abs(pi - 3.14159) < 0.01, s"Expected π ~ 3.14159 but got $pi")
    }
  
}
