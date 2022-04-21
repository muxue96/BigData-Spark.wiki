## 方法一：

```scala
package 备赛
import org.apache.spark.sql._
import java.util.Properties

object jdbc1 {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.master("local[*]").appName("jdbc1").enableHiveSupport().getOrCreate()
    val properties = new Properties()
    properties.setProperty("user","root") //setProperty可以改为put
    properties.setProperty("password","Password123$")
    val df = spark.read.jdbc("jdbc:mysql://master:3306/db1","student",properties)
    df.show()
  }
}
```

## 方法二：

```scala
package 备赛
import org.apache.spark.sql._

object jdbc2 {
  def main(args: Array[String]): Unit = {
    //创建入口
    val spark = SparkSession.builder.master("local[*]").appName("jdbc2").enableHiveSupport().getOrCreate()
    val reader = spark.read.format("jdbc")
      .option("url", "jdbc:mysql://master:3306/db1")//数据库地址
      .option("driver", "com.mysql.jdbc.Driver")//驱动
      .option("user", "root")//账号
      .option("password", "Password123$")//密码
      .option("dbtable", "student")//数据表
    val df= reader.load()
    df.show()
  }
}
```